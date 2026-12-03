"""saltbrine-07 · f07 争用红测：核坨余互斥，双成必须红。

盯两个红面：
  1) 锁争用服务 + 堆坨台账服务：双会话并发抢同一坨时，互斥只许一条占锁，
     「双成」（两个请求都成功、坨余被两次覆写、正式行多增、台账勾稽破裂）
     在修复前必须让本测红；
  2) 木桩拓印纪律：目标坨 id 只能由台账拓印记录（mound_code + yard_slot）
     解析；拓印缺失/重名/模糊/垛位不符必须拒绝开扣（见 race 脚本的
     verify_stake_rubbing，这里直接单测）。
"""
from __future__ import annotations

import importlib.util
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Dict, List

import pytest

from backend.mutex import ResourceMutex

ROOT = Path(__file__).resolve().parent.parent
RACE_SCRIPT = ROOT / "race_sb_f07_ship_mound.py"


def load_race_script():
    spec = importlib.util.spec_from_file_location("race_sb_f07_ship_mound", RACE_SCRIPT)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


race_script = load_race_script()


def login_token(c, username: str = "salter", password: str = "brine-demo") -> str:
    r = c.post("/api/auth/login", json={"username": username, "password": password})
    assert r.status_code == 200, r.text
    return r.json()["token"]


def insert_mound(store, code: str, slot: str, remain: float, cert_id: int = 1) -> int:
    return int(
        store.execute(
            """
            INSERT INTO sb_salt_mound(
                mound_code, yard_slot, grade_cert_id, stacked_ton, remain_ton,
                stacked_at, stacker
            ) VALUES (?, ?, ?, ?, ?, '2025-12-03T09:00:00Z', 'f07争用红测')
            """,
            (code, slot, cert_id, remain, remain),
        )
    )


def race_two_sessions(c, token_a: str, token_b: str, mound_id: int, ton: float):
    barrier = threading.Barrier(2)

    def fire(tag: str, token: str) -> Dict[str, Any]:
        barrier.wait(timeout=15)
        resp = c.post(
            "/api/ship/dispatch",
            headers={"X-Saltbrine-Token": token},
            json={"mound_id": mound_id, "ship_ton": ton, "consignee": "f07坨余互斥"},
        )
        try:
            body = resp.json()
        except Exception:
            body = {"raw": resp.text}
        detail = body.get("detail") if isinstance(body, dict) else None
        return {
            "tag": tag,
            "status": resp.status_code,
            "code": detail.get("code") if isinstance(detail, dict) else None,
            "body": body,
        }

    with ThreadPoolExecutor(max_workers=2) as pool:
        futs = [
            pool.submit(fire, "班次一", token_a),
            pool.submit(fire, "班次二", token_b),
        ]
        return [f.result() for f in futs]


@pytest.mark.parametrize(
    "remain,ton,case",
    [
        (10.0, 10.0, "满额同抢"),     # 两班各请扣光整坨
        (10.0, 6.0, "超额叠加同抢"),   # 两班各 6 吨，合计 12 > 坨余 10
    ],
)
def test_mound_race_mutex_single_winner_and_ledger_reconciles(client, remain, ton, case):
    """争用失败测：核坨余互斥，双成必须红（基线同账号双会话双成）。"""
    c, store = client
    token_a = login_token(c)
    token_b = login_token(c)

    code = f"MOUND-F07MR-{int(remain * 10):03d}-{int(ton * 10):03d}"
    slot = f"YK-F07争-{int(remain)}"
    mid = insert_mound(store, code, slot, remain)

    # 拓印核定后才允许开扣
    listed = c.get("/api/mound/list", headers={"X-Saltbrine-Token": token_a}).json()["items"]
    imprint = [m for m in listed if m["mound_code"] == code]
    assert len(imprint) == 1 and imprint[0]["id"] == mid

    results = race_two_sessions(c, token_a, token_b, mid, ton)
    print(f"\n[{case}] {code} remain={remain} ton={ton} ->")
    for r in results:
        print("  ", r["tag"], r["status"], r["code"], str(r["body"])[:180])

    wins = [r for r in results if r["status"] == 200]
    losses = [r for r in results if r["status"] == 409]

    # 互斥双成 = 红：恰一条占锁成功
    assert len(wins) == 1, f"[{case}] 出现双成/零成：{results}"
    assert len(losses) == 1, f"[{case}] 败方必须被拒：{results}"
    assert losses[0]["code"] in {"MOUND_LOCKED", "SHIP_RACE", "SHIP_OVER"}

    # 坨余只按胜方一笔扣减
    mound = store.fetch_one("SELECT remain_ton, stacked_ton FROM sb_salt_mound WHERE id=?", (mid,))
    expected_remain = round(remain - ton, 4)
    assert abs(float(mound["remain_ton"]) - expected_remain) < 1e-6, (case, mound)
    assert float(mound["remain_ton"]) >= -1e-9, "坨余不得扣成负数"

    # 正式台账：该坨只有胜方一条正式发运行
    ships = store.fetch_all("SELECT ship_ton FROM sb_shipment WHERE mound_id=?", (mid,))
    assert len(ships) == 1, f"[{case}] 正式行={len(ships)}（败方零增要求）"
    assert abs(float(ships[0]["ship_ton"]) - ton) < 1e-6

    # 堆坨台账勾稽：stacked = remain + Σ 正式发运
    chrono = c.get(f"/api/chronicle/mound/{mid}", headers={"X-Saltbrine-Token": token_a}).json()["item"]
    total_shipped = sum(float(s["ship_ton"]) for s in chrono["shipments"])
    assert abs(float(chrono["stacked_ton"]) - float(chrono["remain_ton"]) - total_shipped) < 0.02, (
        chrono["stacked_ton"], chrono["remain_ton"], total_shipped
    )

    # 争用结束后锁不得残留（TTL 之外由属主显式释放）
    lock = c.get(f"/api/mutex/status/mound:{mid}", headers={"X-Saltbrine-Token": token_a}).json()
    assert lock.get("free") is True or not lock.get("holder"), lock


def test_mutex_primitive_excludes_concurrent_second_owner(client):
    """锁争用服务原语：不同 owner 并发认领同一资源，恰一个 True。"""
    _c, store = client
    mutex = ResourceMutex(store)
    key = "mound:f07-mutex-unit"
    barrier = threading.Barrier(2)
    outcomes: List[bool] = []

    def acquire(owner: str) -> None:
        barrier.wait(timeout=15)
        outcomes.append(mutex.acquire(key, owner, ttl_seconds=10))

    threads = [threading.Thread(target=acquire, args=("owner-A",)), threading.Thread(target=acquire, args=("owner-B",))]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert sorted(outcomes) == [False, True], outcomes
    status = mutex.status(key)
    assert status is not None and status["holder"] in {"owner-A", "owner-B"}
    winner = status["holder"]
    assert mutex.release(key, winner) is True
    assert mutex.status(key) is None
    # 同一属主重入刷新允许（会话内重试语义），但不同属主不得抢占活锁
    assert mutex.acquire(key, "same-owner") is True
    assert mutex.acquire(key, "same-owner") is True
    assert mutex.acquire(key, "other-owner") is False
    assert mutex.release(key, "same-owner") is True


def test_stake_rubbing_verifier_accepts_ledger_mark_and_rejects_blur(client):
    """木桩拓印纪律：拓印核定走台账；模糊/重名/错垛/口述号一律拒开。"""
    c, store = client
    token = login_token(c)

    def fetch_json(path: str) -> Dict[str, Any]:
        r = c.get(path, headers={"X-Saltbrine-Token": token})
        assert r.status_code == 200, (path, r.text)
        return r.json()

    # 种子拓印 MOUND-DEMO01 / YK-东垛-07（saltbrine-07 木桩）必须核定通过
    row = race_script.verify_stake_rubbing(fetch_json, "MOUND-DEMO01", "YK-东垛-07")
    assert row["id"] == 1 and float(row["remain_ton"]) == 36.0

    # 口述一个台账里不存在的坨号 → 拒
    with pytest.raises(race_script.RubbingError):
        race_script.verify_stake_rubbing(fetch_json, "MOUND-口述-07", None)

    # 垛位与拓印不符（红漆桩号被口述替换）→ 拒
    with pytest.raises(race_script.RubbingError):
        race_script.verify_stake_rubbing(fetch_json, "MOUND-DEMO01", "YK-西垛-99")

    # 模糊拓印：小写/残缺印记入台账 → 命中也判模糊，须重拓
    blur_id = store.execute(
        """
        INSERT INTO sb_salt_mound(mound_code, yard_slot, grade_cert_id, stacked_ton, remain_ton,
            stacked_at, stacker) VALUES ('mound-blur-07', 'bad-slot', 1, 1, 1, '2025-12-03T10:00:00Z', '模糊桩')
        """
    )
    assert blur_id > 0
    with pytest.raises(race_script.RubbingError):
        race_script.verify_stake_rubbing(fetch_json, "mound-blur-07", None)
