"""saltbrine-07 · f07 甲路线红测：双会话争抢同一坨发运扣余。

甲口径（本仓库钉死的唯一路线，禁止半写乙影子匣）：
  发运扣余（UPDATE sb_salt_mound.remain_ton + INSERT sb_shipment 正式行）
  与同坨占锁（sb_resource_lock 认领）必须放进 *同一个数据库事务*；
  抢锁败方整段失败并回滚 —— 败方正式发运行零增、坨余零改。

本文件盯「发运扣余服务」这一红面：基线实现把锁 owner 记成 username，
同一写账号的两个会话被当成可重入，且占锁与扣余分属两个事务，
双会话并发抢同一坨时双双 200、各插一条正式行（双成）—— 本测在修复前必红。
"""
from __future__ import annotations

import threading
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Dict, List, Tuple

import pytest

import app as app_module
from backend.identity import OperatorProfile

RACE_CODE = "MOUND-F07JIA-01"
RACE_SLOT = "YK-风紧-甲-07"
RACE_TON = 10.0


def login_token(c, username: str = "salter", password: str = "brine-demo") -> str:
    r = c.post("/api/auth/login", json={"username": username, "password": password})
    assert r.status_code == 200, r.text
    return r.json()["token"]


def insert_race_mound(store, code: str, slot: str, remain: float, cert_id: int = 1) -> int:
    """直接造一条合格链路下的竞坨（cert 1 为种子合格一级证 + 已封存快照）。"""
    return int(
        store.execute(
            """
            INSERT INTO sb_salt_mound(
                mound_code, yard_slot, grade_cert_id, stacked_ton, remain_ton,
                stacked_at, stacker
            ) VALUES (?, ?, ?, ?, ?, '2025-12-03T08:00:00Z', 'f07红测')
            """,
            (code, slot, cert_id, remain, remain),
        )
    )


def rubbing_row(c, token: str, mound_code: str, yard_slot: str) -> Dict[str, Any]:
    """先核木桩拓印：只认台账里唯一的坨号+垛位印记，id 从拓印记录解析。"""
    r = c.get("/api/mound/list", headers={"X-Saltbrine-Token": token})
    assert r.status_code == 200, r.text
    matches = [m for m in r.json()["items"] if m["mound_code"] == mound_code]
    assert len(matches) == 1, f"木桩拓印 {mound_code} 命中 {len(matches)} 条，须唯一"
    row = matches[0]
    assert row["yard_slot"] == yard_slot, (row["yard_slot"], yard_slot)
    return row


def race_two_sessions(c, token_a: str, token_b: str, mound_id: int, ton: float) -> List[Dict[str, Any]]:
    """两个会话屏障齐发同一坨扣余请求，返回按标签排序的结果。"""
    barrier = threading.Barrier(2)

    def fire(tag: str, token: str) -> Dict[str, Any]:
        barrier.wait(timeout=15)
        resp = c.post(
            "/api/ship/dispatch",
            headers={"X-Saltbrine-Token": token},
            json={"mound_id": mound_id, "ship_ton": ton, "consignee": "f07甲竞核"},
        )
        try:
            body = resp.json()
        except Exception:
            body = {"raw": resp.text}
        return {"tag": tag, "status": resp.status_code, "body": body}

    with ThreadPoolExecutor(max_workers=2) as pool:
        futs = [
            pool.submit(fire, "会话甲", token_a),
            pool.submit(fire, "会话乙", token_b),
        ]
        return [f.result() for f in futs]


def _detail_code(result: Dict[str, Any]) -> str | None:
    detail = (result.get("body") or {}).get("detail")
    return detail.get("code") if isinstance(detail, dict) else None


def test_jia_http_dual_session_loser_adds_zero_formal_row(client):
    """失败测甲：双会话抢同一坨，败方不得新增正式扣余行（修复前此测红）。"""
    c, store = client
    token_a = login_token(c)
    token_b = login_token(c)  # 同账号的第二个会话：token 不同、username 相同
    assert token_a != token_b

    mid = insert_race_mound(store, RACE_CODE, RACE_SLOT, RACE_TON)
    imprint = rubbing_row(c, token_a, RACE_CODE, RACE_SLOT)
    assert imprint["id"] == mid
    assert abs(float(imprint["remain_ton"]) - RACE_TON) < 1e-9

    before_rows = store.fetch_one(
        "SELECT COUNT(*) AS c FROM sb_shipment WHERE mound_id=?", (mid,)
    )["c"]
    assert before_rows == 0

    results = race_two_sessions(c, token_a, token_b, mid, RACE_TON)
    for r in results:
        print(r["tag"], r["status"], _detail_code(r), str(r["body"])[:220])

    wins = [r for r in results if r["status"] == 200]
    losses = [r for r in results if r["status"] == 409]

    # 甲口径：互斥只许一条占锁 —— 恰一胜一败（基线双 200，此处必红）
    assert len(wins) == 1, f"双成/零成异常：{[(r['tag'], r['status'], r['body']) for r in results]}"
    assert len(losses) == 1, f"败方应整段 409 失败：{[(r['tag'], r['status']) for r in results]}"
    assert _detail_code(losses[0]) in {"MOUND_LOCKED", "SHIP_RACE", "SHIP_OVER"}

    # 败方正式行零增：该坨正式发运行恰为胜方一条
    rows = store.fetch_all(
        "SELECT id, ship_code, ship_ton FROM sb_shipment WHERE mound_id=? ORDER BY id",
        (mid,),
    )
    assert len(rows) == 1, f"败方仍增正式行：{rows}"
    assert abs(float(rows[0]["ship_ton"]) - RACE_TON) < 1e-6

    # 坨余只扣胜方一次：满额抢 → 0，绝不出现负余或二次覆写
    mound = store.fetch_one("SELECT remain_ton, stacked_ton FROM sb_salt_mound WHERE id=?", (mid,))
    assert abs(float(mound["remain_ton"]) - 0.0) < 1e-6, mound

    # 编年审计：胜方 ship_deduct 一条；败方争用 ship_race_lost 至少一条
    audits = c.get("/api/chronicle/audits?limit=200", headers={"X-Saltbrine-Token": token_a}).json()["items"]
    assert any(a["action"] == "ship_deduct" and a["entity_id"] == rows[0]["id"] for a in audits)
    assert any(a["action"] == "ship_race_lost" and a["entity_id"] == mid for a in audits), [
        a["action"] for a in audits
    ]

    # 编年服务的坨时间线与正式行一致
    chrono = c.get(f"/api/chronicle/mound/{mid}", headers={"X-Saltbrine-Token": token_a}).json()["item"]
    assert len(chrono["shipments"]) == 1
    assert abs(sum(float(s["ship_ton"]) for s in chrono["shipments"]) - RACE_TON) < 1e-6


def test_jia_direct_service_concurrent_race_one_formal_row(client):
    """服务层直打：两线程同调 ShipmentFlow.dispatch_deduct，同样只许一条正式行。"""
    c, store = client
    login_token(c)
    mid = insert_race_mound(store, "MOUND-F07JIA-SVC", "YK-风紧-服务-07", RACE_TON)
    flow = app_module.ship_flow
    actor = OperatorProfile(id=1, username="salter", role="writer", display_name="晒盐员·韩潮")

    outcomes: List[Tuple[str, Any]] = []
    barrier = threading.Barrier(2)

    def worker(tag: str) -> None:
        barrier.wait(timeout=15)
        try:
            row = flow.dispatch_deduct(actor, mid, RACE_TON, "f07服务层竞核")
            outcomes.append((tag, ("OK", row.get("ship_code"), row.get("mound_remain_after"))))
        except Exception as exc:  # 败方必须整段失败
            outcomes.append((tag, ("ERR", type(exc).__name__, getattr(exc, "code", None))))

    threads = [threading.Thread(target=worker, args=("A",)), threading.Thread(target=worker, args=("B",))]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    ok = [o for o in outcomes if o[1][0] == "OK"]
    err = [o for o in outcomes if o[1][0] == "ERR"]
    assert len(ok) == 1, f"服务层双成：{outcomes}"
    assert len(err) == 1 and err[0][1][2] in {"MOUND_LOCKED", "SHIP_RACE", "SHIP_OVER"}, outcomes

    count = store.fetch_one("SELECT COUNT(*) AS c FROM sb_shipment WHERE mound_id=?", (mid,))["c"]
    assert count == 1, f"服务层败方仍增正式行，count={count}"
    remain = store.fetch_one("SELECT remain_ton FROM sb_salt_mound WHERE id=?", (mid,))["remain_ton"]
    assert abs(float(remain)) < 1e-6


def test_jia_loser_transaction_rolls_back_lock_and_balance(client):
    """甲事务边界：败方抛错后不得留下自己的占锁行，也不得改动坨余。"""
    c, store = client
    token = login_token(c)
    mid = insert_race_mound(store, "MOUND-F07JIA-TX", "YK-风紧-事务-07", 5.0)
    flow = app_module.ship_flow
    actor = OperatorProfile(id=1, username="salter", role="writer", display_name="韩潮")

    # 胜方先完整扣掉 5 吨（满额）
    win = flow.dispatch_deduct(actor, mid, 5.0, "事务边界", owner="jia-winner-session")
    assert win["mound_remain_after"] == 0.0
    # 败方（另一会话 owner）再来满额：必须整段失败
    with pytest.raises(Exception) as ei:
        flow.dispatch_deduct(actor, mid, 5.0, "事务边界", owner="jia-loser-session")
    assert getattr(ei.value, "code", None) in {"MOUND_LOCKED", "SHIP_RACE", "SHIP_OVER"}

    remain = store.fetch_one("SELECT remain_ton FROM sb_salt_mound WHERE id=?", (mid,))["remain_ton"]
    assert abs(float(remain)) < 1e-6
    locks = store.fetch_all("SELECT holder FROM sb_resource_lock WHERE resource_key=?", (f"mound:{mid}",))
    assert locks == [], f"败方/胜方释放后不应残留活锁行：{locks}"
    count = store.fetch_one("SELECT COUNT(*) AS c FROM sb_shipment WHERE mound_id=?", (mid,))["c"]
    assert count == 1
    # HTTP 侧核拓印仍可读到该坨（页面/台账不因失败事务脏读）
    imprint = rubbing_row(c, token, "MOUND-F07JIA-TX", "YK-风紧-事务-07")
    assert float(imprint["remain_ton"]) == 0.0
