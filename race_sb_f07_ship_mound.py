#!/usr/bin/env python3
"""saltbrine-07 · 风紧日双会话争抢同一坨发运扣余 —— 并发双请求复现/核验脚本。

路线口径（钉死甲，禁止半写两路）：
  甲写法 —— 发运扣余（坨余 UPDATE + 正式发运行 INSERT）与同坨占锁
  （sb_resource_lock 认领）放进 *同一个 SQLite 数据库事务*；
  抢锁败方整段事务回滚失败，正式发运行零增、坨余零改。
  本脚本不实现、不验证乙路线的影子扣余匣。

「风紧日先核木桩拓印再开扣」：
  开扣前必须用台账服务返回的木桩拓印记录（mound_code 坨号 + yard_slot 垛位桩号）
  唯一核定目标坨，mound_id 只允许从拓印记录解析；口述坨号/裸传 id 一律无效。
  拓印缺失、重名、印记模糊（空字段/编码不合规/垛位不符）时中止，退出码 3，
  要求重拓后再开扣，绝不用口述代签。

两种跑法：
  1) 自起临时服务（默认，最省事，库为临时库 + 种子）：
       python race_sb_f07_ship_mound.py
  2) 打已在运行的服务（例如 docker compose / uvicorn 13140）：
       python race_sb_f07_ship_mound.py --base-url http://127.0.0.1:13140
       python race_sb_f07_ship_mound.py --base-url http://127.0.0.1:13140 \
           --mound-code MOUND-DEMO01 --yard-slot YK-东垛-07 --ton 1.0

退出码：0=甲口径全部成立（单成、败方整段失败、正式行仅增 1、台账勾稽平、审计有争用记录）；
       1=复现双成/正式行多增/坨余勾稽破裂（缺陷仍在，红灯）；
       3=木桩拓印核验失败（须重拓）；4=无法连接服务或登录失败。
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

import httpx  # noqa: E402

DEFAULT_MOUND_CODE = "MOUND-DEMO01"
DEFAULT_YARD_SLOT = "YK-东垛-07"  # 种子里 saltbrine-07 的东垛 07 号木桩
DEFAULT_USER = "salter"
DEFAULT_PASSWORD = "brine-demo"

# 拓印印记合规形态：坨号 MOUND-xxxx；垛位 YK-区段-编号。模糊印记不得开扣。
RUBBING_CODE_RE = re.compile(r"^MOUND-[A-Z0-9][A-Z0-9_-]{2,}$")
RUBBING_SLOT_RE = re.compile(r"^YK-\S+-\d+$")

EXIT_OK = 0
EXIT_RACE_BUG = 1
EXIT_RUBBING = 3
EXIT_CONNECT = 4


class RubbingError(RuntimeError):
    """木桩拓印核验失败：模糊/缺失/重名/不符，须重拓再开扣。"""


def verify_stake_rubbing(
    fetch_json: Callable[[str], Dict[str, Any]],
    mound_code: str,
    yard_slot: Optional[str] = None,
) -> Dict[str, Any]:
    """用堆坨台账服务的拓印记录核定目标坨，返回权威坨行（含 id / remain_ton）。

    ``fetch_json`` 由调用方绑定鉴权与 base_url；测试里可直接包 TestClient。
    """
    data = fetch_json("/api/mound/list")
    items = data.get("items", []) if isinstance(data, dict) else []
    matches = [m for m in items if m.get("mound_code") == mound_code]
    if len(matches) != 1:
        raise RubbingError(
            f"木桩拓印坨号 {mound_code!r} 在台账中命中 {len(matches)} 条（须唯一一条）；"
            "拓印模糊/重名须重拓再开扣，口述坨号无效"
        )
    row = matches[0]
    code = str(row.get("mound_code") or "").strip()
    slot = str(row.get("yard_slot") or "").strip()
    if not RUBBING_CODE_RE.match(code) or not slot or not RUBBING_SLOT_RE.match(slot):
        raise RubbingError(
            f"木桩拓印模糊：坨号={code!r} 垛位={slot!r} 印记不合规或残缺；须重拓再开扣，"
            "红漆吹落不得口述代签"
        )
    if yard_slot and slot != yard_slot.strip():
        raise RubbingError(
            f"木桩拓印垛位不符：拓印印记={slot!r}，现场核对={yard_slot!r}；"
            "红漆桩号不一致禁止开扣"
        )
    if row.get("id") is None:
        raise RubbingError("拓印记录缺少台账主键 id，无法据此开扣")
    return row


def _login(client: httpx.Client, user: str, password: str) -> str:
    r = client.post(
        "/api/auth/login", json={"username": user, "password": password}
    )
    if r.status_code != 200:
        raise ConnectionError(f"登录失败 {user}: HTTP {r.status_code} {r.text[:200]}")
    return r.json()["token"]


def _fire_race(
    base_url: str,
    token_a: str,
    token_b: str,
    mound_id: int,
    ton: float,
    consignee: str,
) -> List[Dict[str, Any]]:
    barrier = threading.Barrier(2)

    def fire(tag: str, token: str) -> Dict[str, Any]:
        barrier.wait(timeout=15)  # 两班同时抬手，最大化同坨争用窗口
        started = time.monotonic()
        try:
            with httpx.Client(base_url=base_url, timeout=30.0) as cli:
                resp = cli.post(
                    "/api/ship/dispatch",
                    headers={"X-Saltbrine-Token": token},
                    json={
                        "mound_id": mound_id,
                        "ship_ton": ton,
                        "consignee": consignee,
                    },
                )
            try:
                body = resp.json()
            except Exception:
                body = {"raw": resp.text}
            return {
                "tag": tag,
                "status": resp.status_code,
                "body": body,
                "elapsed_ms": round((time.monotonic() - started) * 1000, 1),
            }
        except Exception as exc:  # 网络层异常也算一次失败请求
            return {"tag": tag, "status": -1, "body": {"error": repr(exc)}, "elapsed_ms": -1}

    with ThreadPoolExecutor(max_workers=2) as pool:
        futs = [
            pool.submit(fire, "甲班·会话A", token_a),
            pool.submit(fire, "乙班·会话B", token_b),
        ]
        return [f.result() for f in futs]


# 延迟导入，便于测试 import 本模块而不拉起服务
def start_embedded_server(port: int) -> tuple[Any, Path, threading.Thread]:
    db_dir = Path(tempfile.mkdtemp(prefix="saltbrine-f07-"))
    db_path = db_dir / "saltbrine-f07.db"
    os.environ["SALTBRINE_DB"] = str(db_path)
    os.environ.setdefault("SALTBRINE_PORT", str(port))

    from backend.store import SaltbrineStore

    store = SaltbrineStore(str(db_path))
    store.load_seed_file(ROOT / "fixtures" / "seed.json")

    import uvicorn
    import app as app_module

    config = uvicorn.Config(app_module.app, host="127.0.0.1", port=port, log_level="warning")
    server = uvicorn.Server(config)
    thread = threading.Thread(target=server.run, name="sb-f07-uvicorn", daemon=True)
    thread.start()

    deadline = time.time() + 20
    last_err: Optional[str] = None
    while time.time() < deadline:
        try:
            r = httpx.get(f"http://127.0.0.1:{port}/api/health", timeout=1.0)
            if r.status_code == 200 and r.json().get("status") == "ok":
                return server, db_path, thread
        except Exception as exc:
            last_err = repr(exc)
            time.sleep(0.2)
    raise ConnectionError(f"内嵌服务 20s 内未就绪: {last_err}")


def _detail_code(result: Dict[str, Any]) -> Optional[str]:
    body = result.get("body") or {}
    detail = body.get("detail")
    if isinstance(detail, dict):
        return detail.get("code")
    if isinstance(body, dict):
        return body.get("code")
    return None


def run_against(base_url: str, args: argparse.Namespace) -> int:
    print("=" * 72)
    print("saltbrine-07 · 风紧日双会话同坨扣余竞核（路线钉死：甲）")
    print(f"目标服务: {base_url}")
    print("=" * 72)

    with httpx.Client(base_url=base_url, timeout=30.0) as client:
        try:
            token_a = _login(client, args.user, args.password)
            token_b = _login(client, args.user, args.password)
        except ConnectionError as exc:
            print(f"[连接失败] {exc}")
            return EXIT_CONNECT
        print(f"双会话登录完成：会话A={token_a[:10]}… 会话B={token_b[:10]}…（两 token 不同）")
        assert token_a != token_b

        auth_get = lambda path: client.get(  # noqa: E731
            path, headers={"X-Saltbrine-Token": token_a}
        ).json()

        # —— 第一步：核木桩拓印，再开扣 ——
        try:
            rubbing = verify_stake_rubbing(auth_get, args.mound_code, args.yard_slot)
        except RubbingError as exc:
            print(f"\n[拓印核验中止] {exc}")
            return EXIT_RUBBING
        mid = int(rubbing["id"])
        remain0 = round(float(rubbing["remain_ton"]), 4)
        ton = float(args.ton) if args.ton is not None else remain0
        print(
            f"\n[木桩拓印已核] 坨号={rubbing['mound_code']} 垛位={rubbing['yard_slot']} "
            f"台账id={mid} 拓印余盐={remain0:.2f} 吨"
        )
        print(f"[开扣指令] 两班各请扣 {ton:.2f} 吨（{'按拓印余盐满额抢' if args.ton is None else '指定吨数'}）")

        chrono0 = auth_get(f"/api/chronicle/mound/{mid}").get("item") or {}
        ships0 = chrono0.get("shipments") or []
        stacked = float(chrono0.get("stacked_ton", rubbing.get("stacked_ton", remain0)))
        n_before = len(ships0)

        # —— 第二步：并发双请求 ——
        print("\n[并发双请求] 屏障齐发 …")
        results = _fire_race(base_url, token_a, token_b, mid, ton, args.consignee)
        for r in sorted(results, key=lambda x: x["tag"]):
            if r["status"] == 200:
                item = (r["body"] or {}).get("item", {})
                print(
                    f"  {r['tag']}: HTTP 200  单号={item.get('ship_code')} "
                    f"扣后余={item.get('mound_remain_after')}  {r['elapsed_ms']}ms"
                )
            else:
                print(
                    f"  {r['tag']}: HTTP {r['status']}  code={_detail_code(r)} "
                    f"msg={((r.get('body') or {}).get('detail') or {}).get('message') if isinstance((r.get('body') or {}).get('detail'), dict) else (r.get('body'))}  {r['elapsed_ms']}ms"
                )

        # —— 第三步：事后核坨（台账/编年/锁） ——
        rubbing1 = verify_stake_rubbing(auth_get, args.mound_code, args.yard_slot)
        chrono1 = auth_get(f"/api/chronicle/mound/{mid}").get("item") or {}
        ships1 = chrono1.get("shipments") or []
        remain1 = round(float(chrono1.get("remain_ton", rubbing1.get("remain_ton"))), 4)
        n_after = len(ships1)
        sum_shipped = round(sum(float(s.get("ship_ton", 0)) for s in ships1), 4)
        lock_state = auth_get(f"/api/mutex/status/mound:{mid}")
        audits = auth_get("/api/chronicle/audits?limit=200").get("items", [])
        race_lost_audits = [
            a for a in audits
            if a.get("action") == "ship_race_lost" and a.get("entity_id") == mid
        ]
        deduct_audits = [
            a for a in audits if a.get("action") == "ship_deduct" and a.get("entity_id") in
            {s.get("id") for s in ships1}
        ]

    wins = [r for r in results if r["status"] == 200]
    losses = [r for r in results if r["status"] == 409]
    loser_codes = [_detail_code(r) for r in losses]

    checks = {
        "互斥单成（恰一胜一败）": len(wins) == 1 and len(losses) == 1,
        "败方为争用/核余整段失败(409)": all(c in {"MOUND_LOCKED", "SHIP_RACE", "SHIP_OVER"} for c in loser_codes) and bool(loser_codes),
        f"正式发运行本次仅增 1（前{n_before}→后{n_after}）": n_after - n_before == 1,
        f"坨余仅扣胜方一次 {remain0:.2f}→{remain1:.2f}（期望 {round(remain0 - ton, 4):.2f}）": abs(remain1 - round(remain0 - ton, 4)) <= 0.01,
        f"堆坨台账勾稽平：stacked {stacked:.2f} - 发运合计 {sum_shipped:.2f} = {round(stacked - sum_shipped, 2):.2f} vs 余盐 {remain1:.2f}": abs(round(stacked - sum_shipped, 4) - remain1) <= 0.02,
        "争用后占锁已释放（无活锁残留）": bool(lock_state.get("free")) or not lock_state.get("holder"),
        f"编年审计留有败方争用记录 ship_race_lost（{len(race_lost_audits)} 条）": len(race_lost_audits) >= 1,
    }

    print("\n" + "-" * 72)
    print("[核坨结果]")
    print(f"  胜方数={len(wins)} 败方数={len(losses)} 败方错误码={loser_codes}")
    print(f"  正式发运行：前 {n_before} / 后 {n_after} / 本次新增 {n_after - n_before}")
    print(f"  坨余：{remain0:.2f} → {remain1:.2f}；全坨发运合计={sum_shipped:.2f}；入库吨={stacked:.2f}")
    print(f"  锁状态：{json.dumps(lock_state, ensure_ascii=False)}")
    print(f"  编年：ship_deduct 相关 {len(deduct_audits)} 条，ship_race_lost {len(race_lost_audits)} 条")
    if race_lost_audits:
        for a in race_lost_audits[-2:]:
            print(f"    - audit#{a.get('id')} {a.get('logged_at')} actor={a.get('actor')} detail={a.get('detail')}")
    print("-" * 72)
    for name, ok in checks.items():
        print(f"  [{'PASS' if ok else 'FAIL'}] {name}")

    if all(checks.values()):
        print("\n[绿·甲口径成立] 双会话争抢同一坨：一条占锁，败方整段回滚，正式扣余行零增，台账勾稽平。")
        return EXIT_OK
    print(
        "\n[红·复现竞态缺陷] 双成或正式行多增/勾稽破裂/审计缺失 —— "
        "当前实现未满足甲口径，须先见红再改，禁止半写乙路。"
    )
    return EXIT_RACE_BUG


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="saltbrine-07 双会话同坨扣余并发竞核脚本（甲路线）")
    p.add_argument("--base-url", default=None, help="已运行服务地址；缺省则自起临时 uvicorn + 临时库")
    p.add_argument("--port", type=int, default=13140, help="内嵌服务端口（默认 13140）")
    p.add_argument("--mound-code", default=DEFAULT_MOUND_CODE, help="木桩拓印坨号（台账唯一印记）")
    p.add_argument("--yard-slot", default=DEFAULT_YARD_SLOT, help="木桩拓印垛位桩号；传空串可跳过垛位核对")
    p.add_argument("--ton", type=float, default=None, help="每会话请扣吨数；缺省按拓印余盐满额")
    p.add_argument("--user", default=DEFAULT_USER)
    p.add_argument("--password", default=DEFAULT_PASSWORD)
    p.add_argument("--consignee", default="风紧双班竞扣")
    return p


def main(argv: Optional[List[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    server = None
    thread = None
    db_path: Optional[Path] = None
    base_url = args.base_url
    try:
        if not base_url:
            server, db_path, thread = start_embedded_server(args.port)
            base_url = f"http://127.0.0.1:{args.port}"
            print(f"[内嵌服务] 临时库={db_path} base={base_url}")
        args.yard_slot = args.yard_slot or None
        return run_against(base_url, args)
    except RubbingError as exc:
        print(f"[拓印核验中止] {exc}")
        return EXIT_RUBBING
    except (ConnectionError, httpx.HTTPError) as exc:
        print(f"[连接失败] {exc}")
        return EXIT_CONNECT
    finally:
        if server is not None:
            try:
                server.should_exit = True
                if thread is not None:
                    thread.join(timeout=10)
            except Exception:
                pass


if __name__ == "__main__":
    raise SystemExit(main())
