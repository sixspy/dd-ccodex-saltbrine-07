"""saltbrine-07 · f07 乙目 UI 红测：盐田首页不得为败方亮「可扣」假绿。

任务把三红分属三层：发运扣余服务（sb_f07_ship_race_jia.py）、
锁争用/堆坨台账（sb_f07_mound_race.py）、盐田首页（本文件）。
本仓库统一钉死甲路线（败方整段事务失败、正式行零增）；本测守的是首页层口径：
  首页「坨余可扣实况」的绿色「可扣」徽章只能由服务端
  deductible===true 且 remain>0 且 locked===false 驱动；
  双会话抢同一坨之后，扣尽/占用中的坨必须显示「已扣尽/占用中」，
  绝不允许败方视角仍亮可扣假绿。禁止用单点改文案/硬编码绿色救齐三红。

无浏览器依赖：静态契约（真实 HTTP 取到的 index.html / app.js）+
用本机 Node 沙箱真实执行 app.js 导出的 availabilityBadge 判定函数。
"""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Dict, List

import pytest

ROOT = Path(__file__).resolve().parent.parent
APP_JS = ROOT / "frontend" / "assets" / "app.js"
INDEX_HTML = ROOT / "frontend" / "index.html"

HARNESS_JS = """
const fs = require('fs');
const vm = require('vm');
const appPath = process.argv[2];
const source = fs.readFileSync(appPath, 'utf8');
const sandbox = {
  console: console,
  localStorage: { _m: {}, getItem(k){ return (k in this._m) ? this._m[k] : null; },
    setItem(k,v){ this._m[k]=String(v); }, removeItem(k){ delete this._m[k]; } },
  document: { addEventListener(){}, getElementById(){ return null; }, querySelectorAll(){ return []; } },
  location: { href: '' },
};
sandbox.window = sandbox;
vm.createContext(sandbox);
try { vm.runInContext(source, sandbox, { filename: appPath }); }
catch (e) { console.log(JSON.stringify({ __error__: String(e && e.stack || e) })); process.exit(0); }
const UI = sandbox.SaltbrineUI || (sandbox.window && sandbox.window.SaltbrineUI);
if (!UI || typeof UI.availabilityBadge !== 'function') {
  console.log(JSON.stringify({ __missing__: true }));
} else {
  const rows = JSON.parse(process.env.SB_ROWS || '[]');
  console.log(JSON.stringify(rows.map(function (r) { return { badge: UI.availabilityBadge(r) }; })));
}
"""


def login_token(c) -> str:
    r = c.post("/api/auth/login", json={"username": "salter", "password": "brine-demo"})
    assert r.status_code == 200, r.text
    return r.json()["token"]


def insert_mound(store, code: str, slot: str, remain: float) -> int:
    return int(
        store.execute(
            """
            INSERT INTO sb_salt_mound(
                mound_code, yard_slot, grade_cert_id, stacked_ton, remain_ton,
                stacked_at, stacker
            ) VALUES (?, ?, 1, ?, ?, '2025-12-03T11:00:00Z', 'f07首页红测')
            """,
            (code, slot, remain, remain),
        )
    )


def race_two_sessions(c, token_a: str, token_b: str, mound_id: int, ton: float):
    barrier = threading.Barrier(2)

    def fire(token: str) -> int:
        barrier.wait(timeout=15)
        resp = c.post(
            "/api/ship/dispatch",
            headers={"X-Saltbrine-Token": token},
            json={"mound_id": mound_id, "ship_ton": ton, "consignee": "f07首页假绿核验"},
        )
        return resp.status_code

    with ThreadPoolExecutor(max_workers=2) as pool:
        futs = [pool.submit(fire, token_a), pool.submit(fire, token_b)]
        return [f.result() for f in futs]


def node_badges(tmp_path: Path, rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    node = shutil.which("node")
    if not node:
        pytest.skip("环境无 node，跳过前端徽章函数实跑")
    harness = tmp_path / "sb_badge_harness.js"
    harness.write_text(HARNESS_JS, encoding="utf-8")
    env = dict(os.environ)
    env["SB_ROWS"] = json.dumps(rows, ensure_ascii=False)
    proc = subprocess.run(
        [node, str(harness), str(APP_JS)],
        capture_output=True, text=True, env=env, timeout=60,
    )
    lines = [ln for ln in proc.stdout.strip().splitlines() if ln.strip()]
    assert lines, f"node harness 无输出 rc={proc.returncode} stderr={proc.stderr[-500:]}"
    payload = json.loads(lines[-1])
    if isinstance(payload, dict):
        if payload.get("__missing__"):
            pytest.fail("app.js 未导出 SaltbrineUI.availabilityBadge：首页可扣徽章唯一口径缺失")
        if payload.get("__error__"):
            pytest.fail(f"Node 实跑 app.js 失败：{payload['__error__']}")
    assert isinstance(payload, list), f"node harness 返回结构异常：{payload!r}"
    return [item["badge"] for item in payload]


def test_homepage_artifacts_declare_truthful_deduct_markers(client):
    """首页 HTML/JS 必须提供坨余实况面板与「仅服务端真值亮绿」的徽章口径（修复前红）。"""
    c, _store = client
    page = c.get("/")
    assert page.status_code == 200
    html = page.text
    assert 'data-sb-page="index"' in html
    assert "sb-home-mound-tbody" in html, "盐田首页缺少坨余可扣实况挂载点"
    assert "木桩拓印" in html, "首页缺少开扣前核木桩拓印的纪律提示"

    js = c.get("/assets/app.js")
    assert js.status_code == 200
    source = js.text
    for marker in [
        "/api/mound/availability",
        "availabilityBadge",
        "deductible === true",  # 绿色唯一闸门：服务端显式可扣
        "sb-badge-ok",
        "sb-badge-locked",
        "sb-badge-empty",
        "可扣",
        "占用中",
        "已扣尽",
    ]:
        assert marker in source, f"首页 app.js 缺少真值徽章口径标记：{marker}"


def test_homepage_no_fake_green_after_lost_race(client, tmp_path):
    """核心红测：双会话抢光同一坨后，首页对该坨不得亮可扣假绿。"""
    c, store = client
    token_a = login_token(c)
    token_b = login_token(c)

    code, slot, ton = "MOUND-F07YI-01", "YK-风紧-首页-07", 8.0
    mid = insert_mound(store, code, slot, ton)

    statuses = race_two_sessions(c, token_a, token_b, mid, ton)
    print("race statuses:", statuses)
    assert sorted(statuses) == [200, 409], f"甲口径应为一胜一败，实际 {statuses}"

    # 首页消费的坨余实况接口必须给出权威状态
    avail = c.get("/api/mound/availability", headers={"X-Saltbrine-Token": token_a})
    assert avail.status_code == 200, f"首页实况接口缺失：{avail.status_code} {avail.text[:200]}"
    rows = avail.json()["items"]
    target = [r for r in rows if r["id"] == mid]
    assert len(target) == 1
    row = target[0]
    assert float(row["remain_ton"]) == 0.0
    assert row["locked"] is False
    assert row["deductible"] is False, f"扣尽坨不得标记可扣：{row}"
    assert row["state"] == "empty"

    # 用真实 app.js 的徽章函数判定「赛后实际渲染口径」
    badges = node_badges(tmp_path, [row])
    badge = badges[0]
    assert badge["text"] != "可扣", f"败方/扣尽坨仍亮可扣假绿：{badge}"
    assert badge["cls"] != "sb-badge-ok", f"扣尽坨仍挂绿色徽章类：{badge}"
    assert badge["text"] == "已扣尽"

    # 对照：健康有盐、无锁的坨必须如实亮绿（禁止一刀切全红式假修复）
    healthy = {"deductible": True, "remain_ton": 4.0, "locked": False}
    hb = node_badges(tmp_path, [healthy])[0]
    assert hb == {"text": "可扣", "cls": "sb-badge-ok"}, hb

    # 对照：被活锁占用的坨显示占用中（琥珀），不得绿
    locked = {"deductible": False, "remain_ton": 4.0, "locked": True}
    lb = node_badges(tmp_path, [locked])[0]
    assert lb["text"] == "占用中" and lb["cls"] == "sb-badge-locked", lb


def test_homepage_seed_stake_shows_honest_green_when_available(client, tmp_path):
    """种子木桩 MOUND-DEMO01（余盐 36）在无争用时首页必须如实显示可扣绿。"""
    c, _store = client
    token = login_token(c)
    avail = c.get("/api/mound/availability", headers={"X-Saltbrine-Token": token})
    assert avail.status_code == 200
    seed = [r for r in avail.json()["items"] if r["mound_code"] == "MOUND-DEMO01"]
    assert len(seed) == 1
    row = seed[0]
    assert float(row["remain_ton"]) == 36.0
    assert row["deductible"] is True and row["locked"] is False and row["state"] == "open"
    badge = node_badges(tmp_path, [row])[0]
    assert badge == {"text": "可扣", "cls": "sb-badge-ok"}, badge
