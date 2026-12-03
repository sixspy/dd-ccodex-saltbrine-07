# 盐田晒卤结晶台（27-saltbrine）

**所属领域**：其它垂类 · 盐业晒卤结晶与堆坨发运

## 主链路

纳潮池账登记 → 蒸发池卤度采集 → 卤度快照封存 → 结晶出盐分级 → 堆坨入库 → 发运扣坨余盐

## 技术栈

- FastAPI + SQLite（`SALTBRINE_DB`）
- Vue 3 CDN 多页前台（全中文）
- 单服务 Docker，端口 **13140**

## 一键起栈

```bash
cd projects/27-saltbrine
docker compose up -d --build
```

浏览器访问 `http://127.0.0.1:13117/login`

## 本地开发

```bash
pip install -r requirements.txt
set SALTBRINE_DB=data/saltbrine.db
uvicorn app:app --host 127.0.0.1 --port 13140
pytest
```

## 账号

| 账号 | 口令 | 权限 |
|------|------|------|
| salter | brine-demo | 写 |
| viewer | brine-demo | 只读 |

## 空桩

- `backend/refract_stub.py` 外置折光盐度计
- `backend/humidity_stub.py` 滩面湿度仪

未接通时禁止用缓存顶替 live 读数。

## 后端模块

`store` `identity` `mutex` `policy` `tide_flow` `evaporate_flow` `brine_seal_flow` `crystal_flow` `mound_flow` `ship_flow` `refract_stub` `humidity_stub` `chronicle`

## saltbrine-07 · 风紧日双会话同坨扣余（甲路线）

主链路竞态：两个登录会话并发争抢同一坨的发运扣余，互斥只许一条占锁。
本仓**钉死甲路线**：发运扣余（坨余更新 + 正式发运行插入）与同坨占锁
（`sb_resource_lock` 认领）在**同一个 SQLite 事务**内完成；锁属主为会话
token（同账号双会话不视为可重入）；抢锁/核余败方整段回滚（HTTP 409
`MOUND_LOCKED`/`SHIP_RACE`），正式行零增、坨余零改，并写
`ship_race_lost` 编年审计。未实现乙路线的影子扣余匣，禁止半写两路。

开扣纪律「先核木桩拓印」：目标坨 id 只能由台账拓印记录
（`mound_code` 坨号 + `yard_slot` 垛位桩号，种子木桩为
`MOUND-DEMO01` / `YK-东垛-07`）唯一解析；拓印缺失、重名、模糊或垛位
不符即中止，口述坨号无效。

红测（修复前已先见红）与并发脚本：

```bash
pytest tests/sb_f07_ship_race_jia.py tests/sb_f07_home_ui_yi.py tests/sb_f07_mound_race.py -v
pytest                      # pytest.ini 已收 sb_f07_*.py，全量 16 项
python race_sb_f07_ship_mound.py                 # 自起临时服务+临时库，双会话屏障齐发
python race_sb_f07_ship_mound.py --base-url http://127.0.0.1:13140
```

脚本退出码：`0` 甲口径全部成立（恰一胜一败、正式行仅增 1、台账勾稽平、
争用审计在）；`1` 复现双成/多增/勾稽破裂；`3` 木桩拓印核验失败须重拓。
盐田首页与发运扣余页的「坨余可扣实况」只按 `/api/mound/availability`
的 `deductible/locked/remain_ton` 渲染绿「可扣」，扣尽显灰「已扣尽」、
占用显琥珀「占用中」，不为败方亮假绿。