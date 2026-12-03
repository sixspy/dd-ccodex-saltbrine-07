"""发运扣坨余盐。

saltbrine-07 钉死甲路线（禁止半写乙影子匣）：
  发运扣余与同坨占锁放进 *同一个数据库事务* ——
  事务内依次完成 占锁认领(sb_resource_lock) → 重读坨余并核额 →
  正式分级证复核 → UPDATE 坨余 → INSERT 正式发运行，随后一次提交。
  抢锁败方/核余败方抛 PolicyViolation，事务整体回滚：
  败方正式发运行零增、坨余零改、锁认领不留痕，并写 ship_race_lost 编年。

锁 owner 为会话/请求级唯一身份（API 层传 session token），
同一写账号的两个会话互不视为可重入。
"""
from __future__ import annotations

import secrets
from typing import Any, Dict, List, Optional

from backend.identity import OperatorProfile
from backend.mutex import ResourceMutex
from backend.policy import BrinePolicy, PolicyViolation
from backend.bindings import StoreBindingMixin
from backend.store import SaltbrineStore

# 争用类败方：需要在编年审计留痕（普通业务拒单如资质不合格不在此列）
_RACE_FAILURE_CODES = {"MOUND_LOCKED", "SHIP_RACE"}


def _ship_code() -> str:
    return "SHIP-" + secrets.token_hex(4).upper()


class ShipmentFlow(StoreBindingMixin):
    def __init__(
        self,
        store: Optional[SaltbrineStore] = None,
        policy: Optional[BrinePolicy] = None,
        mutex: Optional[ResourceMutex] = None,
    ) -> None:
        super().__init__(store)
        self._policy_override = policy
        self._mutex_override = mutex

    @property
    def policy(self) -> BrinePolicy:
        if self._policy_override is not None:
            return self._policy_override
        return BrinePolicy(self.store)

    @property
    def mutex(self) -> ResourceMutex:
        if self._mutex_override is not None:
            return self._mutex_override
        return ResourceMutex(self.store)

    def list_shipments(self, limit: int = 60) -> List[Dict[str, Any]]:
        return self.store.fetch_all(
            """
            SELECT sh.*, m.mound_code, m.remain_ton AS mound_remain, g.cert_code
            FROM sb_shipment sh
            JOIN sb_salt_mound m ON m.id=sh.mound_id
            JOIN sb_crystal_grade g ON g.id=sh.grade_cert_id
            ORDER BY sh.shipped_at DESC LIMIT ?
            """,
            (limit,),
        )

    def get_shipment(self, ship_id: int) -> Optional[Dict[str, Any]]:
        return self.store.fetch_one("SELECT * FROM sb_shipment WHERE id=?", (ship_id,))

    def dispatch_deduct(
        self,
        actor: OperatorProfile,
        mound_id: int,
        ship_ton: float,
        consignee: str,
        owner: Optional[str] = None,
    ) -> Dict[str, Any]:
        if not isinstance(ship_ton, (int, float)) or ship_ton <= 0:
            raise PolicyViolation("SHIP_ZERO", "发运吨数须大于零")

        lock_key = f"mound:{mound_id}"
        # owner 必须会话/请求级唯一：HTTP 传 ticket.token；
        # 直调服务而未显式传 owner 时，按本次调用生成一次性属主，
        # 绝不能回落成 username（同账号双会话会被误判可重入而双成）。
        owner_key = owner or f"{actor.username}:call-{secrets.token_hex(10)}"
        code = _ship_code()
        shipped_at = self.store.now_iso()
        new_remain: Optional[float] = None
        ship_id: Optional[int] = None

        try:
            # 甲路线核心：占锁与扣余同一数据库事务，败方整段回滚。
            with self.store.transaction() as conn:
                acquired = self.mutex.claim_on_conn(conn, lock_key, owner_key)
                if not acquired:
                    raise PolicyViolation(
                        "MOUND_LOCKED",
                        "堆坨正被另一会话占用，抢锁败方整段失败，正式扣余行零增",
                    )

                fresh = conn.execute(
                    """
                    SELECT remain_ton, grade_cert_id
                    FROM sb_salt_mound WHERE id=?
                    """,
                    (mound_id,),
                ).fetchone()
                if not fresh:
                    raise PolicyViolation("MOUND_MISSING", "堆坨不存在")
                if ship_ton > float(fresh["remain_ton"]) + 1e-6:
                    raise PolicyViolation(
                        "SHIP_RACE",
                        "坨余已被并行会话扣减或超出坨内余盐，本次扣余整段失败，请核木桩拓印后重试",
                    )

                # 权威资质复核（policy 复用同一线程连接，处于本事务内）
                self.policy.assert_grade_qualified_for_ship(fresh["grade_cert_id"])

                new_remain = round(float(fresh["remain_ton"]) - float(ship_ton), 4)
                conn.execute(
                    "UPDATE sb_salt_mound SET remain_ton=? WHERE id=?",
                    (new_remain, mound_id),
                )
                cur = conn.execute(
                    """
                    INSERT INTO sb_shipment(
                        ship_code, mound_id, grade_cert_id, ship_ton, consignee,
                        shipped_at, dispatcher
                    ) VALUES (?,?,?,?,?,?,?)
                    """,
                    (
                        code,
                        mound_id,
                        fresh["grade_cert_id"],
                        ship_ton,
                        consignee,
                        shipped_at,
                        actor.display_name,
                    ),
                )
                ship_id = int(cur.lastrowid)
        except PolicyViolation as exc:
            # 失败事务已回滚：锁认领/坨余/正式行均不留痕；争用败方入编年审计
            if exc.code in _RACE_FAILURE_CODES:
                self.store.audit(
                    "ship_race_lost",
                    "salt_mound",
                    mound_id,
                    actor.username,
                    {
                        "code": exc.code,
                        "ship_ton": ship_ton,
                        "owner": owner_key,
                        "message": exc.message,
                    },
                )
            raise
        finally:
            # 锁行随胜方事务一起提交后，由属主显式释放；
            # 败方/回滚方的 owner 与锁属主不符，release 为 no-op。
            self.mutex.release(lock_key, owner_key)

        self.store.audit(
            "ship_deduct",
            "shipment",
            ship_id,
            actor.username,
            {
                "ship_code": code,
                "ship_ton": ship_ton,
                "remain": new_remain,
                "lock_owner": owner_key,
                "route": "jia-single-transaction",
            },
        )
        out = self.get_shipment(ship_id) or {}
        out["mound_remain_after"] = new_remain
        return out
