"""写路径资源锁，避免并发扣坨争用。

saltbrine-07（甲路线）口径：占锁认领必须能在调用方 *同一个数据库事务*
的连接上完成（``claim_on_conn``），与发运扣余的坨余更新、正式发运行插入
同生共死；抢锁败方让整段事务回滚，正式行零增。

锁 owner 必须是会话/请求级唯一身份（HTTP 层传 session token），
不得再用 username —— 同一写账号的两个会话是两条独立占锁者。
"""
from __future__ import annotations

from datetime import datetime, timedelta
from typing import Optional

from backend.bindings import StoreBindingMixin
from backend.store import SaltbrineStore

LOCK_TTL_SECONDS = 15


def parse_iso_utc(value: str) -> datetime:
    if value.endswith("Z"):
        value = value[:-1]
    return datetime.fromisoformat(value)


class ResourceMutex(StoreBindingMixin):
    def __init__(self, store: Optional[SaltbrineStore] = None) -> None:
        super().__init__(store)

    def _parse_iso(self, value: str) -> datetime:
        return parse_iso_utc(value)

    def claim_on_conn(
        self,
        conn,
        resource_key: str,
        holder: str,
        ttl_seconds: int = LOCK_TTL_SECONDS,
        now: Optional[datetime] = None,
    ) -> bool:
        """在调用方已开启的事务连接内认领资源锁。

        返回 True：本次调用成为属主（或同属主刷新 TTL），调用方随后的
        扣余写操作与本锁认领在同一事务内提交。
        返回 False：锁仍被 *其它* 未过期属主占用 —— 调用方必须抛错并让
        整个事务回滚（甲路线：败方整段失败）。
        """
        moment = now or datetime.utcnow()
        expires = moment + timedelta(seconds=ttl_seconds)
        now_s = moment.replace(microsecond=0).isoformat() + "Z"
        exp_s = expires.replace(microsecond=0).isoformat() + "Z"
        row = conn.execute(
            "SELECT holder, expires_at FROM sb_resource_lock WHERE resource_key=?",
            (resource_key,),
        ).fetchone()
        if row:
            exp = self._parse_iso(row["expires_at"])
            if exp > moment and row["holder"] != holder:
                return False
        conn.execute(
            """
            INSERT INTO sb_resource_lock(resource_key, holder, acquired_at, expires_at)
            VALUES (?,?,?,?)
            ON CONFLICT(resource_key) DO UPDATE SET
                holder=excluded.holder,
                acquired_at=excluded.acquired_at,
                expires_at=excluded.expires_at
            """,
            (resource_key, holder, now_s, exp_s),
        )
        return True

    def acquire(self, resource_key: str, holder: str, ttl_seconds: int = LOCK_TTL_SECONDS) -> bool:
        now = datetime.utcnow()
        with self.store.transaction() as conn:
            return self.claim_on_conn(conn, resource_key, holder, ttl_seconds, now=now)

    def release(self, resource_key: str, holder: str) -> bool:
        row = self.store.fetch_one(
            "SELECT holder FROM sb_resource_lock WHERE resource_key=?",
            (resource_key,),
        )
        if not row or row["holder"] != holder:
            return False
        self.store.execute("DELETE FROM sb_resource_lock WHERE resource_key=?", (resource_key,))
        return True

    def sweep_expired(self) -> int:
        now_s = self.store.now_iso()
        with self.store.transaction() as conn:
            cur = conn.execute(
                "DELETE FROM sb_resource_lock WHERE expires_at < ?",
                (now_s,),
            )
            return cur.rowcount

    def status(self, resource_key: str) -> Optional[dict]:
        row = self.store.fetch_one(
            "SELECT resource_key, holder, acquired_at, expires_at FROM sb_resource_lock WHERE resource_key=?",
            (resource_key,),
        )
        return row
