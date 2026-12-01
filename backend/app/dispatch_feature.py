"""Durable handoff queue. Each acquisition and acknowledgement is a single transaction.

派单规则：
- 盲领按节点定位候选：同组其他节点的超时单优先于本节点旧单，其次按超时次数、编号排序，
  避免同一节点反复捞走最早的超时旧单。
- 同一投递连续超时达到阈值后进入暂缓：暂缓期内原节点不可再领，同组其他合格节点仍可经
  消费组续领接口派出，组外节点始终不可领取。
- 每次派单与暂缓事件都写入候选轮转记录，供消费组核对轮转资格与接手续领。
- 所有领取在 ``BEGIN IMMEDIATE`` 事务内以条件更新签发租约，并发请求只有一份有效租约。
"""

from contextlib import contextmanager
import os
from pathlib import Path
import sqlite3
import time
from uuid import uuid4

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

router = APIRouter(prefix="/api/dispatch", tags=["投递"])

# 同一节点连续超时达到该次数后，投递进入暂缓。
MAX_ATTEMPTS_BEFORE_HOLD = 2


def _now() -> float:
    """单独封装时间来源，便于测试用固定时钟验证暂缓边界。"""
    return time.time()


def lease_seconds() -> float:
    return float(os.environ.get("DISPATCH_LEASE_SECONDS", "60"))


def hold_seconds() -> float:
    return float(os.environ.get("DISPATCH_HOLD_SECONDS", "120"))


class Delivery(BaseModel):
    reference: str = Field(min_length=1, max_length=100, pattern=r"\S")
    message: str = Field(min_length=1, max_length=2000, pattern=r"\S")
    group: str | None = Field(default=None, max_length=100)


class Lease(BaseModel):
    worker: str = Field(min_length=1, max_length=100, pattern=r"\S")
    group: str | None = Field(default=None, max_length=100)
    job_id: int | None = None


class Receipt(BaseModel):
    token: str = Field(min_length=1, max_length=100)


class Membership(BaseModel):
    worker: str = Field(min_length=1, max_length=100, pattern=r"\S")


@contextmanager
def database():
    path = Path(os.environ.get("DISPATCH_DB", "runtime/dispatch.sqlite3"))
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        with conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS deliveries (id INTEGER PRIMARY KEY, reference TEXT UNIQUE NOT NULL, message TEXT NOT NULL, worker TEXT, token TEXT, expires REAL, done INTEGER NOT NULL DEFAULT 0)"
            )
            _migrate(conn)
            conn.execute(
                "CREATE TABLE IF NOT EXISTS rotation_logs ("
                "id INTEGER PRIMARY KEY, job_id INTEGER NOT NULL, reference TEXT NOT NULL, "
                "group_name TEXT, worker TEXT, from_worker TEXT, reason TEXT NOT NULL, "
                "detail TEXT NOT NULL, attempts INTEGER NOT NULL, created_at REAL NOT NULL)"
            )
            conn.execute(
                "CREATE TABLE IF NOT EXISTS worker_groups ("
                "group_name TEXT NOT NULL, worker TEXT NOT NULL, seen_at REAL NOT NULL, "
                "PRIMARY KEY(group_name, worker))"
            )
            conn.execute("BEGIN IMMEDIATE")
            yield conn
    finally:
        conn.close()


def _db_path():
    return Path(os.environ.get("DISPATCH_DB", "runtime/dispatch.sqlite3"))


def run_sweep():
    """超时扫描在独立事务中提交，避免后续领取失败（如 409）回滚掉暂缓状态。"""
    conn = sqlite3.connect(_db_path(), timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        with conn:
            _sweep_expired(conn, _now())
    finally:
        conn.close()


def _migrate(conn):
    """补齐旧库中新增的列，已存在的列跳过。"""
    existing = {row["name"] for row in conn.execute("PRAGMA table_info(deliveries)")}
    for column, ddl in [
        ("group_name", "ALTER TABLE deliveries ADD COLUMN group_name TEXT"),
        ("attempts", "ALTER TABLE deliveries ADD COLUMN attempts INTEGER NOT NULL DEFAULT 0"),
        ("timeouts", "ALTER TABLE deliveries ADD COLUMN timeouts INTEGER NOT NULL DEFAULT 0"),
        ("hold_until", "ALTER TABLE deliveries ADD COLUMN hold_until REAL NOT NULL DEFAULT 0"),
        ("last_worker", "ALTER TABLE deliveries ADD COLUMN last_worker TEXT"),
        ("rotations", "ALTER TABLE deliveries ADD COLUMN rotations INTEGER NOT NULL DEFAULT 0"),
    ]:
        if column not in existing:
            conn.execute(ddl)


def public(row):
    if row["done"]:
        state = "已完成"
    elif (row["hold_until"] or 0) > _now():
        state = "暂缓中"
    elif (row["expires"] or 0) > _now():
        state = "执行中"
    else:
        state = "待领取"
    return dict(
        id=row["id"],
        reference=row["reference"],
        message=row["message"],
        state=state,
        worker=row["worker"],
        group=row["group_name"],
        attempts=row["attempts"],
        timeouts=row["timeouts"],
    )


def _log_rotation(conn, row, worker, reason, detail, now):
    conn.execute(
        "INSERT INTO rotation_logs(job_id, reference, group_name, worker, from_worker, reason, detail, attempts, created_at) "
        "VALUES (?,?,?,?,?,?,?,?,?)",
        (
            row["id"],
            row["reference"],
            row["group_name"],
            worker,
            row["last_worker"],
            reason,
            detail,
            row["attempts"],
            now,
        ),
    )
    conn.execute(
        "UPDATE deliveries SET rotations=rotations+1 WHERE id=?", (row["id"],)
    )


def _sweep_expired(conn, now):
    """把超时次数已达阈值且租约已过期的投递转入暂缓，并留下轮转原因。

    超时次数在每次签发租约时累计（领取即代表上一租约未完成），扫描只做状态翻转，
    不逐单累加，避免对本就要被领走的单产生副作用。已暂缓（含到期未派出）的项不重复处理。
    """
    expired = conn.execute(
        "SELECT * FROM deliveries WHERE done=0 AND expires IS NOT NULL AND expires<=? "
        "AND hold_until=0 AND timeouts>=?",
        (now, MAX_ATTEMPTS_BEFORE_HOLD),
    ).fetchall()
    for row in expired:
        hold_until = now + hold_seconds()
        conn.execute(
            "UPDATE deliveries SET hold_until=? WHERE id=?", (hold_until, row["id"])
        )
        stale = dict(row)
        stale["hold_until"] = hold_until
        _log_rotation(
            conn,
            stale,
            None,
            "超时暂缓",
            f"连续超时{row['timeouts']}次，暂缓至{hold_until:.3f}，等待同组其他节点续领",
            now,
        )


def _touch_member(conn, group, worker, now):
    conn.execute(
        "INSERT INTO worker_groups(group_name, worker, seen_at) VALUES (?,?,?) "
        "ON CONFLICT(group_name, worker) DO UPDATE SET seen_at=excluded.seen_at",
        (group, worker, now),
    )


def _is_member(conn, group, worker):
    return conn.execute(
        "SELECT 1 FROM worker_groups WHERE group_name=? AND worker=?",
        (group, worker),
    ).fetchone() is not None


def _issue_lease(conn, row, worker, reason, detail, now):
    """条件更新签发租约：行计数不为 1 说明并发请求已抢先，调用方按冲突处理。"""
    token = uuid4().hex
    expires = now + lease_seconds()
    result = conn.execute(
        "UPDATE deliveries SET worker=?, last_worker=?, token=?, expires=?, "
        "attempts=attempts+1, timeouts=timeouts+1, hold_until=0 "
        "WHERE id=? AND done=0 AND COALESCE(expires,0)<=?",
        (worker, worker, token, expires, row["id"], now),
    )
    if result.rowcount != 1:
        return None
    issued = dict(row)
    issued["worker"] = worker
    _log_rotation(conn, issued, worker, reason, detail, now)
    return dict(
        id=row["id"],
        token=token,
        expires=expires,
        worker=worker,
        rotation=dict(reason=reason, detail=detail, from_worker=row["last_worker"]),
    )


@router.post("/jobs")
def enqueue(item: Delivery):
    with database() as conn:
        conn.execute(
            "INSERT INTO deliveries(reference,message,group_name) VALUES (?,?,?) "
            "ON CONFLICT(reference) DO NOTHING",
            (item.reference, item.message, item.group),
        )
        row = conn.execute(
            "SELECT * FROM deliveries WHERE reference=?", (item.reference,)
        ).fetchone()
        if row["message"] != item.message:
            raise HTTPException(409, "该业务编号已用于另一条消息")
        return public(row)


@router.get("/jobs")
def jobs():
    with database() as conn:
        return [
            public(row)
            for row in conn.execute(
                "SELECT * FROM deliveries ORDER BY id DESC LIMIT 100"
            )
        ]


@router.post("/groups/{group}/members")
def join_group(group: str, item: Membership):
    """节点入组或回组报到，刷新心跳时间。"""
    with database() as conn:
        now = _now()
        _touch_member(conn, group, item.worker, now)
        return dict(group=group, worker=item.worker, seen_at=now)


@router.get("/groups/{group}/members")
def group_members(group: str):
    with database() as conn:
        return [
            dict(worker=row["worker"], seen_at=row["seen_at"])
            for row in conn.execute(
                "SELECT worker, seen_at FROM worker_groups WHERE group_name=? ORDER BY seen_at DESC",
                (group,),
            )
        ]


@router.get("/rotations")
def rotations(job_id: int | None = None):
    """候选轮转记录：消费组据此核对轮转资格、接手续领被暂缓的投递。"""
    with database() as conn:
        if job_id is None:
            rows = conn.execute(
                "SELECT * FROM rotation_logs ORDER BY id DESC LIMIT 200"
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT * FROM rotation_logs WHERE job_id=? ORDER BY id DESC LIMIT 200",
                (job_id,),
            ).fetchall()
        return [dict(row) for row in rows]


@router.post("/claim")
def claim(item: Lease):
    run_sweep()
    with database() as conn:
        now = _now()
        if item.group:
            _touch_member(conn, item.group, item.worker, now)

        if item.job_id is not None:
            target = conn.execute(
                "SELECT * FROM deliveries WHERE id=?", (item.job_id,)
            ).fetchone()
            if target is None:
                raise HTTPException(404, "投递不存在")
            if target["done"]:
                raise HTTPException(409, "投递已完成，不会重新派单")
            # 组隔离优先于状态判断：组外节点任何时刻都不能取得该投递。
            if target["group_name"]:
                if not item.group or not _is_member(
                    conn, target["group_name"], item.worker
                ):
                    raise HTTPException(403, "组外节点不能领取该投递")
            if (target["expires"] or 0) > now:
                raise HTTPException(409, "该投递已有有效租约")
            if (target["hold_until"] or 0) > now:
                raise HTTPException(409, "投递暂缓中，由消费组续领接口处理")
        else:
            # 排除仍在暂缓期内的项；暂缓已到期的项到达恢复边界，可被重新领取。
            # 本次扫描刚转入暂缓的项同样被排除，但其状态与轮转日志已由独立扫描事务提交。
            clauses = ["done=0", "COALESCE(expires,0)<=?", "COALESCE(hold_until,0)<=?"]
            params = [now, now]
            if item.group:
                clauses.append("group_name=?")
                params.append(item.group)
            else:
                clauses.append("group_name IS NULL")
            # 节点定位排序：先把别的节点持有的超时单轮转出去，再按超时次数、编号排队，
            # 本节点反复超时的旧单沉底，不再卡住同组后续投递。
            target = conn.execute(
                "SELECT * FROM deliveries WHERE "
                + " AND ".join(clauses)
                + " ORDER BY CASE WHEN last_worker IS NOT NULL AND last_worker=? THEN 1 ELSE 0 END, "
                "attempts, id LIMIT 1",
                (*params, item.worker),
            ).fetchone()
            if target is None:
                raise HTTPException(409, "暂时没有可领取的投递")

        if target["attempts"] == 0:
            reason, detail = "首次领取", "首次派发"
        elif target["last_worker"] == item.worker:
            reason = "暂缓恢复" if target["hold_until"] else "原节点续领"
            detail = "原节点在暂缓结束后重新领取" if target["hold_until"] else "原节点续领超时单"
        else:
            reason = "轮转续领" if not target["hold_until"] else "暂缓恢复"
            detail = f"节点{item.worker}经轮转取得原由{target['last_worker']}持有的投递"
        lease = _issue_lease(conn, target, item.worker, reason, detail, now)
        if lease is None:
            raise HTTPException(409, "并发领取冲突，租约已被其他节点取得")
        return lease


@router.post("/groups/{group}/recover")
def recover(group: str):
    """消费组续领：把有合格节点的暂缓项实际派出去，找不到节点的保留可恢复等待。"""
    run_sweep()
    with database() as conn:
        now = _now()
        held = conn.execute(
            "SELECT * FROM deliveries WHERE done=0 AND group_name=? AND hold_until>0 "
            "AND COALESCE(expires,0)<=? ORDER BY id",
            (group, now),
        ).fetchall()
        dispatched, waiting = [], []
        for row in held:
            # 暂缓期内原节点被排除；暂缓到期后原节点已可自行显式领取，
            # 续领仍优先把机会交给组内其他合格节点。
            exclude = row["last_worker"] or "" if row["hold_until"] > now else ""
            member = conn.execute(
                "SELECT worker FROM worker_groups WHERE group_name=? AND worker<>? "
                "ORDER BY seen_at DESC LIMIT 1",
                (group, exclude),
            ).fetchone()
            if member is None:
                waiting.append(
                    dict(
                        id=row["id"],
                        reference=row["reference"],
                        last_worker=row["last_worker"],
                        hold_until=row["hold_until"],
                        reason="等待同组其他合格节点，保留可恢复等待",
                    )
                )
                continue
            lease = _issue_lease(
                conn,
                row,
                member["worker"],
                "消费组续领",
                f"消费组按轮转记录将暂缓投递给节点{member['worker']}",
                now,
            )
            if lease is None:
                waiting.append(
                    dict(
                        id=row["id"],
                        reference=row["reference"],
                        reason="并发领取冲突，保留可恢复等待",
                    )
                )
            else:
                dispatched.append(lease)
        return dict(group=group, dispatched=dispatched, waiting=waiting)


@router.post("/jobs/{job_id}/ack")
def acknowledge(job_id: int, receipt: Receipt):
    with database() as conn:
        row = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")
        if row["token"] != receipt.token or (
            not row["done"] and row["expires"] <= _now()
        ):
            raise HTTPException(409, "租约已失效，重新领取后确认")
        conn.execute(
            "UPDATE deliveries SET done=1, timeouts=0, hold_until=0 WHERE id=?",
            (job_id,),
        )
        return dict(id=job_id, state="已完成")
