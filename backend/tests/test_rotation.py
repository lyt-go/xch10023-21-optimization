"""候选轮转与消费组续领的契约测试，用固定时钟精确控制租约与暂缓边界。"""

import os
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import patch

from fastapi import HTTPException

from app import dispatch_feature as feature
from app.dispatch_feature import (
    Delivery,
    Lease,
    Membership,
    acknowledge,
    claim,
    enqueue,
    group_members,
    jobs,
    join_group,
    recover,
    rotations,
    Receipt,
)

G21 = "G21"
N1, N2, N3 = "N1", "N2", "N3"
C1, C2 = "C1", "C2"


class RotationTests(unittest.TestCase):
    def setUp(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(
            patch.dict(
                os.environ,
                {
                    "DISPATCH_DB": str(Path(temp) / "deliveries.db"),
                    "DISPATCH_LEASE_SECONDS": "60",
                    "DISPATCH_HOLD_SECONDS": "120",
                },
            )
        )
        self.clock = [1000.0]
        self.enterContext(patch.object(feature, "_now", lambda: self.clock[0]))

    def advance(self, seconds):
        self.clock[0] += seconds

    def enqueue(self, reference):
        return enqueue(Delivery(reference=reference, message=f"消息{reference}", group=G21))

    def join(self, worker):
        return join_group(G21, Membership(worker=worker))

    def claim(self, worker, job_id=None, group=G21):
        return claim(Lease(worker=worker, group=group, job_id=job_id))

    def expire_lease(self):
        self.advance(61)

    def test_held_job_blocks_owner_but_other_member_recovers_it(self):
        c1, c2 = self.enqueue(C1), self.enqueue(C2)
        self.join(N1)

        # C1 在 N1 手上连续超时两次：领-超时-续-超时，第三次领取的扫描即转暂缓。
        first = self.claim(N1)
        self.assertEqual(first["id"], c1["id"])
        self.assertEqual(first["rotation"]["reason"], "首次领取")
        self.expire_lease()
        second = self.claim(N1, job_id=c1["id"])
        self.assertEqual(second["id"], c1["id"])
        self.assertEqual(second["rotation"]["reason"], "原节点续领")
        self.expire_lease()

        # C1 已累计两次超时：本次盲领先触发暂缓扫描，N1 拿到的是后入队的 C2，
        # 最早的超时旧单不再被同一节点反复捞走。
        got = self.claim(N1)
        self.assertEqual(got["id"], c2["id"])
        states = {row["id"]: row["state"] for row in jobs()}
        self.assertEqual(states[c1["id"]], "暂缓中")

        # 暂缓期内原节点显式重领 C1 被拒绝。
        with self.assertRaises(HTTPException) as error:
            self.claim(N1, job_id=c1["id"])
        self.assertEqual(error.exception.status_code, 409)

        # 同组其他合格节点回组：消费组续领把暂缓项实际派给 N2。
        self.join(N2)
        result = recover(G21)
        self.assertEqual(len(result["dispatched"]), 1)
        lease = result["dispatched"][0]
        self.assertEqual(lease["id"], c1["id"])
        self.assertEqual(lease["worker"], N2)
        self.assertEqual(lease["rotation"]["reason"], "消费组续领")

        # N1 不能抢走 N2 持有的有效租约。
        with self.assertRaises(HTTPException) as error:
            self.claim(N1, job_id=c1["id"])
        self.assertEqual(error.exception.status_code, 409)

        # 暂缓原因与后续轮转都能按件查到。
        log = rotations(job_id=c1["id"])
        reasons = [entry["reason"] for entry in log]
        self.assertIn("超时暂缓", reasons)
        self.assertIn("消费组续领", reasons)

    def test_recover_keeps_recoverable_wait_without_qualified_member(self):
        c1 = self.enqueue(C1)
        self.join(N1)
        self.claim(N1)
        self.expire_lease()
        self.claim(N1, job_id=c1["id"])
        self.expire_lease()
        # C1 已超时两次，第三次领取的扫描把它转入暂缓；无其他候选，故返回 409。
        with self.assertRaises(HTTPException):
            self.claim(N1)

        # 组内只有原节点，暂缓项保留为可恢复等待，不签发租约。
        result = recover(G21)
        self.assertEqual(result["dispatched"], [])
        self.assertEqual(len(result["waiting"]), 1)
        self.assertEqual(result["waiting"][0]["id"], c1["id"])
        self.assertEqual(jobs()[0]["state"], "暂缓中")

        # N2 回组后再续领即可派出。
        self.join(N2)
        result = recover(G21)
        self.assertEqual(len(result["dispatched"]), 1)
        self.assertEqual(result["dispatched"][0]["worker"], N2)

    def test_concurrent_claims_at_hold_boundary_issue_single_lease(self):
        c1 = self.enqueue(C1)
        self.join(N1)
        self.claim(N1)
        self.expire_lease()
        self.claim(N1, job_id=c1["id"])
        self.expire_lease()
        # 第三次领取触发 C1 暂缓（已累计两次超时）；无其他候选时返回 409，暂缓已落库。
        with self.assertRaises(HTTPException):
            self.claim(N1)
        hold_until = self.clock[0] + 120

        self.join(N2)
        # 组外节点任何时刻都不能领取该投递。
        with self.assertRaises(HTTPException) as error:
            self.claim(N3, job_id=c1["id"], group="G-OTHER")
        self.assertEqual(error.exception.status_code, 403)

        # 走到 C1 允许恢复的边界，N1 与 N2 同时显式领取 C1。
        self.clock[0] = hold_until
        outcomes, barrier = [], threading.Barrier(2)

        def race(worker):
            barrier.wait()
            try:
                outcomes.append(("ok", worker, self.claim(worker, job_id=c1["id"])))
            except HTTPException as exc:
                outcomes.append(("conflict", worker, exc.status_code, exc.detail))

        threads = [threading.Thread(target=race, args=(w,)) for w in (N1, N2)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        winners = [item for item in outcomes if item[0] == "ok"]
        losers = [item for item in outcomes if item[0] == "conflict"]
        self.assertEqual(len(winners), 1)
        self.assertEqual(len(losers), 1)
        self.assertEqual(losers[0][2], 409)

        # 库里只存在一份有效租约，且与获胜响应的 token 一致。
        import sqlite3

        conn = sqlite3.connect(os.environ["DISPATCH_DB"])
        row = conn.execute(
            "SELECT worker, token, expires, hold_until FROM deliveries WHERE id=?",
            (c1["id"],),
        ).fetchone()
        conn.close()
        self.assertEqual(row[0], winners[0][1])
        self.assertEqual(row[1], winners[0][2]["token"])
        self.assertEqual(row[3], 0)

        # 原来的超时暂缓轮转原因仍然可查，新事件记录了谁因轮转/恢复取得资格。
        log = rotations(job_id=c1["id"])
        reasons = [entry["reason"] for entry in log]
        self.assertIn("超时暂缓", reasons)
        latest = log[0]
        self.assertEqual(latest["worker"], winners[0][1])
        self.assertIn(latest["reason"], ("暂缓恢复", "轮转续领"))

    def test_completed_delivery_is_never_reopened(self):
        c1 = self.enqueue(C1)
        self.join(N1)
        lease = self.claim(N1)
        acknowledge(c1["id"], Receipt(token=lease["token"]))

        # 排序改变后已完成的投递不会重新进入候选。
        with self.assertRaises(HTTPException) as error:
            self.claim(N1)
        self.assertEqual(error.exception.status_code, 409)
        with self.assertRaises(HTTPException) as error:
            self.claim(N1, job_id=c1["id"])
        self.assertEqual(error.exception.status_code, 409)

        # 原编号重放返回原记录，原回执（同 token）依旧有效。
        again = self.enqueue(C1)
        self.assertEqual(again["id"], c1["id"])
        self.assertEqual(again["state"], "已完成")
        acknowledge(c1["id"], Receipt(token=lease["token"]))

    def test_node_localized_ordering_sinks_own_stale_orders(self):
        self.join(N1)
        self.join(N2)

        # N1 持有一张超时一次的旧单（未达暂缓阈值）。
        stale = self.enqueue("C0-stale")
        self.claim(N1, job_id=stale["id"])
        self.expire_lease()

        # 新单 C2 入队：N1 盲领时自己超时的旧单沉底，先取从未碰过的新单。
        c2 = self.enqueue(C2)
        self.assertEqual(self.claim(N1)["id"], c2["id"])

        # 旧单仅超时一次、未达暂缓阈值，仍可领取；N2 盲领经轮转取得别人持有的超时单。
        got = self.claim(N2)
        self.assertEqual(got["id"], stale["id"])
        self.assertEqual(got["rotation"]["reason"], "轮转续领")
        self.assertEqual(got["rotation"]["from_worker"], N1)

        # 入组心跳可查。
        members = {row["worker"] for row in group_members(G21)}
        self.assertEqual(members, {N1, N2})


if __name__ == "__main__":
    unittest.main()
