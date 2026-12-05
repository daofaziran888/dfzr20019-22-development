"""批次确认 + 投递回执的端到端持久化契约测试。

覆盖需求场景：
* B19 确认后生成与批次关联的投递回执，返回原投递号与原业务编号；
* 队列繁忙/响应丢失/服务重启后可续办，同批次同目标重试只有一项待投递；
* 不同目标各自推进；未成功创建投递时可查到待办；
* 已确认快照（读数、原确认时刻）不可被补写改变；
* 恢复后第一轮领取拿到意图对应的原业务编号，第二轮不会重复领取同一次外发；
* 刷新批次查询与领取/完成结果一致。
"""

import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

from fastapi import HTTPException

from app import dispatch_feature as queue
from app import batch_feature as bf
from app.batch_feature import BatchConfirm, TargetSpec, confirm_batch, get_batch


class BatchReceiptTests(unittest.TestCase):
    def setUp(self):
        self.temp = self.enterContext(tempfile.TemporaryDirectory())
        self.dir = Path(self.temp)
        self.dispatch_db = self.dir / "deliveries.db"
        self.batch_db = self.dir / "batch_confirm.sqlite3"
        self.env_patch = patch.dict(
            os.environ,
            {"DISPATCH_DB": str(self.dispatch_db), "BATCH_DB": str(self.batch_db)},
        )
        self.env_patch.start()
        self.addCleanup(self.env_patch.stop)

    # -- 基础：确认即回执，回执带原投递号与业务编号 -------------------------

    def test_confirm_creates_frozen_confirmation_and_receipt(self):
        result = confirm_batch(
            {
                "batch_ref": "B19",
                "analyst": "分析员-甲",
                "bridge": "江北大桥",
                "window": "2026-12-05 08:00-09:00",
                "readings": ["位移0.12", "应变3.4", "振动0.08"],
                "targets": [{"target": "第三方评估平台", "target_ref": "PUSH-0003"}],
            }
        )
        self.assertEqual(result["batch_ref"], "B19")
        self.assertEqual(result["status"], "已确认")
        self.assertEqual(len(result["receipts"]), 1)
        receipt = result["receipts"][0]
        self.assertIsInstance(receipt["delivery_id"], int)
        self.assertTrue(receipt["reference"].startswith("B19-"))
        self.assertEqual(receipt["target"], "第三方评估平台")
        self.assertEqual(receipt["target_ref"], "PUSH-0003")
        self.assertFalse(receipt["pending"])
        self.assertIn(receipt["state"], ("待领取", "执行中"))
        # 原确认时刻与采用读数被冻结在批次视图中
        self.assertTrue(result["confirmed_at_text"])
        self.assertEqual(result["readings"], ["位移0.12", "应变3.4", "振动0.08"])
        self.assertEqual(result["snapshot"]["reading_count"], "3")

        # 队列中确实存在对应的原投递，业务编号一致
        jobs = queue.jobs()
        self.assertEqual(len(jobs), 1)
        self.assertEqual(jobs[0]["id"], receipt["delivery_id"])
        self.assertEqual(jobs[0]["reference"], receipt["reference"])
        self.assertEqual(jobs[0]["batch_ref"], "B19")
        self.assertEqual(jobs[0]["target"], "第三方评估平台")

    def test_chinese_keys_and_model_input_are_accepted(self):
        result = confirm_batch(
            {
                "批次编号": "B20",
                "采读数": "读数-9",
                "确认人": "分析员-乙",
                "目标": [{"平台名称": "评估平台乙", "登记编号": "PUSH-0002"}],
            }
        )
        receipt = result["receipts"][0]
        self.assertEqual(receipt["delivery_id"], queue.jobs()[0]["id"])
        self.assertEqual(receipt["reference"], "B20-PUSH-0002")
        self.assertEqual(result["采读数"], "读数-9")
        self.assertEqual(result["确认人"], "分析员-乙")

    # -- 幂等：重复确认同一批次同一目标只对应一项待投递 ---------------------

    def test_repeated_confirm_returns_original_delivery_and_keeps_snapshot(self):
        first = confirm_batch(
            {"batch_ref": "B19", "readings": "原始读数-123", "targets": ["平台A"]}
        )
        first_time = first["confirmed_at"]
        first_delivery = first["receipts"][0]["delivery_id"]
        first_ref = first["receipts"][0]["reference"]

        # 节点没拿到响应，分析员对同一批次和目标再次确认；
        # 这次携带了“补写”的不同读数与负责人，必须被忽略。
        second = confirm_batch(
            {
                "batch_ref": "B19",
                "analyst": "补写者",
                "readings": "被篡改的读数-999",
                "targets": ["平台A"],
                "snapshot": {"readings": "被篡改的读数-999"},
            }
        )
        self.assertEqual(second["confirmed_at"], first_time)
        self.assertEqual(second["confirmed_at_text"], first["confirmed_at_text"])
        self.assertEqual(len(second["receipts"]), 1)
        self.assertEqual(second["receipts"][0]["delivery_id"], first_delivery)
        self.assertEqual(second["receipts"][0]["reference"], first_ref)
        self.assertEqual(second["readings"], "原始读数-123")
        self.assertNotEqual(second["analyst"], "补写者")
        self.assertEqual(second["snapshot"]["readings"], "原始读数-123")

        # 第三次确认（等价于重试）依然只有一条队列投递
        third = confirm_batch({"batch_ref": "B19", "targets": [{"target": "平台A"}]})
        self.assertEqual(third["receipts"][0]["delivery_id"], first_delivery)
        self.assertEqual(len(queue.jobs()), 1)

        # 直接按业务编号重复入队也返回原记录
        again = queue.enqueue(queue.Delivery(reference=first_ref, message=queue.jobs()[0]["message"]))
        self.assertEqual(again["id"], first_delivery)
        self.assertEqual(len(queue.jobs()), 1)

    def test_response_lost_after_enqueue_still_correlates_original(self):
        # 模拟“原提交已在投递库入队，但响应没回到节点”：
        # 先用确定性业务编号把投递写进队列。
        ref = bf._delivery_ref("B19", "平台A", None)
        queued = queue.enqueue(queue.Delivery(reference=ref, message="归集批次 B19 外发；采用读数  lost；投递目标 平台A"))
        original_id = queued["id"]

        result = confirm_batch({"batch_ref": "B19", "readings": "lost", "targets": ["平台A"]})
        receipt = result["receipts"][0]
        self.assertEqual(receipt["delivery_id"], original_id)
        self.assertEqual(receipt["reference"], ref)
        self.assertEqual(len(queue.jobs()), 1)

    # -- 多目标：各自独立进度 ---------------------------------------------

    def test_different_targets_have_independent_progress(self):
        result = confirm_batch(
            {
                "batch_ref": "B21",
                "readings": ["r1", "r2"],
                "targets": [
                    {"target": "平台一", "target_ref": "PUSH-1"},
                    {"target": "平台二", "target_ref": "PUSH-2"},
                ],
            }
        )
        receipts = {r["target"]: r for r in result["receipts"]}
        self.assertEqual(len(receipts), 2)
        self.assertNotEqual(receipts["平台一"]["delivery_id"], receipts["平台二"]["delivery_id"])
        self.assertEqual(len(queue.jobs()), 2)

        lease1 = queue.claim(queue.Lease(worker="node-01"))
        self.assertEqual(lease1["reference"], receipts["平台一"]["reference"])
        queue.acknowledge(lease1["id"], queue.Receipt(token=lease1["token"]))

        lease2 = queue.claim(queue.Lease(worker="node-02"))
        self.assertEqual(lease2["reference"], receipts["平台二"]["reference"])
        self.assertNotEqual(lease2["id"], lease1["id"])

        refreshed = get_batch("B21")
        states = {r["target"]: r["state"] for r in refreshed["receipts"]}
        self.assertEqual(states["平台一"], "已完成")
        self.assertEqual(states["平台二"], "执行中")
        second_receipt = next(r for r in refreshed["receipts"] if r["target"] == "平台二")
        self.assertEqual(second_receipt["worker"], "node-02")
        self.assertEqual(second_receipt["delivery_id"], lease2["id"])

    # -- 队列繁忙：确认与意图已持久，待办可查，恢复后续办 -----------------

    def test_busy_queue_leaves_queryable_todo_then_resume_creates_delivery(self):
        busy_error = sqlite3.OperationalError("database is locked")
        with patch.object(bf, "enqueue_delivery", side_effect=busy_error):
            result = confirm_batch(
                {"batch_ref": "B22", "readings": "busy-readings", "targets": ["繁忙平台"]}
            )
        receipt = result["receipts"][0]
        self.assertIsNone(receipt["delivery_id"])
        self.assertTrue(receipt["pending"])
        self.assertEqual(receipt["state"], "待投递")
        self.assertIn("database is locked", receipt["error"])

        todos = bf.pending_todos()
        self.assertEqual(len(todos), 1)
        self.assertEqual(todos[0]["batch_ref"], "B22")
        self.assertEqual(todos[0]["target"], "繁忙平台")
        # 队列里确实还没有投递
        self.assertEqual(queue.jobs(), [])

        # 队列恢复：重新确认（或 resume）接着办理同一批
        resumed = bf.resume_batch("B22")
        receipt = resumed["receipts"][0]
        self.assertIsInstance(receipt["delivery_id"], int)
        self.assertFalse(receipt["pending"])
        jobs = queue.jobs()
        self.assertEqual(len(jobs), 1)
        self.assertEqual(jobs[0]["id"], receipt["delivery_id"])
        self.assertEqual(jobs[0]["reference"], receipt["reference"])

        # 再次恢复不会重复创建
        bf.reconcile_all()
        self.assertEqual(len(queue.jobs()), 1)
        self.assertEqual(len(bf.pending_todos()), 0)

    def test_repeat_confirm_while_queue_busy_does_not_duplicate_intent(self):
        with patch.object(bf, "enqueue_delivery", side_effect=sqlite3.OperationalError("locked")):
            first = confirm_batch({"batch_ref": "B23", "targets": ["T"]})
            second = confirm_batch({"batch_ref": "B23", "targets": ["T"]})
        self.assertEqual(len(first["receipts"]), 1)
        self.assertEqual(len(second["receipts"]), 1)
        with bf.batch_database() as conn:
            intent_count = conn.execute("SELECT COUNT(*) AS c FROM delivery_intents").fetchone()["c"]
            receipt_count = conn.execute("SELECT COUNT(*) AS c FROM delivery_receipts").fetchone()["c"]
        self.assertEqual(intent_count, 1)
        self.assertEqual(receipt_count, 1)
        bf.resume_batch("B23")
        self.assertEqual(len(queue.jobs()), 1)

    # -- 领取语义：第一轮接到原业务编号，第二轮不重复同一次外发 -------------

    def test_claim_correlates_with_receipt_and_second_claim_skips_leased(self):
        result = confirm_batch({"batch_ref": "B24", "targets": ["唯一目标"]})
        receipt = result["receipts"][0]

        lease = queue.claim(queue.Lease(worker="recovery-node"))
        self.assertEqual(lease["id"], receipt["delivery_id"])
        self.assertEqual(lease["reference"], receipt["reference"])
        self.assertEqual(lease["batch_ref"], "B24")
        self.assertEqual(lease["target"], "唯一目标")

        # 租约 60 秒有效：第二轮领取不会再拿到同一次外发
        with self.assertRaises(HTTPException) as ctx:
            queue.claim(queue.Lease(worker="another-node"))
        self.assertEqual(ctx.exception.status_code, 409)

        # 刷新批次查询仍能对上领取结果
        refreshed = get_batch("B24")
        r = refreshed["receipts"][0]
        self.assertEqual(r["delivery_id"], lease["id"])
        self.assertEqual(r["reference"], lease["reference"])
        self.assertEqual(r["state"], "执行中")
        self.assertEqual(r["worker"], "recovery-node")

        # 完成回执后批次查询变为已完成
        ack = queue.acknowledge(lease["id"], queue.Receipt(token=lease["token"]))
        self.assertEqual(ack["state"], "已完成")
        self.assertEqual(get_batch("B24")["receipts"][0]["state"], "已完成")

    def test_lease_expiry_allows_resume_claim_of_same_original_delivery(self):
        result = confirm_batch({"batch_ref": "B25", "targets": ["过期目标"]})
        receipt = result["receipts"][0]
        lease = queue.claim(queue.Lease(worker="node-a"))
        # 模拟租约过期（服务重启/长时间未 ack）
        with queue.database() as conn:
            conn.execute("UPDATE deliveries SET expires=? WHERE id=?", (time.time() - 1, lease["id"]))
        lease2 = queue.claim(queue.Lease(worker="node-b"))
        self.assertEqual(lease2["id"], receipt["delivery_id"])
        self.assertEqual(lease2["reference"], receipt["reference"])
        self.assertNotEqual(lease2["token"], lease["token"])
        queue.acknowledge(lease2["id"], queue.Receipt(token=lease2["token"]))
        self.assertEqual(get_batch("B25")["receipts"][0]["state"], "已完成")

    # -- 真实进程重启：新解释器凭磁盘库接着办理 -----------------------------

    def test_restart_in_new_process_claim_matches_original_intent(self):
        backend = Path(__file__).resolve().parents[1]
        env = dict(os.environ)
        env.update(
            {
                "DISPATCH_DB": str(self.dispatch_db),
                "BATCH_DB": str(self.batch_db),
                "PYTHONPATH": str(backend) + (os.pathsep + env.get("PYTHONPATH", "") if env.get("PYTHONPATH") else ""),
            }
        )

        script_confirm = (
            "import json; from app.batch_feature import confirm_batch;"
            "r=confirm_batch({'batch_ref':'B19','readings':'重启核对读数',"
            "'targets':[{'target':'重启平台','target_ref':'PUSH-R'}]});"
            "print(json.dumps({'receipt': r['receipts'][0], 'confirmed_at_text': r['confirmed_at_text']}, ensure_ascii=False))"
        )
        out_a = subprocess.run(
            [sys.executable, "-c", script_confirm],
            cwd=backend, env=env, capture_output=True, text=True, timeout=60,
        )
        self.assertEqual(out_a.returncode, 0, out_a.stderr)
        planned = json.loads(out_a.stdout.strip().splitlines()[-1])
        self.assertIsInstance(planned["receipt"]["delivery_id"], int)

        # “服务中途重启”：全新进程，没有任何内存状态
        script_claim = (
            "import json; from app.dispatch_feature import claim, Lease;"
            "from app.batch_feature import get_batch;"
            "l=claim(Lease(worker='restart-node'));"
            "b=get_batch('B19');"
            "print(json.dumps({'lease': l, 'receipt': b['receipts'][0]}, ensure_ascii=False, default=str))"
        )
        out_b = subprocess.run(
            [sys.executable, "-c", script_claim],
            cwd=backend, env=env, capture_output=True, text=True, timeout=60,
        )
        self.assertEqual(out_b.returncode, 0, out_b.stderr)
        recovered = json.loads(out_b.stdout.strip().splitlines()[-1])
        lease = recovered["lease"]
        receipt = recovered["receipt"]
        # 恢复后第一轮领取必须接到这份意图对应的原业务编号与原投递号
        self.assertEqual(lease["id"], planned["receipt"]["delivery_id"])
        self.assertEqual(lease["reference"], planned["receipt"]["reference"])
        self.assertEqual(lease["reference"], receipt["reference"])
        self.assertEqual(receipt["delivery_id"], planned["receipt"]["delivery_id"])
        self.assertEqual(receipt["confirmed_at_text"], planned["confirmed_at_text"])
        self.assertEqual(receipt["readings"] if "readings" in receipt else True, True)

        # 第二轮在新进程里也不会再得到同一次外发（租约生效，队列无其他任务）
        script_second = (
            "from app.dispatch_feature import claim, Lease\n"
            "try:\n"
            "    claim(Lease(worker='restart-node-2'))\n"
            "    print('GOT_OTHER')\n"
            "except Exception as e:\n"
            "    print(type(e).__name__, getattr(e, 'status_code', ''))\n"
        )
        out_c = subprocess.run(
            [sys.executable, "-c", script_second],
            cwd=backend, env=env, capture_output=True, text=True, timeout=60,
        )
        self.assertEqual(out_c.returncode, 0, out_c.stderr)
        self.assertIn("HTTPException 409", out_c.stdout)

    # -- 路由/OpenAPI 契约 --------------------------------------------------

    def test_routes_exist_in_openapi(self):
        from app.main import app

        paths = app.openapi()["paths"]
        for path in (
            "/api/batch-confirmations",
            "/api/batch-confirmations/{batch_ref}",
            "/api/batch-confirmations/{batch_ref}/resume",
            "/api/delivery-receipts",
            "/api/delivery-todos",
            "/api/agg_batch/{entry_id}/confirm-dispatch",
        ):
            self.assertIn(path, paths, f"缺少路由 {path}")


if __name__ == "__main__":
    unittest.main()
