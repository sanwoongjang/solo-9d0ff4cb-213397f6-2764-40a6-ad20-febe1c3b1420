import os
import tempfile
import threading
import time
import unittest
from datetime import datetime, timezone

from inspector.app import create_app
from inspector.scheduler import Scheduler
from inspector.storage import Storage
from inspector.trialwrite import TrialWriter


class WebTest(unittest.TestCase):
    def setUp(self):
        self.tmpdir = tempfile.mkdtemp()
        self.volume = os.path.join(self.tmpdir, "volume")
        os.makedirs(self.volume, exist_ok=True)
        self.storage = Storage(os.path.join(self.tmpdir, "web.db"))
        self.clock_now = datetime(2026, 6, 15, 12, 0, tzinfo=timezone.utc)

        def clock():
            return self.clock_now.replace(tzinfo=None)

        self.sch = Scheduler(
            self.storage, self.volume,
            disk_reader=lambda p: 555,
            clock=clock,
            trial_writer=TrialWriter(self.volume),
        )
        self.app = create_app(scheduler=self.sch)
        self.client = self.app.test_client()

    def test_index_shows_plan(self):
        self.sch.tick()  # 生成当天计划
        resp = self.client.get("/")
        self.assertEqual(resp.status_code, 200)
        body = resp.get_data(as_text=True)
        self.assertIn("2026-06-15", body)
        self.assertIn("09:00", body)
        self.assertIn("待执行", body)

    def test_set_check_time_via_form(self):
        resp = self.client.post("/check-time",
                                data={"check_time": "08:30"},
                                follow_redirects=True)
        self.assertEqual(resp.status_code, 200)
        self.assertEqual(self.storage.get_setting("check_time"), "08:30")
        plan = self.storage.get_plan("2026-06-15")
        self.assertEqual(plan["check_time"], "08:30")

    def test_invalid_check_time_flashes_error(self):
        resp = self.client.post("/check-time",
                                data={"check_time": "99:99"},
                                follow_redirects=True)
        self.assertEqual(resp.status_code, 200)
        self.assertIn("时刻无效", resp.get_data(as_text=True))
        self.assertEqual(self.storage.get_setting("check_time"), "09:00")

    def test_drill_clock_controls(self):
        self.client.post("/clock/advance", data={"seconds": "3600"})
        # 12:00Z + 1h = 13:00Z，恰好到计划时间
        self.sch.tick()
        result = self.storage.get_result("2026-06-15")
        self.assertIsNotNone(result)
        self.assertEqual(result["available_bytes"], 555)

        resp = self.client.get("/")
        self.assertIn("555", resp.get_data(as_text=True))

        self.client.post("/clock/set",
                         data={"utc_time": "2026-06-15T20:00"})
        self.assertEqual(
            self.sch.now_aware_utc(),
            datetime(2026, 6, 15, 20, 0, tzinfo=timezone.utc),
        )
        self.client.post("/clock/reset")
        self.assertEqual(
            self.sch.now_aware_utc(),
            self.clock_now,
        )

    def test_read_error_displayed_on_page(self):
        def failing_reader(path):
            raise PermissionError("volume not mounted")

        self.sch.disk_reader = failing_reader
        self.client.post("/clock/advance", data={"seconds": "3600"})
        self.sch.tick()
        resp = self.client.get("/")
        body = resp.get_data(as_text=True)
        self.assertIn("读盘失败", body)
        self.assertIn("PermissionError", body)
        self.assertIn("volume not mounted", body)

    def _wait_trial_finished(self, timeout=10):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if not self.sch.status()["trial_active"]:
                return
            time.sleep(0.02)
        self.fail("试写线程未在预期时间内结束")

    def test_trial_write_from_index_shows_pass(self):
        resp = self.client.post("/trial-write", follow_redirects=True)
        body = resp.get_data(as_text=True)
        self.assertEqual(resp.status_code, 200)
        self.assertIn("试写已开始", body)
        self._wait_trial_finished()

        trial = self.storage.get_last_trial_write()
        self.assertEqual(trial["status"], "passed")
        self.assertEqual(trial["bytes"], 8 * 1024 * 1024)
        self.assertFalse(os.path.exists(self.sch.writer.trial_dir))

        page = self.client.get("/").get_data(as_text=True)
        self.assertIn("通过", page)
        self.assertIn("8,388,608", page)
        self.assertIn("开始试写", page)

    def test_trial_failure_shows_failed_step_on_index(self):
        def boom(fd):
            raise OSError("read-only file system")

        self.sch.writer._fsync_file = boom
        self.client.post("/trial-write", follow_redirects=True)
        self._wait_trial_finished()

        page = self.client.get("/").get_data(as_text=True)
        self.assertIn("失败", page)
        self.assertIn("刷盘（fsync 文件）", page)
        self.assertIn("read-only file system", page)

    def test_index_shows_deferred_sampling_reason_and_cleanup_button(self):
        os.makedirs(self.sch.writer.trial_dir, exist_ok=True)
        leftover = os.path.join(self.sch.writer.trial_dir, "trial-crash.bin")
        with open(leftover, "wb") as fh:
            fh.write(b"\0" * 1024)

        # 让首次清理失败，模拟启动时清不掉。
        real_unlink = os.unlink
        os.unlink = lambda path: (_ for _ in ()).throw(
            PermissionError("volume busy")
        )
        try:
            self.sch.recover()
        finally:
            os.unlink = real_unlink

        # 到点巡检被暂缓，首页展示原因与等待状态。
        self.client.post("/clock/advance", data={"seconds": "3600"})
        self.sch.tick()
        page = self.client.get("/").get_data(as_text=True)
        self.assertIn("日常巡检暂缓采样", page)
        self.assertIn("volume busy", page)
        self.assertIn("等候试写清理", page)
        self.assertIn("重试清理残留", page)

        # 首页的“重试清理”按钮恢复采样。
        self.client.post("/trial-write/cleanup", follow_redirects=True)
        self.sch.tick()
        page = self.client.get("/").get_data(as_text=True)
        self.assertNotIn("日常巡检暂缓采样", page)
        self.assertIsNotNone(self.storage.get_result("2026-06-15"))


if __name__ == "__main__":
    unittest.main()
