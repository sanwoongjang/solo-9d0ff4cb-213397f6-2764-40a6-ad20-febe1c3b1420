import os
import tempfile
import threading
import unittest
from datetime import datetime, timedelta, timezone

from inspector import timeutil
from inspector.scheduler import Scheduler
from inspector.storage import Storage
from inspector.trialwrite import TRIAL_SIZE_BYTES, TrialWriter

UTC = timezone.utc


class MutableClock:
    def __init__(self, start_utc: datetime):
        self.now = start_utc.astimezone(UTC).replace(tzinfo=None)

    def __call__(self):
        return self.now

    def advance(self, seconds):
        self.now += timedelta(seconds=seconds)


class BlockingTrialWriter(TrialWriter):
    """真实写盘，但在“写”环节阻塞，用于演练试写占盘窗口。"""

    def __init__(self, volume, **kwargs):
        super().__init__(volume, **kwargs)
        self.entered = threading.Event()
        self.release = threading.Event()

    def _prepare_dir(self):
        super()._prepare_dir()
        self.entered.set()
        self.release.wait(timeout=30)


def make_scheduler(start_utc, writer=None, reader=None, volume=None):
    tmpdir = tempfile.mkdtemp()
    volume = volume or os.path.join(tmpdir, "volume")
    os.makedirs(volume, exist_ok=True)
    storage = Storage(os.path.join(tmpdir, "test.db"))
    clock = MutableClock(start_utc)
    sch = Scheduler(
        storage=storage,
        volume_path=volume,
        disk_reader=reader or (lambda p: 4242),
        poll_interval=0.01,
        clock=clock,
        trial_writer=writer or TrialWriter(volume),
    )
    sch.storage.set_setting("check_time", "09:00")
    return sch, storage, clock, volume


class TrialWriteSchedulerTest(unittest.TestCase):
    def test_only_one_trial_at_a_time(self):
        writer = BlockingTrialWriter(tempfile.mkdtemp())
        sch, storage, _, volume = make_scheduler(
            datetime(2026, 6, 15, 12, 0), writer=writer
        )
        ok, message = sch.start_trial_write()
        self.assertTrue(ok, message)
        self.assertTrue(writer.entered.wait(5))

        ok2, message2 = sch.start_trial_write()
        self.assertFalse(ok2)
        self.assertIn("已有试写正在进行", message2)

        writer.release.set()
        sch.trial_thread.join(timeout=10)
        trial = storage.get_last_trial_write()
        self.assertEqual(trial["status"], "passed")
        self.assertEqual(trial["bytes"], TRIAL_SIZE_BYTES)
        self.assertFalse(sch.status()["trial_residue"])

    def test_trial_in_progress_defers_due_sampling_until_cleanup(self):
        volume = tempfile.mkdtemp()
        writer = BlockingTrialWriter(volume)
        calls = []

        def reader(path):
            calls.append(path)
            return 1000

        sch, storage, clock, _ = make_scheduler(
            datetime(2026, 6, 15, 12, 0), writer=writer, reader=reader,
            volume=volume,
        )
        # 先建出 13:00Z 的计划，再拨到点。
        sch.tick()
        plan = storage.get_plan("2026-06-15")
        self.assertEqual(plan["status"], "pending")
        original_planned = plan["planned_utc"]
        clock.advance(3600)

        ok, _ = sch.start_trial_write()
        self.assertTrue(ok)
        self.assertTrue(writer.entered.wait(5))

        # 试写占盘：到点巡检不采样，标记 waiting 且保留原计划时间。
        sch.tick()
        self.assertEqual(calls, [], "试写占盘时不得采样")
        waiting = storage.get_plan("2026-06-15")
        self.assertEqual(waiting["status"], "waiting")
        self.assertEqual(waiting["planned_utc"], original_planned)
        self.assertIsNone(storage.get_result("2026-06-15"))
        self.assertTrue(sch.status()["sampling_blocked"])

        # 等候期间改时刻：仍按原计划，不重排。
        sch.set_check_time("11:00")
        still = storage.get_plan("2026-06-15")
        self.assertEqual(still["status"], "waiting")
        self.assertEqual(still["planned_utc"], original_planned)
        self.assertEqual(still["check_time"], "09:00")

        # 首页在等候期间照常可读。
        self.assertEqual(sch.status()["today"], "2026-06-15")

        # 清理完成后再 tick，按原计划时间落结果。
        writer.release.set()
        sch.trial_thread.join(timeout=10)
        self.assertFalse(sch.status()["sampling_blocked"])
        sch.tick()
        self.assertEqual(calls, [volume])
        result = storage.get_result("2026-06-15")
        self.assertIsNotNone(result)
        self.assertEqual(result["planned_utc"], original_planned)
        self.assertEqual(storage.get_plan("2026-06-15")["status"], "done")

    def test_residue_at_startup_blocks_sampling_and_reports_reason(self):
        volume = tempfile.mkdtemp()
        writer = TrialWriter(volume)
        os.makedirs(writer.trial_dir)
        leftover = os.path.join(writer.trial_dir, "trial-crash.bin")
        with open(leftover, "wb") as fh:
            fh.write(b"\0" * 4096)

        # 让清理失败一次，模拟重启时清不掉。
        real_unlink = os.unlink
        os.unlink = lambda path: (_ for _ in ()).throw(
            PermissionError("volume busy")
        )
        try:
            sch, storage, clock, _ = make_scheduler(
                datetime(2026, 6, 15, 13, 0), writer=writer, volume=volume
            )
            sch.recover()
        finally:
            os.unlink = real_unlink

        status = sch.status()
        self.assertTrue(status["sampling_blocked"])
        self.assertIn("试写残留", status["sampling_block_reason"])
        self.assertIn("PermissionError", status["sampling_block_reason"])
        self.assertTrue(status["trial_residue"])

        sch.tick()
        self.assertIsNone(storage.get_result("2026-06-15"))
        self.assertEqual(
            storage.get_plan("2026-06-15")["status"], "waiting"
        )

        # 人工处理后重试清理，恢复采样。
        outcome = sch.retry_residue_cleanup()
        self.assertTrue(outcome["ok"], outcome)
        sch.tick()
        self.assertIsNotNone(storage.get_result("2026-06-15"))

    def test_startup_cleanup_success_and_interrupted_record(self):
        volume = tempfile.mkdtemp()
        writer = TrialWriter(volume)
        sch, storage, _, _ = make_scheduler(
            datetime(2026, 6, 15, 12, 0), writer=writer, volume=volume
        )
        # 构造上次进程遗留的 running 记录与残留文件。
        run_id = storage.start_trial_write("2026-06-15T11:00:00+00:00")
        os.makedirs(writer.trial_dir, exist_ok=True)
        with open(os.path.join(writer.trial_dir, "trial-dead.bin"), "wb") as fh:
            fh.write(b"\0" * 1024)

        sch.recover()
        trial = storage.get_last_trial_write()
        self.assertEqual(trial["id"], run_id)
        self.assertEqual(trial["status"], "interrupted")
        self.assertFalse(writer.has_residue())
        cleanup = sch.status()["startup_cleanup"]
        self.assertEqual(cleanup["interrupted_records"], 1)
        self.assertEqual(cleanup["removed"], 1)
        self.assertFalse(sch.status()["sampling_blocked"])

    def test_trial_failure_records_failed_step(self):
        volume = tempfile.mkdtemp()
        writer = TrialWriter(volume)

        def boom(fd):
            raise OSError("fsync not supported")

        writer._fsync_file = boom
        sch, storage, _, _ = make_scheduler(
            datetime(2026, 6, 15, 12, 0), writer=writer, volume=volume
        )
        ok, _ = sch.start_trial_write()
        self.assertTrue(ok)
        sch.trial_thread.join(timeout=10)
        trial = storage.get_last_trial_write()
        self.assertEqual(trial["status"], "failed")
        self.assertEqual(trial["failed_step"], "flush")
        self.assertIn("fsync not supported", trial["error"])
        # 失败后仍清理干净，不阻塞日常采样。
        self.assertFalse(sch.status()["sampling_blocked"])
        self.assertFalse(sch.status()["trial_residue"])

    def test_trial_refused_while_reading_volume(self):
        ent = threading.Event()
        release = threading.Event()

        def slow_reader(path):
            ent.set()
            release.wait(timeout=10)
            return 1

        sch, storage, clock, volume = make_scheduler(
            datetime(2026, 6, 15, 13, 0), reader=slow_reader
        )
        t = threading.Thread(target=sch.tick, daemon=True)
        t.start()
        self.assertTrue(ent.wait(5))
        ok, message = sch.start_trial_write()
        self.assertFalse(ok)
        self.assertIn("读盘", message)
        release.set()
        t.join(timeout=5)


if __name__ == "__main__":
    unittest.main()
