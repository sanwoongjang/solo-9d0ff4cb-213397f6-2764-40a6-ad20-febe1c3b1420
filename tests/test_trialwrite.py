import os
import tempfile
import unittest

from inspector.trialwrite import (
    STEP_LABELS,
    TRIAL_SIZE_BYTES,
    TrialWriter,
)


class TrialWriterTest(unittest.TestCase):
    def setUp(self):
        self.tmpdir = tempfile.mkdtemp()

    def test_real_write_passes_and_cleans_up(self):
        writer = TrialWriter(self.tmpdir)
        steps = []
        outcome = writer.run(on_step=steps.append)
        self.assertTrue(outcome.passed, outcome)
        self.assertEqual(outcome.bytes_written, TRIAL_SIZE_BYTES)
        self.assertEqual(steps, ["prepare", "write", "flush", "verify", "cleanup"])
        self.assertFalse(
            os.path.exists(writer.trial_dir),
            "成功后专用目录与临时文件应被清理",
        )
        self.assertFalse(writer.has_residue())

    def test_write_failure_reports_step_and_cleans_up(self):
        writer = TrialWriter(self.tmpdir)

        def boom(fd):
            raise OSError("disk fsync failed")

        writer._fsync_file = boom
        outcome = writer.run()
        self.assertFalse(outcome.passed)
        self.assertEqual(outcome.failed_step, "flush")
        self.assertIn("OSError", outcome.error)
        self.assertIn("disk fsync failed", outcome.error)
        self.assertIsNone(outcome.cleanup_error)
        self.assertFalse(writer.has_residue(), "失败后仍应清理临时文件")

    def test_prepare_failure_when_volume_missing(self):
        writer = TrialWriter(os.path.join(self.tmpdir, "missing-volume"))
        outcome = writer.run()
        self.assertFalse(outcome.passed)
        self.assertEqual(outcome.failed_step, "prepare")
        self.assertIn("未挂载", outcome.error)
        self.assertEqual(outcome.bytes_written, 0)
        # 不会代用户创建挂载点（否则会悄悄写到容器根盘）。
        self.assertFalse(os.path.exists(writer.volume_path))

    def test_prepare_failure_when_path_is_a_file(self):
        blocker = os.path.join(self.tmpdir, "not-a-dir")
        with open(blocker, "w") as fh:
            fh.write("x")
        outcome = TrialWriter(blocker).run()
        self.assertFalse(outcome.passed)
        self.assertEqual(outcome.failed_step, "prepare")

    def test_cleanup_residue_removes_files_and_dir(self):
        writer = TrialWriter(self.tmpdir)
        os.makedirs(writer.trial_dir)
        leftover = os.path.join(writer.trial_dir, "trial-dead.bin")
        with open(leftover, "wb") as fh:
            fh.write(b"\0" * 1024)
        self.assertTrue(writer.has_residue())

        result = writer.cleanup_residue()
        self.assertEqual(result.remaining_files, [])
        self.assertEqual(result.errors, [])
        self.assertFalse(os.path.exists(writer.trial_dir))
        self.assertFalse(writer.has_residue())

    def test_cleanup_failure_is_reported_and_left_for_retry(self):
        writer = TrialWriter(self.tmpdir)
        os.makedirs(writer.trial_dir)
        leftover = os.path.join(writer.trial_dir, "trial-dead.bin")
        with open(leftover, "wb") as fh:
            fh.write(b"\0" * 1024)

        real_unlink = os.unlink
        os.unlink = lambda path: (_ for _ in ()).throw(
            PermissionError("read-only volume")
        )
        try:
            result = writer.cleanup_residue()
        finally:
            os.unlink = real_unlink
        self.assertTrue(result.errors)
        self.assertIn("PermissionError", result.errors[0])
        self.assertEqual(result.remaining_files, [leftover])
        self.assertTrue(writer.has_residue())

    def test_step_labels_cover_all_steps(self):
        for step in ("prepare", "write", "flush", "verify", "cleanup"):
            self.assertIn(step, STEP_LABELS)


if __name__ == "__main__":
    unittest.main()
