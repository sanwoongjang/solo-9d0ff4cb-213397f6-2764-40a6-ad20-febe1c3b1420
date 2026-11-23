"""试写服务卷：在专用目录里真实写入 8 MiB，刷盘并清理后才算通过。

设计要点：
- 试写在独立线程执行，不占用调度锁；网页在试写期间照常可看可改。
- 每一步都有可展示的“环节”标签，失败时记录首个出错环节。
- 只有“写入 + fsync + 校验 + 删除临时文件 + 目录刷盘”全部成功才返回 passed。
- 失败后仍会尝试清理；若清理不掉，残留文件会被记录，调度器据此暂缓采样。
- 重启时调用 ``cleanup_residue`` 清理上次遗留的试写文件。

该类不依赖 Scheduler，便于单独测试；磁盘操作可通过覆盖受保护方法注入故障。
"""
from __future__ import annotations

import errno
import os
import shutil
import time
import uuid
from dataclasses import dataclass, field
from typing import Callable, Optional

TRIAL_SIZE_BYTES = 8 * 1024 * 1024
TRIAL_DIR_NAME = ".volume-inspector-trial"
CHUNK_SIZE = 1024 * 1024

# 出错环节的展示名，按执行顺序排列。
STEP_LABELS = {
    "prepare": "准备专用目录",
    "write": "写入 8 MiB",
    "flush": "刷盘（fsync 文件）",
    "verify": "校验文件大小",
    "cleanup": "删除临时文件并清理目录",
}

StepCallback = Callable[[str], None]


class TrialWriteError(RuntimeError):
    def __init__(self, step: str, error: BaseException):
        super().__init__(f"{STEP_LABELS.get(step, step)}失败：{error}")
        self.step = step
        self.error = error


@dataclass
class TrialOutcome:
    passed: bool
    bytes_written: int
    duration_seconds: float
    failed_step: Optional[str] = None
    error: Optional[str] = None
    cleanup_error: Optional[str] = None
    file_removed: bool = False


@dataclass
class ResidueCleanup:
    removed: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)
    remaining_files: list[str] = field(default_factory=list)
    dir_removed: bool = True


class TrialWriter:
    def __init__(self, volume_path: str,
                 size_bytes: int = TRIAL_SIZE_BYTES,
                 dir_name: str = TRIAL_DIR_NAME,
                 chunk_size: int = CHUNK_SIZE,
                 chunk_delay: float = 0.0):
        self.volume_path = volume_path
        self.size_bytes = size_bytes
        self.dir_name = dir_name
        self.chunk_size = max(1, min(chunk_size, size_bytes))
        self.chunk_delay = max(0.0, chunk_delay)

    @property
    def trial_dir(self) -> str:
        return os.path.join(self.volume_path, self.dir_name)

    # ---- 供调度器/网页查询 ----------------------------------------------
    def has_residue(self) -> bool:
        """专用目录下是否还有遗留文件（空目录不算占盘）。"""
        try:
            with os.scandir(self.trial_dir) as it:
                for entry in it:
                    if entry.is_file(follow_symlinks=False):
                        return True
                    if entry.is_dir(follow_symlinks=False):
                        # 我们只写普通文件；子目录也按残留处理。
                        return True
        except FileNotFoundError:
            return False
        except OSError:
            # 目录存在但无法读取：保守视为可能有残留。
            return True
        return False

    # ---- 一次试写 --------------------------------------------------------
    def run(self, on_step: Optional[StepCallback] = None) -> TrialOutcome:
        start = time.monotonic()
        file_path = os.path.join(
            self.trial_dir,
            f"trial-{uuid.uuid4().hex}.bin",
        )
        handle = None
        written = 0
        file_created = False
        current_step = "prepare"
        failed_step: Optional[str] = None
        error_text: Optional[str] = None
        file_removed = False

        def step(name: str) -> None:
            nonlocal current_step
            current_step = name
            if on_step is not None:
                on_step(name)

        try:
            step("prepare")
            self._prepare_dir()

            step("write")
            handle = open(file_path, "wb")
            file_created = True
            remaining = self.size_bytes
            payload = b"\0" * min(self.chunk_size, remaining or 1)
            while remaining > 0:
                n = min(len(payload), remaining)
                written += handle.write(payload[:n])
                remaining -= n
                if remaining > 0 and self.chunk_delay:
                    time.sleep(self.chunk_delay)

            step("flush")
            handle.flush()
            self._fsync_file(handle.fileno())
            handle.close()
            handle = None

            step("verify")
            self._verify(file_path, written)

            step("cleanup")
            file_removed = self._cleanup(file_path)
        except Exception as exc:  # noqa: BLE001 - 任何失败都要记录并尽量清理
            failed_step = current_step
            error_text = f"{type(exc).__name__}: {exc}"
        finally:
            if handle is not None:
                try:
                    handle.close()
                except OSError:
                    pass

        cleanup_error: Optional[str] = None
        if failed_step is not None and file_created and not file_removed:
            cleanup_error = self._cleanup_after_failure(file_path)
        elif failed_step is None:
            # 成功路径上 _cleanup 已删文件；目录残留仅作提醒，不影响通过。
            pass

        if failed_step is None and not file_removed:
            # 防御：cleanup 正常返回但文件仍在，视为清理失败。
            failed_step = "cleanup"
            error_text = "RuntimeError: 临时文件在清理后仍然存在"
            file_removed = False
            cleanup_error = cleanup_error or error_text

        duration = time.monotonic() - start
        return TrialOutcome(
            passed=failed_step is None,
            bytes_written=written,
            duration_seconds=duration,
            failed_step=failed_step,
            error=error_text,
            cleanup_error=cleanup_error,
            file_removed=file_removed,
        )

    # ---- 重启清理残留 ----------------------------------------------------
    def cleanup_residue(self) -> ResidueCleanup:
        result = ResidueCleanup()
        # 极端情况：专用目录路径本身被替换成了普通文件/符号链接。
        if os.path.lexists(self.trial_dir) and not os.path.isdir(self.trial_dir):
            try:
                os.unlink(self.trial_dir)
                result.removed.append(self.trial_dir)
                self._fsync_dir_quiet(self.volume_path)
            except OSError as exc:
                result.errors.append(
                    f"无法删除残留 {self.trial_dir}："
                    f"{type(exc).__name__}: {exc}"
                )
                result.remaining_files = [self.trial_dir]
                result.dir_removed = False
                return result
            return result
        try:
            entries = list(os.scandir(self.trial_dir))
        except FileNotFoundError:
            return result
        except OSError as exc:
            result.errors.append(f"无法读取试写目录 {self.trial_dir}："
                                 f"{type(exc).__name__}: {exc}")
            result.remaining_files = [self.trial_dir]
            result.dir_removed = False
            return result

        for entry in entries:
            try:
                if entry.is_dir(follow_symlinks=False):
                    shutil.rmtree(entry.path)
                else:
                    os.unlink(entry.path)
                result.removed.append(entry.path)
            except OSError as exc:
                result.errors.append(
                    f"无法删除残留 {entry.path}：{type(exc).__name__}: {exc}"
                )

        try:
            os.rmdir(self.trial_dir)
        except FileNotFoundError:
            pass
        except OSError as exc:
            # 目录删不掉时，只有里面还有文件才影响采样。
            result.dir_removed = False
            if exc.errno not in (errno.ENOTEMPTY, errno.EEXIST):
                result.errors.append(
                    f"无法删除试写目录 {self.trial_dir}："
                    f"{type(exc).__name__}: {exc}"
                )
        else:
            self._fsync_dir_quiet(self.volume_path)

        result.remaining_files = self._list_residue_entries()
        return result

    # ---- 可覆盖的磁盘操作（测试注入故障用）-----------------------------
    def _prepare_dir(self) -> None:
        # 卷本身必须已挂载：绝不代用户创建挂载点（那会写到容器根盘）。
        if not os.path.isdir(self.volume_path):
            raise FileNotFoundError(
                f"被巡检的卷不存在或未挂载：{self.volume_path}"
            )
        os.makedirs(self.trial_dir, exist_ok=True)
        if not os.path.isdir(self.trial_dir):
            raise NotADirectoryError(f"试写目录不可用：{self.trial_dir}")

    def _fsync_file(self, fd: int) -> None:
        os.fsync(fd)

    def _verify(self, file_path: str, written: int) -> None:
        if written != self.size_bytes:
            raise OSError(
                f"写入字节数不符：期望 {self.size_bytes}，实际 {written}"
            )
        actual = os.path.getsize(file_path)
        if actual != self.size_bytes:
            raise OSError(
                f"文件大小不符：期望 {self.size_bytes}，实际 {actual}"
            )

    def _cleanup(self, file_path: str) -> bool:
        """删除临时文件，刷盘目录项，并清掉空的专用目录。"""
        os.unlink(file_path)
        self._fsync_dir_quiet(self.trial_dir)
        self._remove_trial_dir_quiet()
        self._fsync_dir_quiet(self.volume_path)
        return not os.path.exists(file_path)

    def _cleanup_after_failure(self, file_path: str) -> Optional[str]:
        try:
            if os.path.exists(file_path):
                os.unlink(file_path)
            self._fsync_dir_quiet(self.trial_dir)
            self._remove_trial_dir_quiet()
            self._fsync_dir_quiet(self.volume_path)
        except OSError as exc:
            return f"{type(exc).__name__}: {exc}"
        return None

    def _remove_trial_dir_quiet(self) -> None:
        try:
            os.rmdir(self.trial_dir)
        except OSError:
            pass

    def _fsync_dir_quiet(self, path: str) -> None:
        try:
            fd = os.open(path, os.O_RDONLY)
        except OSError:
            return
        try:
            os.fsync(fd)
        except OSError as exc:
            if exc.errno not in (errno.EINVAL, errno.ENOTSUP, errno.EBADF):
                raise
        finally:
            os.close(fd)

    def _list_residue_entries(self) -> list[str]:
        remaining: list[str] = []
        try:
            with os.scandir(self.trial_dir) as it:
                for entry in it:
                    remaining.append(entry.path)
        except FileNotFoundError:
            pass
        except OSError:
            remaining.append(self.trial_dir)
        return remaining
