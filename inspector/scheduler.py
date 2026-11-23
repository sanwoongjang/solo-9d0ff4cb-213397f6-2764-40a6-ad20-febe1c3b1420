"""巡检调度器：按纽约当地时间每天一次检查服务卷可用字节数。

关键语义：
- 日常读盘在锁外执行，因此读盘期间仍可通过网页修改巡检时刻；
- 已开始的巡检保留原计划时间，未开始的巡检立即按新时刻重排；
- 重启后补做当天已到计划时间但没有结果的巡检；
  重启前已开始（running）的巡检仍沿用原来的计划时间；
- 同一当地日期只保留一份结果（见 Storage.save_result）；
- 支持演练时钟：now() = 真实 UTC + 偏移量，偏移量持久化。

上线前试写（TrialWriter）与巡检的互斥：
- 试写同一时刻只允许一场，在独立线程执行，不占用调度锁；
- 试写仍占盘（线程进行中或临时文件残留）时，日常巡检**不采样**，
  到点的计划标记为 waiting，保留原计划时间；
- 清理完成（或被人工清掉）后，下一次 tick 立即按原计划读盘；
- 进程重启时先标记中断的试写记录并清理专用目录残留；
  清不掉则把原因展示在首页，并继续暂缓采样。
"""
from __future__ import annotations

import os
import shutil
import threading
from datetime import datetime, timedelta
from typing import Callable, Optional

from . import timeutil
from .storage import Storage
from .trialwrite import STEP_LABELS, TrialOutcome, TrialWriter

# 读盘函数签名：(volume_path) -> 可用字节数；失败抛异常。
DiskReader = Callable[[str], int]


def default_disk_reader(volume_path: str) -> int:
    """shutil.disk_usage 读取目标挂载点可用字节数。"""
    return shutil.disk_usage(volume_path).free


class Scheduler:
    def __init__(self, storage: Storage,
                 volume_path: str,
                 disk_reader: DiskReader = default_disk_reader,
                 read_delay: float = 0.0,
                 poll_interval: float = 1.0,
                 clock: Callable[[], datetime] = datetime.utcnow,
                 trial_writer: Optional[TrialWriter] = None):
        self.storage = storage
        self.volume_path = volume_path
        self.disk_reader = disk_reader
        self.read_delay = read_delay
        self.poll_interval = poll_interval
        self._clock = clock  # 返回 naive UTC，便于测试注入
        self.writer = trial_writer or TrialWriter(volume_path)
        self.lock = threading.RLock()
        self._stop = threading.Event()
        self._wake = threading.Event()
        self.thread: Optional[threading.Thread] = None
        self.trial_thread: Optional[threading.Thread] = None
        # 正在执行读盘的当地日期（内存态，重启即清空）。
        self._running_date: Optional[str] = None
        self._running_planned_utc: Optional[str] = None
        self._running_check_time: Optional[str] = None
        # 试写运行态（内存态，重启即清空；历史记录在 SQLite）。
        self._trial_active = False
        self._trial_step: Optional[str] = None
        self._trial_run_id: Optional[int] = None
        self._residue_reason: Optional[str] = None
        self._startup_cleanup: Optional[dict] = None
        self._recovered = False

    # ---- 演练时钟 -------------------------------------------------------
    def now(self) -> datetime:
        """当前演练时间（naive UTC）。"""
        offset = float(self.storage.get_setting("clock_offset_seconds") or 0)
        return self._clock() + timedelta(seconds=offset)

    def now_aware_utc(self) -> datetime:
        return self.now().replace(tzinfo=timeutil.UTC)

    def now_ny(self) -> datetime:
        return self.now_aware_utc().astimezone(timeutil.NY_TZ)

    def set_clock(self, dt_utc: datetime) -> None:
        """把演练时钟直接设定到某个 UTC 绝对时刻。"""
        if dt_utc.tzinfo is not None:
            dt_utc = dt_utc.astimezone(timeutil.UTC).replace(tzinfo=None)
        offset = (dt_utc - self._clock()).total_seconds()
        with self.lock:
            self.storage.set_setting("clock_offset_seconds", str(offset))

    def advance_clock(self, seconds: float) -> None:
        """在当前演练时间基础上推进若干秒。"""
        with self.lock:
            offset = float(self.storage.get_setting("clock_offset_seconds") or 0)
            self.storage.set_setting("clock_offset_seconds",
                                     str(offset + seconds))

    def reset_clock(self) -> None:
        with self.lock:
            self.storage.set_setting("clock_offset_seconds", "0")

    # ---- 巡检时刻设置 ---------------------------------------------------
    def set_check_time(self, hhmm: str) -> None:
        """校验并保存每日巡检时刻；当天未开始的计划立即重排。

        等候试写清理（waiting）的巡检视同已开始：保留原计划时间。
        """
        timeutil.parse_hhmm(hhmm)  # 仅校验
        with self.lock:
            self.storage.set_setting("check_time", hhmm)
            self._replan_today_locked()

    def get_check_time(self) -> str:
        return self.storage.get_setting("check_time")

    def _replan_today_locked(self) -> None:
        """当天没有结果、且没有正在读盘/等候时，按当前时刻重建当天计划。"""
        today = self.now_ny().date().isoformat()
        if self._running_date == today:
            return  # 已开始的巡检保留原计划时间
        existing = self.storage.get_plan(today)
        if existing is not None and existing["status"] in ("running", "waiting"):
            # 到点后正在读盘或等试写清理：按原计划完成，不因改时刻重排。
            return
        if self.storage.get_result(today) is not None:
            return  # 当天已有结果，不再重排
        hhmm = self.get_check_time()
        planned, note = timeutil.planned_instant(
            self.now_ny().date(), hhmm
        )
        self.storage.upsert_plan(
            today, hhmm, timeutil.to_utc_iso(planned), note, "pending"
        )

    # ---- 主循环与单次 tick ----------------------------------------------
    def start(self) -> None:
        if self.thread and self.thread.is_alive():
            return
        self.recover()  # 先清理试写残留，再开始调度
        self._stop.clear()
        self.thread = threading.Thread(
            target=self._loop, name="inspection-scheduler", daemon=True
        )
        self.thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._wake.set()
        if self.thread:
            self.thread.join(timeout=5)
        if self.trial_thread:
            self.trial_thread.join(timeout=5)

    def wake(self) -> None:
        """设置变更后唤醒循环，避免等待下一个轮询周期。"""
        self._wake.set()

    def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                self.tick()
            except Exception:  # 调度线程不能因单次异常退出
                import logging
                logging.getLogger("inspector").exception("scheduler tick 失败")
            self._wake.wait(timeout=self.poll_interval)
            self._wake.clear()

    def tick(self) -> None:
        """一次调度检查，独立成方法便于单元测试直接驱动。"""
        with self.lock:
            now = self.now_aware_utc()
            today = now.astimezone(timeutil.NY_TZ).date().isoformat()

            # 没有计划则建计划（含重启后、日期切换后）。
            plan = self.storage.get_plan(today)
            if plan is None:
                self._replan_today_locked()
                plan = self.storage.get_plan(today)
            if plan is None:
                return

            # 重启恢复：DB 里仍是 running 但本进程没有在读，
            # 视为上次中断 —— 沿用原计划时间重新执行。
            interrupted = (
                plan["status"] == "running"
                and self._running_date != today
            )
            due = now >= timeutil.from_iso(plan["planned_utc"])
            if not (due or interrupted):
                return
            if self.storage.get_result(today) is not None:
                return  # 已有结果（同一当地日期只记一份）

            # 试写占盘 / 残留未清：暂缓采样，保留原计划时间。
            block_reason = self._sample_block_reason_locked()
            if block_reason:
                # 本进程并未在读盘时，把 running（上次进程中断遗留）也
                # 归一成 waiting，首页才能明确显示“等候试写清理”。
                if self._running_date != today and plan["status"] != "waiting":
                    self.storage.mark_waiting(today)
                return

            # 标记开始，固化计划时间。
            # 中断续跑或被试写暂缓过的巡检保留原始开始时间。
            previous_started = plan.get("started_utc")
            resume = (
                (interrupted or plan["status"] == "waiting")
                and previous_started
            )
            if resume:
                started_utc = previous_started
            else:
                started_utc = timeutil.to_utc_iso(now)
            self.storage.mark_running(today, started_utc)
            self._running_date = today
            self._running_planned_utc = plan["planned_utc"]
            self._running_check_time = plan["check_time"]
            snapshot = dict(plan)

        # 读盘放在锁外：期间网页仍可修改时刻。
        if self.read_delay:
            # 可配置延迟，方便演练“读盘期间改时刻”。
            if self._stop.wait(timeout=self.read_delay):
                return
        finished_utc = timeutil.to_utc_iso(self.now_aware_utc())
        available: Optional[int] = None
        error: Optional[str] = None
        try:
            available = int(self.disk_reader(self.volume_path))
        except Exception as exc:  # 读盘失败记录错误，不抛出
            error = f"{type(exc).__name__}: {exc}"

        with self.lock:
            if self._running_date != today:
                return  # 极端情况下已被其他流程取代，放弃写回
            self.storage.save_result(
                local_date=today,
                check_time=self._running_check_time,
                planned_utc=self._running_planned_utc,
                started_utc=snapshot.get("started_utc") or started_utc,
                finished_utc=finished_utc,
                available_bytes=available,
                error=error,
            )
            self.storage.mark_finished(
                today, "error" if error else "done", finished_utc
            )
            self._running_date = None
            self._running_planned_utc = None
            self._running_check_time = None

    # ---- 试写 -----------------------------------------------------------
    def recover(self) -> None:
        """启动时先清理试写残留，再允许调度。

        清不掉时把原因留在 ``_residue_reason``，tick 会持续暂缓采样；
        网页提供原因展示与重试清理入口。
        """
        with self.lock:
            if self._recovered:
                return
            self._recovered = True
            now_iso = timeutil.to_utc_iso(self.now_aware_utc())
            interrupted = self.storage.mark_trial_writes_interrupted(now_iso)
            cleanup = self.writer.cleanup_residue()
            remaining = cleanup.remaining_files
            self._startup_cleanup = {
                "interrupted_records": interrupted,
                "removed": len(cleanup.removed),
                "remaining": remaining,
                "errors": cleanup.errors,
                "dir_removed": cleanup.dir_removed,
            }
            if remaining or cleanup.errors:
                self._residue_reason = self._format_residue_reason(
                    remaining, cleanup.errors
                )
            else:
                self._residue_reason = None
            self._wake.set()

    def retry_residue_cleanup(self) -> dict:
        """网页“重试清理”入口：再清一次残留并更新暂缓原因。"""
        with self.lock:
            if self._trial_active:
                return {"ok": False, "message": "试写正在进行，结束时会自动清理"}
            cleanup = self.writer.cleanup_residue()
            if cleanup.remaining_files or cleanup.errors:
                self._residue_reason = self._format_residue_reason(
                    cleanup.remaining_files, cleanup.errors
                )
                return {
                    "ok": False,
                    "message": self._residue_reason,
                    "remaining": cleanup.remaining_files,
                }
            self._residue_reason = None
            self._wake.set()
            return {"ok": True, "message": "试写残留已清理，采样已恢复"}

    def start_trial_write(self) -> tuple[bool, str]:
        """启动一次试写；同一时刻只允许一场。"""
        with self.lock:
            if self._trial_active:
                step = STEP_LABELS.get(self._trial_step or "", "准备")
                return False, f"已有试写正在进行（{step}），请等待完成"
            if self._running_date is not None:
                return False, "日常巡检正在读盘，请稍后再试"

            # 上次失败残留先清一次；清不掉就不开始，并保留原因。
            if self.writer.has_residue():
                cleanup = self.writer.cleanup_residue()
                if cleanup.remaining_files or cleanup.errors:
                    self._residue_reason = self._format_residue_reason(
                        cleanup.remaining_files, cleanup.errors
                    )
                    return False, self._residue_reason

            started_utc = timeutil.to_utc_iso(self.now_aware_utc())
            run_id = self.storage.start_trial_write(started_utc)
            self._trial_active = True
            self._trial_step = "prepare"
            self._trial_run_id = run_id
            self.trial_thread = threading.Thread(
                target=self._run_trial, args=(run_id,),
                name="trial-write", daemon=True,
            )
            self.trial_thread.start()
            return True, "试写已开始（专用目录实写 8 MiB，完成后自动清理）"

    def _run_trial(self, run_id: int) -> None:
        def on_step(step: str) -> None:
            with self.lock:
                self._trial_step = step

        outcome: TrialOutcome = self.writer.run(on_step=on_step)
        with self.lock:
            finished_utc = timeutil.to_utc_iso(self.now_aware_utc())
            self.storage.finish_trial_write(
                run_id,
                status="passed" if outcome.passed else "failed",
                finished_utc=finished_utc,
                bytes=outcome.bytes_written,
                duration_seconds=round(outcome.duration_seconds, 3),
                failed_step=outcome.failed_step,
                error=outcome.error,
                cleanup_error=outcome.cleanup_error,
            )
            self._trial_active = False
            self._trial_step = None
            self._trial_run_id = None
            if outcome.cleanup_error:
                self._residue_reason = (
                    f"试写失败后清理残留失败：{outcome.cleanup_error}"
                )
            elif self.writer.has_residue():
                self._residue_reason = "试写临时文件仍占用磁盘，采样暂缓"
            else:
                self._residue_reason = None
            self._wake.set()

    def _format_residue_reason(self, remaining: list[str],
                               errors: list[str]) -> str:
        parts = ["试写残留未清理，日常巡检暂缓采样"]
        if errors:
            parts.append("原因：" + "；".join(errors))
        if remaining:
            shown = "、".join(remaining[:3])
            more = "" if len(remaining) <= 3 else f" 等 {len(remaining)} 项"
            parts.append(f"残留：{shown}{more}")
        parts.append("处理后可在首页重试清理")
        return "；".join(parts)

    def _sample_block_reason_locked(self) -> Optional[str]:
        """试写占盘时返回暂缓原因，否则返回 None。"""
        if self._trial_active:
            step = STEP_LABELS.get(self._trial_step or "", "准备")
            return f"试写进行中（{step}），暂缓日常采样"
        if self.writer.has_residue():
            if self._residue_reason:
                return self._residue_reason
            return "试写临时文件仍占用磁盘，日常巡检暂缓采样"
        # 残留已被外部清理：解除暂缓。
        self._residue_reason = None
        return None

    # ---- 给网页的只读状态 ------------------------------------------------
    def status(self) -> dict:
        with self.lock:
            now_ny = self.now_ny()
            today = now_ny.date().isoformat()
            plan = self.storage.get_plan(today)
            result = self.storage.get_result(today)
            block_reason = self._sample_block_reason_locked()
            trial = self.storage.get_last_trial_write()
            return {
                "now_ny": now_ny,
                "today": today,
                "check_time": self.get_check_time(),
                "plan": plan,
                "result": result,
                "reading": self._running_date == today,
                "volume_path": self.volume_path,
                "clock_offset_seconds": float(
                    self.storage.get_setting("clock_offset_seconds") or 0
                ),
                "recent": self.storage.list_recent_results(),
                "trial": trial,
                "trial_history": self.storage.list_recent_trial_writes(),
                "trial_active": self._trial_active,
                "trial_step": STEP_LABELS.get(
                    self._trial_step or "", self._trial_step
                ),
                "trial_dir": self.writer.trial_dir,
                "trial_bytes": self.writer.size_bytes,
                "sampling_blocked": block_reason is not None,
                "sampling_block_reason": block_reason,
                "trial_residue": self.writer.has_residue(),
                "startup_cleanup": self._startup_cleanup,
            }
