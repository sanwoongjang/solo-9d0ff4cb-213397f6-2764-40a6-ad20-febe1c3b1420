"""端到端演练：真实启动 Flask 服务，走 HTTP 验证三件事。

1) 首页发起试写，写出 8 MiB、刷盘、清理后显示通过；
2) 试写占盘期间到点的巡检暂缓采样，等候期间首页可看、时刻可改，
   清理完成后按原计划时间读盘；
3) 进程重启时清理试写残留；清不掉则首页提示原因并继续暂缓采样。
"""
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import urllib.parse
import urllib.request
from http.cookiejar import CookieJar


PY = sys.executable
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PORT = 8765
BASE = f"http://127.0.0.1:{PORT}"

# 保持会话 cookie，才能看到 flash 提示。
OPENER = urllib.request.build_opener(
    urllib.request.HTTPCookieProcessor(CookieJar())
)


def http_get(path="/"):
    with OPENER.open(BASE + path, timeout=10) as resp:
        return resp.read().decode()


def http_post(path, data=None):
    body = urllib.parse.urlencode(data or {}).encode()
    req = urllib.request.Request(BASE + path, data=body, method="POST")
    with OPENER.open(req, timeout=10) as resp:
        return resp.read().decode()


def wait_server(proc, timeout=20):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if proc.poll() is not None:
            out = proc.stdout.read() if proc.stdout else ""
            raise RuntimeError(f"server exited early: {proc.returncode}\n{out}")
        try:
            http_get()
            return
        except Exception:
            time.sleep(0.2)
    raise RuntimeError("server did not become ready")


def wait_for(predicate, timeout, label="", interval=0.1):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        last = predicate()
        if last:
            return last
        time.sleep(interval)
    raise AssertionError(f"timeout waiting for {label}; last={last!r}")


def start_server(env_extra):
    env = dict(os.environ)
    env.update(env_extra)
    log = open(os.path.join(tempfile.gettempdir(), "e2e-server.log"), "a")
    proc = subprocess.Popen(
        [PY, "wsgi.py"], cwd=ROOT, env=env,
        stdout=log, stderr=subprocess.STDOUT, text=True,
    )
    proc._log = log  # type: ignore[attr-defined]
    wait_server(proc)
    return proc


def stop_server(proc, sig=signal.SIGTERM):
    if proc.poll() is not None:
        return
    proc.send_signal(sig)
    try:
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=5)


def body_containing(needle):
    def check():
        body = http_get()
        return body if needle in body else None
    return check


def main():
    work = tempfile.mkdtemp(prefix="e2e-")
    volume = os.path.join(work, "volume")
    os.makedirs(volume)
    db = os.path.join(work, "inspector.db")
    trial_dir = os.path.join(volume, ".volume-inspector-trial")
    env = {
        "DB_PATH": db,
        "VOLUME_PATH": volume,
        "READ_DELAY_SECONDS": "0",
        "POLL_INTERVAL_SECONDS": "0.2",
        # 8 块各停 0.5 秒 -> 约 4 秒可观测窗口
        "TRIAL_CHUNK_DELAY_SECONDS": "0.5",
        "PORT": str(PORT),
    }

    try:
        print("== 场景 1/2：试写 + 到点等待 ==")
        proc = start_server(env)
        try:
            http_post("/clock/set", {"utc_time": "2026-06-15T12:00"})
            body = http_get()
            assert "2026-06-15" in body and "待执行" in body, body

            body = http_post("/trial-write")
            assert "试写已开始" in body, body

            wait_for(body_containing("试写中"), 10, "试写中状态")
            wait_for(lambda: os.path.isdir(trial_dir), 5, "试写目录")
            print("  试写进行中：首页显示试写中，专用目录已建立")

            # 占盘期间把时钟拨到 13:00Z（纽约 09:00，计划到点）
            http_post("/clock/advance", {"seconds": "3600"})
            body = wait_for(body_containing("等候试写清理"), 10,
                            "等候试写清理")
            assert "日常巡检暂缓采样" in body, body
            print("  到点：巡检未采样，计划标记为等候试写清理")

            # 等候期间：首页可看、可改时刻、计划保持原样
            body = http_post("/check-time", {"check_time": "10:30"})
            assert "每日巡检时刻已更新为 10:30" in body
            body = http_get()
            assert "2026-06-15 09:00:00 EDT" in body, "原计划时间应保留"
            assert "等候试写清理" in body
            print("  等候期间：首页可访问，改时刻成功且未重排原计划")

            body = wait_for(body_containing("8,388,608"), 25, "试写通过")
            assert "已刷盘并清理" in body, body
            assert not os.path.exists(trial_dir), "试写目录应被清理"
            print("  试写通过：8 MiB 写入 + fsync + 删除完成，目录已清理")

            body = wait_for(body_containing("实际可用字节数"), 15, "巡检结果")
            assert "2026-06-15 09:00:00 EDT" in body, "结果按原计划时间记录"
            print("  清理后：巡检按原计划 09:00 落结果（未采用 10:30）")

            print("== 场景 3a：重启清理残留 ==")
            os.makedirs(trial_dir, exist_ok=True)
            with open(os.path.join(trial_dir, "trial-crash.bin"), "wb") as fh:
                fh.write(b"\0" * 4096)
            stop_server(proc)
            proc = start_server(env)
            body = http_get()
            assert "无试写、无残留" in body, body
            assert "本次启动清理" in body and "删除残留 1 项" in body, body
            assert not os.path.exists(trial_dir)
            print("  启动时清掉残留，首页提示本次清理明细")
        finally:
            stop_server(proc)

        print("== 场景 3b：重启时残留清不掉 ==")
        os.makedirs(trial_dir, exist_ok=True)
        sub = os.path.join(trial_dir, "stuck")
        os.makedirs(sub, exist_ok=True)
        with open(os.path.join(sub, "trial-stuck.bin"), "wb") as fh:
            fh.write(b"\0" * 4096)
        os.chmod(sub, 0o500)  # 目录不可写：删除其中文件会失败
        try:
            proc = start_server(env)
            try:
                body = http_get()
                assert "日常巡检暂缓采样" in body, body
                assert "PermissionError" in body, body
                assert "本次启动清理" in body, body
                print("  清不掉：首页展示原因（PermissionError）并暂缓采样")

                # 新的一天到点（场景 1 已把时刻改为 10:30 EDT = 14:30Z）
                http_post("/clock/set", {"utc_time": "2026-06-16T16:00"})
                body = wait_for(body_containing("等候试写清理"), 10,
                                "新一天等候")
                assert "日常巡检暂缓采样" in body
                print("  次日到点：仍然不采样，计划标记等候试写清理")

                # 人工删掉挡路目录后点“重试清理”，恢复采样
                os.chmod(sub, 0o700)
                body = http_post("/trial-write/cleanup")
                assert "已清理，采样已恢复" in body, body
                body = wait_for(body_containing("实际可用字节数"), 10,
                                "恢复采样后的结果")
                assert "日常巡检暂缓采样" not in body
                print("  重试清理：残留清空后立即按原计划恢复采样")
            finally:
                stop_server(proc)
        finally:
            if os.path.isdir(sub):
                os.chmod(sub, 0o700)

        print("E2E 全部通过")
    finally:
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    main()
