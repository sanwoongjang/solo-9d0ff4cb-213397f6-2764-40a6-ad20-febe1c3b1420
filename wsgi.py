"""容器入口：创建应用并启动后台调度线程。"""
import os

from inspector.app import create_app

app = create_app()
# start() 会先清理上次试写残留，再开始巡检调度。
app.scheduler.start()

if __name__ == "__main__":
    # 单进程 + 多线程即可满足本巡检台；threaded 默认开启。
    port = int(os.environ.get("PORT", "8000"))
    app.run(host="0.0.0.0", port=port, threaded=True)
