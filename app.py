"""入口别名：python3 app.py 等价于 python3 server.py。"""
from server import main  # noqa: F401

app = None  # 延迟创建，避免导入即占端口


def create_app(*args, **kwargs):
    """返回 (http_server, service)，主要给进程内/测试场景使用。"""
    from canyon_core import CanyonService
    from server import CanyonHTTPServer

    service = kwargs.pop("service", None) or CanyonService(*args, **kwargs)
    server = CanyonHTTPServer(("127.0.0.1", 0), service)
    return server, service


if __name__ == "__main__":
    main()
