"""接口模块别名：python3 api.py 启动 HTTP 服务；也可 from api import dispatch。"""
from server import (  # noqa: F401
    API_CATALOG,
    CanyonHTTPServer,
    build_service,
    dispatch,
    main,
    make_handler,
)
from canyon_core import CanyonService, ApiError  # noqa: F401

if __name__ == "__main__":
    main()
