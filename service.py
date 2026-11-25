"""兼容入口：核心领域逻辑与 HTTP 路由都从这里导出。

可直接运行：``python3 service.py --port 8000``
"""
from canyon_core import (  # noqa: F401
    ApiError,
    CanyonService,
    HttpPartner,
    Store,
    default_state,
)
from server import (  # noqa: F401
    API_CATALOG,
    CanyonHTTPServer,
    build_service,
    dispatch,
    main,
    make_handler,
)

if __name__ == "__main__":
    main()
