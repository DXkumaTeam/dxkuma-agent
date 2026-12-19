"""OneBot 入口认证配置检查。"""

from __future__ import annotations

import os
from collections.abc import Mapping

_PLACEHOLDERS = {"", "change-me"}


def validate_onebot_auth(env: Mapping[str, str] | None = None) -> None:
    """生产环境必须配置非占位的 WS token 与 HTTP 上报签名密钥。"""
    values = os.environ if env is None else env
    if values.get("DXKUMA_ENV", "dev") != "prod":
        return
    required = ("ONEBOT_V11_ACCESS_TOKEN", "ONEBOT_V11_SECRET")
    missing = [
        name for name in required if (values.get(name) or "").strip() in _PLACEHOLDERS
    ]
    if missing:
        raise RuntimeError(
            "生产环境必须设置非占位的 "
            + "、".join(missing)
            + "（OneBot 反向 WS token 与 HTTP 上报签名密钥）"
        )
