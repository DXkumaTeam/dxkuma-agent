"""标准库 logging 到 NoneBot loguru 的桥接。"""

from __future__ import annotations

import logging

from nonebot.log import LoguruHandler


def install_stdlib_logging(level: int = logging.INFO) -> None:
    """把根 logger 的输出接到 NoneBot 的 loguru 管道。

    NoneBot 自身用 loguru，不会给标准库 logging 配 handler；未接桥时模块里的
    logger.info 不显示，logger.debug 更会被丢掉。启动时调用一次即可。
    """
    root = logging.getLogger()
    root.handlers[:] = [LoguruHandler()]
    root.setLevel(level)
