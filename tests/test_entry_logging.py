import logging

from nonebot.log import LoguruHandler, logger

from dxkuma_agent.entry_logging import install_stdlib_logging


def test_install_stdlib_logging_bridges_stdlib_to_loguru() -> None:
    root = logging.getLogger()
    old_handlers = root.handlers[:]
    old_level = root.level
    messages: list[str] = []
    sink_id = logger.add(lambda message: messages.append(str(message)), level="INFO")
    try:
        install_stdlib_logging()
        install_stdlib_logging()
        assert len(root.handlers) == 1
        assert isinstance(root.handlers[0], LoguruHandler)
        logging.getLogger("dxkuma_agent.test_bridge").info("bridge-probe")
    finally:
        logger.remove(sink_id)
        root.handlers[:] = old_handlers
        root.setLevel(old_level)
    assert any("bridge-probe" in message for message in messages)
