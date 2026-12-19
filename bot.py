"""本地/真机启动入口：注册 OneBot 11 适配器并装载本插件。"""

import nonebot
from nonebot.adapters.onebot.v11 import Adapter as OneBot11Adapter

nonebot.init()

from dxkuma_agent.entry_auth import validate_onebot_auth  # noqa: E402
from dxkuma_agent.entry_logging import install_stdlib_logging  # noqa: E402

validate_onebot_auth()
install_stdlib_logging()
driver = nonebot.get_driver()
driver.register_adapter(OneBot11Adapter)

nonebot.load_plugin("dxkuma_agent.entry_reactive")

if __name__ == "__main__":
    nonebot.run()
