import hashlib
import hmac

import nonebot
import pytest
from nonebot.adapters.onebot.v11 import Adapter
from nonebot.drivers import Request

nonebot.init(driver="~none")

from dxkuma_agent.entry_auth import validate_onebot_auth  # noqa: E402


def test_validate_onebot_auth_requires_token_and_secret_in_prod() -> None:
    with pytest.raises(RuntimeError, match="ONEBOT_V11_ACCESS_TOKEN"):
        validate_onebot_auth({"DXKUMA_ENV": "prod", "ONEBOT_V11_SECRET": "s"})
    with pytest.raises(RuntimeError, match="ONEBOT_V11_SECRET"):
        validate_onebot_auth({"DXKUMA_ENV": "prod", "ONEBOT_V11_ACCESS_TOKEN": "t"})
    with pytest.raises(RuntimeError, match="ONEBOT_V11_SECRET"):
        validate_onebot_auth(
            {
                "DXKUMA_ENV": "prod",
                "ONEBOT_V11_ACCESS_TOKEN": "t",
                "ONEBOT_V11_SECRET": "change-me",
            }
        )
    validate_onebot_auth(
        {"DXKUMA_ENV": "prod", "ONEBOT_V11_ACCESS_TOKEN": "t", "ONEBOT_V11_SECRET": "s"}
    )
    validate_onebot_auth({})


def test_onebot_http_event_requires_secret_signature(monkeypatch) -> None:
    monkeypatch.setenv("ONEBOT_V11_ACCESS_TOKEN", "tok")
    monkeypatch.setenv("ONEBOT_V11_SECRET", "sec")
    adapter = Adapter(nonebot.get_driver())
    body = b'{"post_type":"message"}'
    unsigned = Request("POST", "http://x/onebot/v11/http", content=body)
    response = adapter._check_signature(unsigned)
    assert response is not None and response.status_code == 401
    wrong = Request(
        "POST",
        "http://x/onebot/v11/http",
        headers={"x-signature": "sha1=deadbeef"},
        content=body,
    )
    response = adapter._check_signature(wrong)
    assert response is not None and response.status_code == 403
    sig = hmac.new(b"sec", body, hashlib.sha1).hexdigest()
    signed = Request(
        "POST",
        "http://x/onebot/v11/http",
        headers={"x-signature": "sha1=" + sig},
        content=body,
    )
    assert adapter._check_signature(signed) is None
