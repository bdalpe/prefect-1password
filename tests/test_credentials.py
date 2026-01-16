from types import SimpleNamespace

import pytest
from pydantic import SecretStr

from onepassword.client import Client

from prefect_1password.block import OnePasswordCredentials


def test_token_precedence_secret_over_file_env(tmp_path, monkeypatch):
    token_path = tmp_path / "token.txt"
    token_path.write_text("file-token")
    monkeypatch.setenv("TOKEN_ENV", "env-token")

    block = OnePasswordCredentials(
        token=SecretStr("secret-token"),
    )

    assert block._get_service_account_token() == "secret-token"


def test_token_precedence_file_over_env(tmp_path, monkeypatch):
    token_path = tmp_path / "token.txt"
    token_path.write_text("file-token")
    monkeypatch.setenv("OP_SERVICE_ACCOUNT_TOKEN", "env-token")

    block = OnePasswordCredentials(
        token=token_path.read_text()
    )

    assert block._get_service_account_token() == "file-token"


def test_env_token_retrieved(monkeypatch):
    monkeypatch.setenv("OP_SERVICE_ACCOUNT_TOKEN", "env-token")
    block = OnePasswordCredentials(token=None)
    assert block._get_service_account_token() == "env-token"


def test_missing_any_token_raises(monkeypatch):
    block = OnePasswordCredentials(token=None)

    with pytest.raises(ValueError, match="1Password token not configured."):
        block._get_service_account_token()


@pytest.mark.asyncio
async def test_get_secret_uses_sdk(mocker):
    fake_client = object()
    authenticate = mocker.AsyncMock(return_value=fake_client)
    mocker.patch.object(Client, "authenticate", authenticate)

    block = OnePasswordCredentials(token=SecretStr("token"))
    client = await block.get_client()

    assert client is fake_client
    authenticate.assert_awaited_once()
    assert authenticate.call_args.kwargs["auth"] == "token"
