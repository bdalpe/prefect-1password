import pytest
from pydantic import SecretStr

from onepassword.secrets import Secrets

import prefect_1password.block as block_module
from prefect_1password.block import OnePasswordCredentials, OnePasswordVaultItem


@pytest.mark.asyncio
async def test_vault_item_get_secrets_uses_credentials_and_op_get_secrets(mocker):
    secret_references = [
        "op://Vault/Item/password",
        "op://Vault/Item/api_key",
    ]
    client = object()
    calls = {}
    credentials = OnePasswordCredentials(token=SecretStr("token"))
    mocker.patch.object(credentials, "get_client", return_value=client)

    async def fake_get_secrets(secret_references, client):
        calls["secret_references"] = secret_references
        calls["client"] = client
        return {
            "op__Vault_Item_password": SecretStr("password"),
            "op__Vault_Item_api_key": SecretStr("api_key"),
        }

    mocker.patch.object(block_module, "op_get_secrets", side_effect=fake_get_secrets)

    block = OnePasswordVaultItem(
        secrets=secret_references,
        credentials=credentials,
    )
    resolved = await block.get_secrets()

    assert calls["secret_references"] == secret_references
    assert calls["client"] is client
    assert resolved["op__Vault_Item_password"].get_secret_value() == "password"
    assert resolved["op__Vault_Item_api_key"].get_secret_value() == "api_key"


def test_vault_item_validate_items_calls_validator(mocker):
    calls = []

    def fake_validate(reference):
        calls.append(reference)

    mocker.patch.object(Secrets, "validate_secret_reference", side_effect=fake_validate)

    secret_references = [
        "op://Vault/Item/password",
        "op://Vault/Item/api_key",
    ]

    assert OnePasswordVaultItem._validate_items(secret_references) == secret_references
    assert calls == secret_references


def test_vault_item_validate_items_raises_on_invalid_reference(mocker):
    def fake_validate(_reference):
        raise ValueError("invalid reference")

    mocker.patch.object(Secrets, "validate_secret_reference", side_effect=fake_validate)

    with pytest.raises(ValueError, match="invalid reference"):
        OnePasswordVaultItem._validate_items(["op://Vault/Item/password"])
