import pytest
from pydantic import SecretStr
from prefect.deployments.steps.core import run_step

import prefect_1password.deployments.steps as steps_module
from prefect_1password.block import OnePasswordCredentials

@pytest.fixture
def mocked_credentials(mocker):
    credentials = OnePasswordCredentials(token=SecretStr("token"))
    mocker.patch.object(credentials, "get_client", return_value=object())
    mocker.patch.object(steps_module, "OnePasswordCredentials", return_value=credentials)
    return credentials

@pytest.mark.asyncio
async def test_retrieve_secret_step(mocker, mocked_credentials):
    async def fake_get_secrets(secret_references, client):
        return {"op_Prefect_Example_password": SecretStr("dontpanic!")}

    mocker.patch.object(steps_module, "op_get_secrets", side_effect=fake_get_secrets)

    result = await run_step(
        {
            "prefect_1password.deployments.steps.retrieve_secret": {
                "id": "secret",
                "secret_reference": "op://Prefect/Example/password",
            }
        }
    )

    assert result == {"secret": "dontpanic!"}

@pytest.mark.asyncio
async def test_retrieve_secrets_step(mocker, mocked_credentials):
    async def fake_get_secrets(secret_references, client):
        return {
            "op_Prefect_Example_password": SecretStr("dontpanic!"),
            "op_Prefect_Example_api_key": SecretStr("420secret"),
        }

    mocker.patch.object(steps_module, "op_get_secrets", side_effect=fake_get_secrets)
    
    result = await run_step(
        {
            "prefect_1password.deployments.steps.retrieve_secrets": {
                "id": "secrets",
                "secret_references": [
                    "op://Prefect/Example/password",
                    "op://Prefect/Example/api_key",
                ],
            }
        }
    )
    assert result == {
        "secrets": {
            "op_Prefect_Example_password": "dontpanic!",
            "op_Prefect_Example_api_key": "420secret",
        }
    }