# Prefect 1Password Block

This package provides Prefect blocks for resolving secrets from 1Password using the
`onepassword-sdk` Python client.

## Service account setup

Create a 1Password service account, grant it access to the vaults you want to read,
then copy the service account token and set it as `OP_SERVICE_ACCOUNT_TOKEN`. See
https://developer.1password.com/docs/sdks/setup-tutorial for the official steps.

## Usage

### Authenticate with `OnePasswordCredentials`

Attempts to resolve a token in the following order:
1. If the `token` field is set, check if it is a valid file path.
If it is, read the token from that file.
2. If the `token` field is set and is not a file path, use it directly as the token.
3. If the `token` field is not set, check for the `OP_SERVICE_ACCOUNT_TOKEN` environment variable.
4. If no valid token is found, raises a ValueError.

```python
from pydantic import SecretStr
from prefect_1password.block import OnePasswordCredentials

credentials = OnePasswordCredentials(
    token=SecretStr("op_service_account_token"),
)
client = await credentials.get_client()
```

### Retrieve secrets with `OnePasswordVaultItem`

```python
from prefect import flow
from prefect_1password import OnePasswordCredentials, OnePasswordVaultItem

@flow
async def my_flow():
    credentials = OnePasswordCredentials.load("example")
    vault_item = OnePasswordVaultItem(
        secrets=[
            "op://Vault/Item/password",
            "op://Vault/Item/api_key",
        ],
        credentials=credentials
    )
    secrets = await vault_item.get_secrets()
    # secrets["op__Vault_Item_password"].get_secret_value()
```

Note: `get_secrets` is async; use `prefect.utilities.asyncutils.run_coro_as_sync` if you
need to call it from sync code.



## Register the block

```bash
prefect block register -m prefect_1password.block
```

## Prefect.yaml example

This example shows a `prefect.yaml` example that retrieves a secret from 1Password:

```yaml
pull:
  - prefect_1password.deployments.steps.retrieve_secret:
      id: "op-vault"
      secret_reference: "op://Vault/Item/password"
      
  - prefect.deployments.steps.git_clone:
      repository: https://github.com/example/repo.git
      credentials:
        access_token: "{{ op-vault.secret }}"

deployments:
  - name: prod
    entrypoint: flows/my_flow.py:my_flow
```

To retrieve multiple secrets, you can use the `retrieve_secrets` step:

```yaml
pull:
  - prefect_1password.deployments.steps.retrieve_secrets:
      id: "op-vault"
      secret_references:
        - "op://Vault/Item/password"
        - "op://Vault/Item/api_key"
  - prefect.deployments.steps.run_shell_script:
        script: |
            echo "Password: {{ op-vault.secrets.op_Vault_Item_password }}"
            echo "API Key: {{ op-vault.secrets.op_Vault_Item_api_key }}"
```