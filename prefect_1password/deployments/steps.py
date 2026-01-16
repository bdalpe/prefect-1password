from typing import Optional

from prefect_1password.credentials import OnePasswordCredentials
from prefect_1password.secrets import get_secrets as op_get_secrets

async def retrieve_secret(
    secret_reference: str,
    credentials: Optional[dict[str, str]] = None,
) -> dict[str, str]:
    """
    Retrieve a single secret from 1Password as a deployment step.
    
    Args:
        secret_reference: The 1Password secret reference in the 
            format `op://Vault/Item/Field`.
        credentials: Dictionary of credentials to authenticate with 1Password.

    Returns:
        A dictionary containing the retrieved secret in the key `secret`.
        ```json
        {
            "secret": "your_secret_value"
        }
        ```
        
    Example:
        ```python
        pull:
          - prefect_1password.deployments.steps.retrieve_secret:
              id: onepassword
              secret_reference: "op://MyVault/MyItem/password"
              credentials: "{{ prefect.blocks.onepassword-credentials.my_block }}"
          - prefect.deployments.steps.git_clone:
              repository: https://github.com/example/repo.git
              credentials:
                access_token: "{{ onepassword.secret }}"
        ```

    """
    client = await OnePasswordCredentials(**credentials or {}).get_client()

    secret = await op_get_secrets([secret_reference], client)

    return {
        "secret": secret.popitem()[1].get_secret_value()
    }
    
    
async def retrieve_secrets(
    secret_references: list[str],
    credentials: Optional[dict[str, str]] = None,
) -> dict[str, dict[str, str]]:
    """
    Retrieve multiple secrets from 1Password as a deployment step.
    
    Args:
        secret_references: List of 1Password secret references in the
            format `op://Vault/Item/Field`.
        credentials: Dictionary of credentials to authenticate with 1Password.

    Returns:
        A dictionary containing the retrieved secrets in the key `secrets`.
        
        Will replace all special characters in the secret reference with underscores
        to form valid dictionary keys. See the example below for details.
        
        ```json
        {
            "secrets": {
                "op_Vault_Item_Field": "your_secret_value",
                "op_OtherVault_OtherItem_SomeField": "the_other_value",
                ...
            }
        }
        ```

    """
    client = await OnePasswordCredentials(**credentials or {}).get_client()
    
    secrets = await op_get_secrets(secret_references, client)
    
    return {
        "secrets": {ref: secret.get_secret_value() for ref, secret in secrets.items()}
    }