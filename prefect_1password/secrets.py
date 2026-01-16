import re

from onepassword import Client
from pydantic import SecretStr


async def get_secrets(
    secret_references: list[str],
    client: Client
) -> dict[str, SecretStr]:
    """
    Helper method to retrieve secrets from 1Password vault.
    
    Args:
        secret_references: List of 1Password secret references in the
            format `op://Vault/Item/Field`.
        client: Authenticated 1Password Client.

    Returns:
        A dictionary mapping sanitized secret references to their corresponding SecretStr values.
        
    Example:
        ```python
        from prefect_1password.credentials import OnePasswordCredentials
        from prefect_1password.secrets import get_secrets as get_secrets
        
        credentials = OnePasswordCredentials(...)
        client = await credentials.get_client()
        secrets = await get_secrets(
            secret_references=[
                "op://MyVault/MyItem/password",
                "op://MyVault/MyItem/api_key"
            ],
            client=client
        )
        
        # print(secrets)
        # {
        #     "op__MyVault_MyItem_password": SecretStr("your_password"),
        #     "op__MyVault_MyItem_api_key": SecretStr("your_api_key")
        # }
        ```        
    """
    secrets = await client.secrets.resolve_all(secret_references)
    
    resolved_secrets: dict[str, SecretStr] = {}
    for ref, result in zip(secret_references, secrets.individual_responses.values()):
        if result.content.secret is not None:
            resolved_secrets[
                re.sub(r'[^\w\-]+', '_', ref)
            ] = SecretStr(result.content.secret)
        else:
            raise ValueError(f"Failed to resolve secret for reference '{ref}': {result.error}")
        
    return resolved_secrets