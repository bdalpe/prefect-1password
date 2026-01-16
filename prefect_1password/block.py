from prefect.utilities.asyncutils import run_coro_as_sync

from prefect_1password.credentials import OnePasswordCredentials

from typing import Optional, List
from onepassword.secrets import Secrets
from prefect.blocks.core import Block
from pydantic import Field, field_validator, computed_field, SecretStr

from prefect_1password.secrets import get_secrets as op_get_secrets


class OnePasswordVaultItem(Block):
    """
    Prefect block to retrieve secrets from 1Password.
    
    Examples:
        ```python
        from prefect_1password.block import OnePasswordVaultItem
        
        vault_item = OnePasswordVaultItem(
            secrets=[
                "op://MyVault/MyItem/password",
                "op://MyVault/MyItem/api_key"
            ]
        )
        
        # To retrieve secrets asynchronously
        secrets = await vault_item.get_secrets()
        
        # To retrieve secrets synchronously
        secrets = run_coro_as_sync(vault_item.get_secrets())
        
        print(secrets)
        # {
        #     "op__MyVault_MyItem_password": SecretStr("your_password"),
        #     "op__MyVault_MyItem_api_key": SecretStr("your_api_key")
        # }
        ```
        
    """

    _block_type_name = "1Password Vault Secrets"
    _block_type_slug = "1password-vault-secrets"

    secrets: List[str] = Field(
        default=...,
        description="1Password secrets references in the format op://vault/item[/section]/field. "
                    "Can resolve multiple secrets at once.",
    )

    credentials: Optional[OnePasswordCredentials] = Field(
        default_factory=OnePasswordCredentials,
        exclude=True
    )
    
    @field_validator('items', mode='before', check_fields=False)
    @classmethod
    def _validate_items(cls, value: List[str]) -> List[str]:
        """
        Ensure all items are valid 1Password secret references.
        """
        
        for item in value:
            Secrets.validate_secret_reference(item)
            
        return value

    async def get_secrets(self) -> dict[str, SecretStr]:
        """
        Retrieve secrets from 1Password vault.
        """
        client = await self.credentials.get_client()
        
        return await op_get_secrets(
            secret_references=self.secrets,
            client=client,
        )