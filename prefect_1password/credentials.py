import os
from typing import Optional

from importlib_metadata import version

from onepassword import Client
from prefect.blocks.abstract import CredentialsBlock
from pydantic import Field, SecretStr


class OnePasswordCredentials(CredentialsBlock):
    """
    Block to authenticate with 1Password with a service account token 
    and provide an authenticated SDK client.
    
    Attempts to resolve a token in the following order:
    1. If the `token` field is set, check if it is a valid file path.
       If it is, read the token from that file.
    2. If the `token` field is set and is not a file path, use it directly as the token.
    3. If the `token` field is not set, check for the `OP_SERVICE_ACCOUNT_TOKEN` environment variable.
    4. If no valid token is found, raises a ValueError.
    
    See: https://developer.1password.com/docs/sdks/setup-tutorial
    
    Examples:
        ```python
        from prefect_1password.credentials import OnePasswordCredentials
        
        credentials = OnePasswordCredentials(
            token="your-1password-service-account-token"
        )
        client = await credentials.get_client()
        ...
        ```
    """

    _block_type_name = "1Password Credentials"
    _block_type_slug = "1password-credentials"

    token: Optional[SecretStr] = Field(
        default=None,
        description="1Password service account token."
    )

    def _get_service_account_token(self) -> str:
        if self.token is not None:
            if os.path.exists(self.token.get_secret_value()): 
                with open(self.token_path, "r", encoding="utf-8") as handle:
                    token = handle.read().strip()
                    if not token:
                        raise ValueError(
                            f"1Password token file at '{self.token_path}' is empty."
                        )
                    return token
            
            return self.token.get_secret_value()

        if token := os.getenv("OP_SERVICE_ACCOUNT_TOKEN"):
            return token

        raise ValueError(
            "1Password token not configured. Provide token, absolute path of the token, "
            "or set the OP_SERVICE_ACCOUNT_TOKEN environment variable."
        )

    async def get_client(self) -> Client:
        token = self._get_service_account_token()
        return await Client.authenticate(
            auth=token,
            integration_name="prefect-1password",
            integration_version=version("prefect-1password"),
        )
