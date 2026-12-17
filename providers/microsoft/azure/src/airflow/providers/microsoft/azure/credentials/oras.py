# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""Azure Container Registry credential provider for the ORAS provider."""

from __future__ import annotations

import json
import math
import ssl
import threading
import time
import urllib.error
import urllib.parse
from typing import TYPE_CHECKING, Any
from urllib.request import HTTPRedirectHandler, HTTPSHandler, OpenerDirector, Request, build_opener

from azure.identity import DefaultAzureCredential

from airflow.providers.common.compat.sdk import AirflowOptionalProviderFeatureException

try:
    from airflow.providers.cncf.oras.credentials.base import (
        RegistryCredentialProvider,
        RegistryCredentialRequest,
        RegistryCredentials,
    )
    from airflow.providers.cncf.oras.exceptions import OrasTimeoutError
except ImportError as error:
    raise AirflowOptionalProviderFeatureException(
        "AzureContainerRegistryCredentialProvider requires the 'cncf.oras' provider; "
        "install apache-airflow-providers-cncf-oras"
    ) from error

if TYPE_CHECKING:
    from azure.core.credentials import AccessToken, TokenCredential

ACR_SCOPE = "https://containerregistry.azure.net/.default"
DEFAULT_EXCHANGE_TIMEOUT = 30
_TOKEN_REFRESH_BUFFER = 300


class _RejectRedirects(HTTPRedirectHandler):
    """Fail on redirects so the Microsoft Entra token is only sent to the registry."""

    def redirect_request(self, *args: Any, **kwargs: Any) -> None:
        return None


_OPENER = build_opener(_RejectRedirects)


class AzureContainerRegistryCredentialProvider(RegistryCredentialProvider):
    """
    Get Azure Container Registry credentials from Microsoft Entra ID without a stored registry secret.

    The provider gets a Microsoft Entra access token, exchanges it at the registry's
    ``/oauth2/exchange`` endpoint for an ACR refresh token, and caches the refresh token per
    registry until shortly before the Entra access token expires. The ORAS hook passes the refresh
    token to ORAS as an identity token over standard input.

    By default the Entra access token comes from ``DefaultAzureCredential``, which uses Microsoft
    Entra Workload ID on AKS. Set ``azure_conn_id`` to delegate token acquisition to
    :class:`~airflow.providers.microsoft.azure.hooks.base_azure.AzureBaseHook` (requires
    ``use_azure_identity_object: true`` in the Connection extra).

    :param azure_conn_id: Optional Airflow Azure Connection ID used via ``AzureBaseHook`` instead
        of ambient ``DefaultAzureCredential``. Cannot be combined with ``credential``,
        ``client_id``, or ``authority``.
    :param client_id: Client ID of the managed identity or workload identity to use with
        ``DefaultAzureCredential``. On AKS, Workload ID already sets ``AZURE_CLIENT_ID`` from the
        ServiceAccount annotation.
    :param tenant_id: Optional Microsoft Entra tenant ID. Sent in the ACR ``/oauth2/exchange``
        request and passed to ``DefaultAzureCredential`` when used.
    :param scope: Microsoft Entra scope of the registry. Change for a sovereign cloud.
    :param authority: Optional Microsoft Entra authority host for ``DefaultAzureCredential``
        (for example, a sovereign cloud authority).
    :param timeout: Maximum seconds allowed for the token exchange.
    :param credential: Azure ``TokenCredential`` to use instead of ``DefaultAzureCredential`` or
        ``azure_conn_id``.
    """

    def __init__(
        self,
        *,
        azure_conn_id: str | None = None,
        client_id: str | None = None,
        tenant_id: str | None = None,
        scope: str = ACR_SCOPE,
        authority: str | None = None,
        timeout: float = DEFAULT_EXCHANGE_TIMEOUT,
        credential: TokenCredential | None = None,
    ) -> None:
        if azure_conn_id is not None and (not isinstance(azure_conn_id, str) or not azure_conn_id):
            raise ValueError("azure_conn_id must be a non-empty string")
        if client_id is not None and (not isinstance(client_id, str) or not client_id):
            raise ValueError("client_id must be a non-empty string")
        if tenant_id is not None and (not isinstance(tenant_id, str) or not tenant_id):
            raise ValueError("tenant_id must be a non-empty string")
        if not isinstance(scope, str) or not scope:
            raise ValueError("scope must be a non-empty string")
        if authority is not None and (not isinstance(authority, str) or not authority):
            raise ValueError("authority must be a non-empty string")
        if isinstance(timeout, bool) or not isinstance(timeout, (int, float)):
            raise TypeError("timeout must be a number of seconds")
        if not math.isfinite(timeout) or timeout <= 0:
            raise ValueError("timeout must be finite and positive")
        if azure_conn_id is not None and credential is not None:
            raise ValueError("azure_conn_id and credential are mutually exclusive")
        if azure_conn_id is not None and (client_id is not None or authority is not None):
            raise ValueError("client_id and authority cannot be combined with azure_conn_id")
        if credential is not None and (client_id is not None or authority is not None):
            raise ValueError("client_id and authority cannot be combined with credential")

        self.azure_conn_id = azure_conn_id
        self.client_id = client_id
        self.tenant_id = tenant_id
        self.scope = scope
        self.authority = authority
        self.timeout = timeout
        self._lock = threading.Lock()
        self._credential_instance: TokenCredential | None = credential
        self._cached_tokens: dict[tuple[str, str | None], tuple[str, float]] = {}

    def __repr__(self) -> str:
        return (
            f"<AzureContainerRegistryCredentialProvider("
            f"azure_conn_id={self.azure_conn_id!r}, "
            f"client_id={self.client_id!r}, "
            f"tenant_id={self.tenant_id!r}, "
            f"scope={self.scope!r}"
            f")>"
        )

    def get_credentials(self, request: RegistryCredentialRequest) -> RegistryCredentials:
        """Exchange a Microsoft Entra access token for an ACR refresh token for *request*."""
        if not isinstance(request, RegistryCredentialRequest):
            raise TypeError("request must be a RegistryCredentialRequest")
        registry = request.registry
        ca_file = request.ca_file
        cache_key = (registry, ca_file)
        with self._lock:
            cached = self._cached_tokens.get(cache_key)
            if cached is not None and time.monotonic() < cached[1]:
                return RegistryCredentials(identity_token=cached[0])

        access_token = self._get_entra_access_token()
        refresh_token = self._exchange_access_token(registry, access_token.token, ca_file=ca_file)

        expires_on = getattr(access_token, "expires_on", None)
        if (
            isinstance(expires_on, (int, float))
            and not isinstance(expires_on, bool)
            and math.isfinite(expires_on)
        ):
            ttl = expires_on - time.time() - _TOKEN_REFRESH_BUFFER
            if ttl > 0:
                with self._lock:
                    self._cached_tokens[cache_key] = (refresh_token, time.monotonic() + ttl)

        return RegistryCredentials(identity_token=refresh_token)

    def _get_entra_access_token(self) -> AccessToken:
        try:
            if self.azure_conn_id is not None:
                from airflow.providers.microsoft.azure.hooks.base_azure import AzureBaseHook

                return AzureBaseHook(conn_id=self.azure_conn_id).get_token(self.scope)
            return self._get_credential().get_token(self.scope)
        except Exception as error:
            raise PermissionError(f"Could not get a Microsoft Entra access token: {error}") from error

    def _get_credential(self) -> TokenCredential:
        with self._lock:
            if self._credential_instance is None:
                kwargs: dict[str, Any] = {}
                if self.client_id is not None:
                    kwargs["managed_identity_client_id"] = self.client_id
                    kwargs["workload_identity_client_id"] = self.client_id
                if self.tenant_id is not None:
                    kwargs["workload_identity_tenant_id"] = self.tenant_id
                    kwargs["additionally_allowed_tenants"] = [self.tenant_id]
                if self.authority is not None:
                    kwargs["authority"] = self.authority
                self._credential_instance = DefaultAzureCredential(**kwargs)
            return self._credential_instance

    def _exchange_access_token(
        self,
        registry: str,
        access_token: str,
        *,
        ca_file: str | None = None,
    ) -> str:
        form: dict[str, str] = {
            "grant_type": "access_token",
            "service": registry,
            "access_token": access_token,
        }
        if self.tenant_id is not None:
            form["tenant"] = self.tenant_id
        request = Request(
            f"https://{registry}/oauth2/exchange",
            data=urllib.parse.urlencode(form).encode("ascii"),
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            method="POST",
        )
        opener = self._get_opener(ca_file)
        try:
            with opener.open(request, timeout=self.timeout) as response:
                payload = json.load(response)
        except urllib.error.HTTPError as error:
            raise PermissionError(
                f"Azure Container Registry {registry} rejected the Microsoft Entra token (HTTP {error.code})"
            ) from error
        except urllib.error.URLError as error:
            if isinstance(error.reason, TimeoutError):
                raise OrasTimeoutError(self._get_timeout_message(registry)) from error
            raise OSError(f"Could not reach Azure Container Registry {registry}") from error
        except TimeoutError as error:
            raise OrasTimeoutError(self._get_timeout_message(registry)) from error
        except ValueError as error:
            raise ValueError(
                f"Azure Container Registry {registry} returned an invalid token response"
            ) from error
        refresh_token = payload.get("refresh_token") if isinstance(payload, dict) else None
        if not isinstance(refresh_token, str) or not refresh_token:
            raise ValueError(f"Azure Container Registry {registry} returned no refresh token")
        return refresh_token

    @staticmethod
    def _get_opener(ca_file: str | None) -> OpenerDirector:
        if ca_file is None:
            return _OPENER
        context = ssl.create_default_context(cafile=ca_file)
        return build_opener(_RejectRedirects, HTTPSHandler(context=context))

    def _get_timeout_message(self, registry: str) -> str:
        return f"Token exchange with Azure Container Registry {registry} timed out after {self.timeout}s"
