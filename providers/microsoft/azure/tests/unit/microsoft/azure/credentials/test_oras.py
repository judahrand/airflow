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

from __future__ import annotations

import inspect
import io
import json
import ssl
import subprocess
import urllib.error
import urllib.request
import urllib.response
from datetime import UTC, datetime, timedelta
from email.message import Message
from types import SimpleNamespace
from typing import Any
from unittest import mock
from urllib.parse import parse_qs
from urllib.request import Request

import pytest
from azure.identity import ClientSecretCredential, DefaultAzureCredential

from airflow.models.connection import Connection
from airflow.providers.microsoft.azure.hooks.base_azure import AzureBaseHook

from tests_common.test_utils.markers import skip_if_not_installed

pytestmark = skip_if_not_installed("airflow.providers.cncf.oras")

REGISTRY = "example.azurecr.io"
REPOSITORY = f"{REGISTRY}/airflow/dags"
DIGEST = "sha256:" + "a" * 64
TOKEN_RESPONSE = json.dumps({"refresh_token": "registry-token"}).encode()


class FakeTokenCredential:
    def __init__(self, *, expires_on: int = 0, **kwargs: Any) -> None:
        self.expires_on = expires_on
        self.kwargs = kwargs
        self.scopes: list[tuple[str, ...]] = []

    def get_token(self, *scopes: str, **_: Any) -> SimpleNamespace:
        self.scopes.append(scopes)
        return SimpleNamespace(token="entra-token", expires_on=self.expires_on)


def make_request(
    registry: str = REGISTRY,
    repository: str = REPOSITORY,
    ca_file: str | None = None,
) -> Any:
    from airflow.providers.cncf.oras.credentials import RegistryCredentialRequest

    return RegistryCredentialRequest(registry=registry, repository=repository, ca_file=ca_file)


def stub_https_transport(
    monkeypatch: pytest.MonkeyPatch,
    response: bytes | BaseException | list[bytes],
    *,
    status: int = 200,
    reason: str = "OK",
) -> list[tuple[urllib.request.HTTPSHandler, Request]]:
    calls: list[tuple[urllib.request.HTTPSHandler, Request]] = []
    responses = list(response) if isinstance(response, list) else None

    def fake_https_open(self: urllib.request.HTTPSHandler, request: Request) -> urllib.response.addinfourl:
        calls.append((self, request))
        if isinstance(response, BaseException):
            raise response
        body: bytes = responses.pop(0) if responses is not None else response  # type: ignore[assignment]
        result: Any = urllib.response.addinfourl(io.BytesIO(body), Message(), request.full_url, code=status)
        result.msg = reason
        return result

    monkeypatch.setattr(urllib.request.HTTPSHandler, "https_open", fake_https_open)
    return calls


def build_provider(**kwargs: Any) -> Any:
    from airflow.providers.microsoft.azure.credentials.oras import AzureContainerRegistryCredentialProvider

    if "credential" not in kwargs and "azure_conn_id" not in kwargs:
        kwargs["credential"] = FakeTokenCredential()
    return AzureContainerRegistryCredentialProvider(**kwargs)


@pytest.mark.parametrize("tenant_id", [None, "tenant-123"])
def test_exchanges_entra_token_for_registry_refresh_token(
    monkeypatch: pytest.MonkeyPatch, tenant_id: str | None
) -> None:
    from airflow.providers.cncf.oras.credentials import RegistryCredentials
    from airflow.providers.microsoft.azure.credentials.oras import (
        ACR_SCOPE,
        AzureContainerRegistryCredentialProvider,
    )

    calls = stub_https_transport(monkeypatch, TOKEN_RESPONSE)
    credential: Any = FakeTokenCredential()
    provider = AzureContainerRegistryCredentialProvider(
        credential=credential, tenant_id=tenant_id, timeout=12
    )

    assert provider.get_credentials(make_request()) == RegistryCredentials(identity_token="registry-token")

    assert credential.scopes == [(ACR_SCOPE,)]
    _, request = calls[0]
    assert request.full_url == f"https://{REGISTRY}/oauth2/exchange"
    assert request.get_method() == "POST"
    assert isinstance(request.data, bytes)
    expected_form = {
        "grant_type": ["access_token"],
        "service": [REGISTRY],
        "access_token": ["entra-token"],
    }
    if tenant_id is not None:
        expected_form["tenant"] = [tenant_id]
    assert parse_qs(request.data.decode()) == expected_form
    assert getattr(request, "timeout", None) == 12


def test_caches_refresh_token_until_expiry_buffer(monkeypatch: pytest.MonkeyPatch) -> None:
    from airflow.providers.cncf.oras.credentials import RegistryCredentials
    from airflow.providers.microsoft.azure.credentials import oras as azure_oras_module

    start = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
    expires_on = int((start + timedelta(minutes=30)).timestamp())
    calls = stub_https_transport(
        monkeypatch,
        [
            json.dumps({"refresh_token": "token-1"}).encode(),
            json.dumps({"refresh_token": "token-2"}).encode(),
        ],
    )
    credential: Any = FakeTokenCredential(expires_on=expires_on)
    provider = build_provider(credential=credential)

    clock = {"epoch": start.timestamp(), "monotonic": 1000.0}
    fake_time = SimpleNamespace(
        time=lambda: clock["epoch"],
        monotonic=lambda: clock["monotonic"],
    )
    monkeypatch.setattr(azure_oras_module, "time", fake_time)

    assert provider.get_credentials(make_request()) == RegistryCredentials(identity_token="token-1")
    clock["epoch"] += 24 * 60
    clock["monotonic"] += 24 * 60
    assert provider.get_credentials(make_request()) == RegistryCredentials(identity_token="token-1")
    assert len(calls) == 1

    # Cross the 5-minute refresh buffer before the 30-minute expiry.
    clock["epoch"] += 2 * 60
    clock["monotonic"] += 2 * 60
    assert provider.get_credentials(make_request()) == RegistryCredentials(identity_token="token-2")
    assert len(calls) == 2


@mock.patch.object(ClientSecretCredential, "get_token", autospec=True)
@mock.patch.object(AzureBaseHook, "get_connection", spec=AzureBaseHook.get_connection)
def test_azure_conn_id_uses_connection_credential_for_exchange(
    mock_get_connection: mock.Mock,
    mock_get_token: mock.Mock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from airflow.providers.cncf.oras.credentials import RegistryCredentials
    from airflow.providers.microsoft.azure.credentials.oras import ACR_SCOPE

    mock_get_connection.return_value = Connection(
        conn_id="azure_acr",
        conn_type="azure",
        login="sp-client-id",
        password="sp-client-secret",
        extra=json.dumps({"tenantId": "sp-tenant-id", "use_azure_identity_object": True}),
    )
    mock_get_token.return_value = SimpleNamespace(token="sp-entra-token", expires_on=0)
    calls = stub_https_transport(monkeypatch, TOKEN_RESPONSE)

    provider = build_provider(azure_conn_id="azure_acr")

    assert provider.get_credentials(make_request()) == RegistryCredentials(identity_token="registry-token")

    mock_get_connection.assert_called_once_with("azure_acr")
    mock_get_token.assert_called_once()
    assert mock_get_token.call_args.args[1] == ACR_SCOPE
    _, request = calls[0]
    assert isinstance(request.data, bytes)
    assert parse_qs(request.data.decode())["access_token"] == ["sp-entra-token"]


@mock.patch.object(AzureBaseHook, "get_connection", spec=AzureBaseHook.get_connection)
def test_azure_conn_id_without_azure_identity_object_fails_with_permission_error(
    mock_get_connection: mock.Mock,
) -> None:
    mock_get_connection.return_value = Connection(conn_id="azure_legacy", conn_type="azure")

    with pytest.raises(PermissionError, match="use_azure_identity_object"):
        build_provider(azure_conn_id="azure_legacy").get_credentials(make_request())


def test_rejected_exchange_reports_only_the_status(monkeypatch: pytest.MonkeyPatch) -> None:
    stub_https_transport(monkeypatch, b"denied entra-token", status=401, reason="denied entra-token")

    with pytest.raises(PermissionError, match=r"HTTP 401") as raised:
        build_provider().get_credentials(make_request())

    assert "entra-token" not in str(raised.value)


def test_redirects_are_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    requested_urls: list[str] = []

    def fake_https_open(self: urllib.request.HTTPSHandler, request: Request) -> urllib.response.addinfourl:
        requested_urls.append(request.full_url)
        if request.full_url == f"https://{REGISTRY}/oauth2/exchange":
            headers = Message()
            headers["Location"] = "https://attacker.test/steal"
            response: Any = urllib.response.addinfourl(io.BytesIO(b""), headers, request.full_url, code=307)
            response.msg = "Temporary Redirect"
            return response
        return urllib.response.addinfourl(io.BytesIO(TOKEN_RESPONSE), Message(), request.full_url, code=200)

    monkeypatch.setattr(urllib.request.HTTPSHandler, "https_open", fake_https_open)

    with pytest.raises(PermissionError, match=r"HTTP 307"):
        build_provider().get_credentials(make_request())

    assert requested_urls == [f"https://{REGISTRY}/oauth2/exchange"]


@pytest.mark.parametrize(
    ("error", "expected_name", "match"),
    [
        (urllib.error.URLError(TimeoutError()), "OrasTimeoutError", "timed out after 30s"),
        (TimeoutError(), "OrasTimeoutError", "timed out after 30s"),
        (urllib.error.URLError("unreachable"), "OSError", "Could not reach"),
    ],
)
def test_network_errors(
    monkeypatch: pytest.MonkeyPatch, error: BaseException, expected_name: str, match: str
) -> None:
    from airflow.providers.cncf.oras.exceptions import OrasTimeoutError

    expected_type: type[Exception] = OrasTimeoutError if expected_name == "OrasTimeoutError" else OSError
    stub_https_transport(monkeypatch, error)

    with pytest.raises(expected_type, match=match):
        build_provider().get_credentials(make_request())


@pytest.mark.parametrize(
    "body", [b"not json", b"[]", b"{}", b'{"refresh_token": ""}', b'{"refresh_token": 1}']
)
def test_invalid_exchange_response(monkeypatch: pytest.MonkeyPatch, body: bytes) -> None:
    stub_https_transport(monkeypatch, body)

    with pytest.raises(ValueError, match="invalid token response|no refresh token"):
        build_provider().get_credentials(make_request())


def test_token_failure_is_a_permission_error() -> None:
    class FailingCredential:
        def get_token(self, *scopes: str, **kwargs: Any) -> None:
            raise RuntimeError("no federated token")

    with pytest.raises(PermissionError, match="Could not get a Microsoft Entra access token"):
        build_provider(credential=FailingCredential()).get_credentials(make_request())


@pytest.mark.parametrize(
    ("provider_kwargs", "expected_kwargs"),
    [
        ({}, {}),
        (
            {"client_id": "client-id"},
            {"managed_identity_client_id": "client-id", "workload_identity_client_id": "client-id"},
        ),
        (
            {
                "client_id": "client-id",
                "tenant_id": "tenant-id",
                "authority": "login.microsoftonline.us",
            },
            {
                "managed_identity_client_id": "client-id",
                "workload_identity_client_id": "client-id",
                "workload_identity_tenant_id": "tenant-id",
                "additionally_allowed_tenants": ["tenant-id"],
                "authority": "login.microsoftonline.us",
            },
        ),
    ],
)
def test_default_azure_credential_is_created_once(
    monkeypatch: pytest.MonkeyPatch,
    provider_kwargs: dict[str, Any],
    expected_kwargs: dict[str, Any],
) -> None:
    import airflow.providers.microsoft.azure.credentials.oras as azure_oras_module
    from airflow.providers.microsoft.azure.credentials.oras import (
        ACR_SCOPE,
        AzureContainerRegistryCredentialProvider,
    )

    real_signature = inspect.signature(DefaultAzureCredential.__init__)
    created: list[FakeTokenCredential] = []

    def default_azure_credential(**kwargs: Any) -> FakeTokenCredential:
        # Validate against the real DefaultAzureCredential signature so unknown kwargs fail here.
        real_signature.bind(None, **kwargs)
        created.append(FakeTokenCredential(**kwargs))
        return created[-1]

    monkeypatch.setattr(azure_oras_module, "DefaultAzureCredential", default_azure_credential)
    stub_https_transport(monkeypatch, TOKEN_RESPONSE)
    provider = AzureContainerRegistryCredentialProvider(**provider_kwargs)

    provider.get_credentials(make_request())
    provider.get_credentials(make_request())

    assert [credential.kwargs for credential in created] == [expected_kwargs]
    assert created[0].scopes == [(ACR_SCOPE,), (ACR_SCOPE,)]


def test_rejects_non_request_argument() -> None:
    bad_request: Any = REGISTRY
    with pytest.raises(TypeError, match="must be a RegistryCredentialRequest"):
        build_provider().get_credentials(bad_request)


@pytest.mark.parametrize(
    ("kwargs", "error"),
    [
        ({"azure_conn_id": ""}, ValueError),
        ({"client_id": ""}, ValueError),
        ({"tenant_id": ""}, ValueError),
        ({"scope": ""}, ValueError),
        ({"authority": ""}, ValueError),
        ({"timeout": True}, TypeError),
        ({"timeout": "30"}, TypeError),
        ({"timeout": 0}, ValueError),
        ({"timeout": float("inf")}, ValueError),
        ({"azure_conn_id": "azure_default", "credential": FakeTokenCredential()}, ValueError),
        ({"azure_conn_id": "azure_default", "client_id": "client-id"}, ValueError),
        ({"azure_conn_id": "azure_default", "authority": "login.microsoftonline.us"}, ValueError),
        ({"credential": FakeTokenCredential(), "client_id": "client-id"}, ValueError),
        ({"credential": FakeTokenCredential(), "authority": "login.microsoftonline.us"}, ValueError),
    ],
)
def test_rejects_invalid_arguments(kwargs: dict[str, Any], error: type[Exception]) -> None:
    from airflow.providers.microsoft.azure.credentials.oras import AzureContainerRegistryCredentialProvider

    with pytest.raises(error):
        AzureContainerRegistryCredentialProvider(**kwargs)


@mock.patch.object(ssl, "create_default_context", autospec=True)
def test_oras_hook_uses_azure_credential_provider_with_ca_file(
    mock_create_default_context: mock.Mock, monkeypatch: pytest.MonkeyPatch
) -> None:
    import airflow.providers.cncf.oras.hooks.oras as hook_module
    from airflow.providers.cncf.oras.hooks.oras import OrasHook

    fake_context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    mock_create_default_context.return_value = fake_context
    monkeypatch.setattr(hook_module, "get_oras_executable", lambda: "oras")
    calls = stub_https_transport(monkeypatch, TOKEN_RESPONSE)
    runs: list[dict[str, Any]] = []

    def fake_run(command: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        runs.append({"command": command, **kwargs})
        return subprocess.CompletedProcess(command, 0, stdout=json.dumps({"digest": DIGEST}), stderr="")

    monkeypatch.setattr(subprocess, "run", fake_run)
    hook = OrasHook(
        repository=REPOSITORY,
        ca_file="/etc/airflow/registry-ca.pem",
        credential_provider=build_provider(),
    )

    assert hook.resolve("latest") == DIGEST

    mock_create_default_context.assert_called_once_with(cafile="/etc/airflow/registry-ca.pem")
    handler, _ = calls[0]
    assert getattr(handler, "_context", None) is fake_context
    assert "--identity-token-stdin" in runs[0]["command"]
    assert runs[0]["input"] == "registry-token\n"
