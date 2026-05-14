"""Unit tests for :mod:`lifecycle.esp_factory`."""

from __future__ import annotations

from typing import Any
from unittest.mock import MagicMock

import pytest

from lifecycle.esp_factory import (
    DEFAULT_TIMEOUT_SECONDS,
    ESP_ENDPOINT_ENV,
    ESP_TOKEN_ENV,
    HttpESPClient,
    build_esp_client,
)


class TestHttpESPClient:
    """Behavioral tests for :class:`HttpESPClient`."""

    def test_send_batch_posts_to_campaign_endpoint(self) -> None:
        session = MagicMock()
        client = HttpESPClient(
            endpoint="https://esp.example/api",
            token="t",
            session=session,
        )

        client.send_batch("camp_42", [{"renter_id": "r1"}])

        session.post.assert_called_once()
        call_args, call_kwargs = session.post.call_args
        assert call_args[0] == "https://esp.example/api/campaigns/camp_42/send"
        assert call_kwargs["json"] == {"recipients": [{"renter_id": "r1"}]}
        assert call_kwargs["headers"]["Authorization"] == "Bearer t"
        assert call_kwargs["headers"]["Content-Type"] == "application/json"

    def test_strips_trailing_slash_from_endpoint(self) -> None:
        session = MagicMock()
        client = HttpESPClient(
            endpoint="https://esp.example/api/",
            token="t",
            session=session,
        )
        client.send_batch("c", [])
        call_args, _ = session.post.call_args
        assert call_args[0] == "https://esp.example/api/campaigns/c/send"

    def test_uses_configured_timeout(self) -> None:
        session = MagicMock()
        client = HttpESPClient(
            endpoint="https://esp.example",
            token="t",
            timeout_seconds=2.5,
            session=session,
        )
        client.send_batch("c", [])
        _, call_kwargs = session.post.call_args
        assert call_kwargs["timeout"] == 2.5


class TestBuildESPClient:
    """Behavioral tests for :func:`build_esp_client`."""

    def test_constructs_http_client_from_env(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv(ESP_ENDPOINT_ENV, "https://esp.example")
        monkeypatch.setenv(ESP_TOKEN_ENV, "secret")

        client: Any = build_esp_client()
        assert isinstance(client, HttpESPClient)
        assert client._endpoint == "https://esp.example"
        assert client._token == "secret"
        assert client._timeout == DEFAULT_TIMEOUT_SECONDS

    def test_raises_when_endpoint_missing(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.delenv(ESP_ENDPOINT_ENV, raising=False)
        monkeypatch.setenv(ESP_TOKEN_ENV, "secret")
        with pytest.raises(RuntimeError, match="ESP credentials"):
            build_esp_client()

    def test_raises_when_token_missing(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv(ESP_ENDPOINT_ENV, "https://esp.example")
        monkeypatch.delenv(ESP_TOKEN_ENV, raising=False)
        with pytest.raises(RuntimeError, match="ESP credentials"):
            build_esp_client()
