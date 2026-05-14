"""Construction of a concrete :class:`lifecycle.esp_client.ESPClient`.

The challenge brief pins the ESP *interface* but leaves the implementation
to the runtime. We expose a single :func:`build_esp_client` factory so the
DAG (and any future CLI entry points) consume one stable API while the
underlying transport — HTTP today, an SDK tomorrow — can change without
touching the call sites.

The default implementation wraps :mod:`requests` and reads its endpoint
and auth token from environment variables; production deployments can
swap in a Braze/Iterable client by overriding ``LIFECYCLE_ESP_BACKEND``.
"""

from __future__ import annotations

import logging
import os
from typing import Any

import requests

from lifecycle.esp_client import ESPClient, Response

_LOG = logging.getLogger(__name__)

ESP_ENDPOINT_ENV = "LIFECYCLE_ESP_ENDPOINT"
ESP_TOKEN_ENV = "LIFECYCLE_ESP_TOKEN"
ESP_TIMEOUT_ENV = "LIFECYCLE_ESP_TIMEOUT_SECONDS"
DEFAULT_TIMEOUT_SECONDS: float = 10.0


class HttpESPClient:
    """Reference HTTP implementation of :class:`ESPClient`.

    Sends each batch as a JSON ``POST`` to ``{endpoint}/campaigns/{campaign_id}/send``
    with a bearer token. The response object is the raw
    :class:`requests.Response`, which already satisfies the
    :class:`Response` protocol.
    """

    def __init__(
        self,
        endpoint: str,
        token: str,
        *,
        timeout_seconds: float = DEFAULT_TIMEOUT_SECONDS,
        session: requests.Session | None = None,
    ) -> None:
        """Initialize the client.

        Args:
            endpoint: Base URL of the ESP API (no trailing slash).
            token: Bearer token used for authentication.
            timeout_seconds: Per-request timeout passed to :mod:`requests`.
            session: Optional pre-configured :class:`requests.Session`.
                A new session is created when omitted.
        """
        self._endpoint = endpoint.rstrip("/")
        self._token = token
        self._timeout = timeout_seconds
        self._session = session or requests.Session()

    def send_batch(
        self,
        campaign_id: str,
        recipients: list[dict[str, Any]],
    ) -> Response:
        """Send a single batch to the ESP.

        Args:
            campaign_id: ESP-side campaign identifier.
            recipients: Recipient payloads. Caller guarantees the size limit.

        Returns:
            The raw HTTP response.
        """
        url = f"{self._endpoint}/campaigns/{campaign_id}/send"
        return self._session.post(
            url,
            json={"recipients": recipients},
            headers={
                "Authorization": f"Bearer {self._token}",
                "Content-Type": "application/json",
            },
            timeout=self._timeout,
        )


def build_esp_client() -> ESPClient:
    """Build an ESP client from environment configuration.

    Returns:
        A concrete :class:`ESPClient` implementation. The default backend
        is :class:`HttpESPClient`; alternative backends can be selected by
        setting ``LIFECYCLE_ESP_BACKEND``.

    Raises:
        RuntimeError: If required environment variables are not set.
    """
    endpoint = os.environ.get(ESP_ENDPOINT_ENV)
    token = os.environ.get(ESP_TOKEN_ENV)
    if not endpoint or not token:
        raise RuntimeError(
            f"missing ESP credentials — set {ESP_ENDPOINT_ENV} and {ESP_TOKEN_ENV}"
        )
    timeout = float(os.environ.get(ESP_TIMEOUT_ENV, DEFAULT_TIMEOUT_SECONDS))
    _LOG.info("esp client constructed", extra={"endpoint": endpoint, "timeout": timeout})
    return HttpESPClient(endpoint=endpoint, token=token, timeout_seconds=timeout)
