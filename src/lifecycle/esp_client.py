"""ESP client contract used by the campaign sender.

The challenge brief pins the public surface of the ESP client. We model
it as a :class:`typing.Protocol` so production code can plug in a real
HTTP client (Braze, Iterable, ...) and tests can supply a fake without
touching inheritance hierarchies.
"""

from __future__ import annotations

from typing import Any, Protocol, runtime_checkable


@runtime_checkable
class Response(Protocol):
    """Minimal response surface required from any ESP client implementation.

    Mirrors :class:`requests.Response` so a real HTTP client can be passed
    in unchanged.
    """

    status_code: int

    def json(self) -> Any:
        """Return the decoded JSON body of the response.

        Returns:
            Parsed JSON. Implementations may return ``None`` when the body
            is empty or non-JSON.
        """
        ...


@runtime_checkable
class ESPClient(Protocol):
    """The ESP client surface declared in the challenge brief.

    Implementations send a batch of recipients to the configured campaign
    and surface the raw response for the caller to interpret.
    """

    def send_batch(
        self,
        campaign_id: str,
        recipients: list[dict[str, Any]],
    ) -> Response:
        """Send a batch of recipients to the ESP.

        Args:
            campaign_id: The ESP-side campaign identifier.
            recipients: A list of recipient payloads. The campaign sender
                guarantees the list contains at most ``MAX_BATCH_SIZE``
                entries.

        Returns:
            The raw ESP response. Callers inspect ``status_code`` to decide
            whether to retry, skip, or accept.
        """
        ...
