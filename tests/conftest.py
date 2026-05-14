"""Shared pytest fixtures for the lifecycle test suite."""

from __future__ import annotations

import json
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest


@dataclass
class FakeResponse:
    """Test double for an HTTP-like ESP response.

    Attributes:
        status_code: The HTTP status code to surface.
        body: The JSON body returned from :meth:`json`.
    """

    status_code: int
    body: Any = None

    def json(self) -> Any:
        """Return the configured body."""
        return self.body


@dataclass
class FakeESPClient:
    """Programmable ESP client for tests.

    The client returns responses from ``responses`` in order. When the
    queue is exhausted it returns a 200. When ``raise_at`` matches the
    current call index, an exception is raised instead.

    Attributes:
        responses: Pre-programmed responses, consumed in order.
        raise_at: Optional set of call indices at which to raise.
        calls: Recorded calls (campaign_id, recipient list copy).
    """

    responses: list[FakeResponse] = field(default_factory=list)
    raise_at: set[int] = field(default_factory=set)
    calls: list[tuple[str, list[dict[str, Any]]]] = field(default_factory=list)

    def send_batch(
        self,
        campaign_id: str,
        recipients: list[dict[str, Any]],
    ) -> FakeResponse:
        """Record a call and return the next pre-programmed response."""
        index = len(self.calls)
        self.calls.append((campaign_id, list(recipients)))
        if index in self.raise_at:
            raise ConnectionError(f"injected failure at call {index}")
        if index < len(self.responses):
            return self.responses[index]
        return FakeResponse(status_code=200, body={"ok": True})


@pytest.fixture
def tmp_sent_log(tmp_path: Path) -> Path:
    """Provide a clean sent-log path inside a per-test tmp directory.

    Args:
        tmp_path: Pytest-provided temporary directory.

    Returns:
        Path to a not-yet-created sent log file.
    """
    return tmp_path / "sent_renters.json"


@pytest.fixture
def make_audience() -> Any:
    """Factory fixture that builds audiences of a given size.

    Returns:
        A callable ``(n: int) -> list[dict]`` that produces dummy audience
        rows with stable ``renter_id`` values.
    """

    def _build(n: int) -> list[dict[str, Any]]:
        return [
            {
                "renter_id": f"r{i:04d}",
                "phone": f"+1555000{i:04d}",
                "email": f"r{i:04d}@example.com",
            }
            for i in range(n)
        ]

    return _build


@pytest.fixture
def no_sleep(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Patch ``time.sleep`` inside campaign_sender so retry tests run fast."""
    from lifecycle import campaign_sender

    monkeypatch.setattr(campaign_sender.time, "sleep", lambda _seconds: None)
    yield


@pytest.fixture
def deterministic_jitter(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Pin ``random.uniform`` so backoff delays are reproducible."""
    from lifecycle import campaign_sender

    monkeypatch.setattr(
        campaign_sender.random,
        "uniform",
        lambda _a, _b: 0.0,
    )
    yield


@pytest.fixture
def write_sent_log() -> Any:
    """Factory that writes a pre-populated sent log to disk.

    Returns:
        A callable ``(path, campaign_id, ids) -> None``.
    """

    def _write(path: Path, campaign_id: str, ids: list[str]) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(
            json.dumps({"campaign_id": campaign_id, "sent_renters": ids})
        )

    return _write
