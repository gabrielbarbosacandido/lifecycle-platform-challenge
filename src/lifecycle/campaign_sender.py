"""Campaign send orchestration: batching, retries, deduplication, metrics.

Implements the deliverable described in Part 2 of the challenge:

    execute_campaign_send(campaign_id, audience, esp_client, sent_log_path)

The sender is intentionally pure-Python with no Airflow imports so it can
be unit-tested in isolation. The DAG calls it as a regular function inside
a task.

Behaviors:
    - Batches recipients into chunks of ``MAX_BATCH_SIZE``.
    - Retries on ``HTTP 429`` with full-jitter exponential backoff,
      bounded by ``MAX_RETRIES``.
    - Skips renters listed in the per-campaign sent log so re-runs do not
      double-send.
    - Treats individual batch failures as soft errors: logs context,
      records the failure count, and proceeds with the next batch.
    - Returns a metrics summary suitable for storage in a reporting table.
"""

from __future__ import annotations

import json
import logging
import os
import random
import tempfile
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from lifecycle.esp_client import ESPClient
from lifecycle.logging_config import log_context

_LOG = logging.getLogger(__name__)

MAX_BATCH_SIZE: int = 100
MAX_RETRIES: int = 5
BACKOFF_BASE_SECONDS: float = 1.0
BACKOFF_CAP_SECONDS: float = 30.0
TRANSIENT_STATUS_CODES: frozenset[int] = frozenset({429, 500, 502, 503, 504})
RECIPIENT_ID_KEY: str = "renter_id"


@dataclass
class CampaignMetrics:
    """Per-run counters returned to the caller.

    Attributes:
        total_sent: Number of recipients successfully accepted by the ESP.
        total_failed: Number of recipients in batches that exhausted retries.
        total_skipped: Number of recipients filtered out as already sent.
        elapsed_seconds: Wall-clock duration of the send call.
        failed_batches: Diagnostic detail for each failed batch.
    """

    total_sent: int = 0
    total_failed: int = 0
    total_skipped: int = 0
    elapsed_seconds: float = 0.0
    failed_batches: list[dict[str, Any]] = field(default_factory=list)

    def to_summary(self) -> dict[str, Any]:
        """Render the metrics into the dict shape required by the brief.

        Returns:
            A mapping with keys ``total_sent``, ``total_failed``,
            ``total_skipped``, and ``elapsed_seconds``. Failed-batch detail
            is preserved on the dataclass but excluded from the summary
            because the brief pins the return contract.
        """
        return {
            "total_sent": self.total_sent,
            "total_failed": self.total_failed,
            "total_skipped": self.total_skipped,
            "elapsed_seconds": round(self.elapsed_seconds, 3),
        }


class SentLog:
    """Persistent log of renter ids already contacted for a campaign.

    File format is a JSON document::

        {"campaign_id": "<id>", "sent_renters": ["r1", "r2", ...]}

    The class loads it lazily on first use, exposes a fast membership
    check, and persists updates atomically (temp file + ``os.replace``)
    so a crash mid-write cannot corrupt the log.
    """

    def __init__(self, path: str | os.PathLike[str], campaign_id: str) -> None:
        """Initialize a sent log bound to a campaign.

        Args:
            path: Filesystem path of the JSON sent log.
            campaign_id: The campaign identifier expected inside the file.
        """
        self.path = Path(path)
        self.campaign_id = campaign_id
        self._sent: set[str] = self._load()

    def _load(self) -> set[str]:
        """Read existing renter ids from disk, or start empty."""
        if not self.path.exists():
            return set()

        with self.path.open("r", encoding="utf-8") as fh:
            payload = json.load(fh)

        if payload.get("campaign_id") not in (None, self.campaign_id):
            raise ValueError(
                f"sent log at {self.path} belongs to campaign "
                f"{payload['campaign_id']!r}, not {self.campaign_id!r}"
            )
        return set(payload.get("sent_renters", []))

    def __contains__(self, renter_id: str) -> bool:
        """Return ``True`` if ``renter_id`` has already been sent."""
        return renter_id in self._sent

    def add(self, renter_ids: list[str]) -> None:
        """Add ``renter_ids`` to the in-memory set and persist atomically.

        Args:
            renter_ids: Identifiers to mark as sent. Duplicates are tolerated.
        """
        self._sent.update(renter_ids)
        self._persist()

    def _persist(self) -> None:
        """Write the current set to disk via temp-file rename."""
        self.path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "campaign_id": self.campaign_id,
            "sent_renters": sorted(self._sent),
        }
        fd, tmp_path = tempfile.mkstemp(
            prefix=f".{self.path.name}.",
            dir=self.path.parent,
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                json.dump(payload, fh)
            os.replace(tmp_path, self.path)
        except Exception:
            Path(tmp_path).unlink(missing_ok=True)
            raise


def _backoff_delay(attempt: int) -> float:
    """Compute the sleep duration before retry attempt ``attempt``.

    Uses full-jitter exponential backoff (AWS Architecture Blog style):
    a fresh uniform sample in ``[0, capped_exponential)``. This avoids
    retry-storm synchronization across concurrent senders.

    Args:
        attempt: Zero-indexed retry number (0 is the first retry, after
            the initial attempt failed).

    Returns:
        Number of seconds to sleep.
    """
    exponential = min(BACKOFF_CAP_SECONDS, BACKOFF_BASE_SECONDS * (2 ** attempt))
    return random.uniform(0.0, exponential)


def _chunk(items: list[dict[str, Any]], size: int) -> list[list[dict[str, Any]]]:
    """Split ``items`` into consecutive chunks of at most ``size`` elements.

    Args:
        items: Items to split.
        size: Maximum chunk size. Must be positive.

    Returns:
        A list of chunks. Empty input yields an empty list.

    Raises:
        ValueError: If ``size`` is not strictly positive.
    """
    if size <= 0:
        raise ValueError(f"chunk size must be > 0, got {size}")
    return [items[i : i + size] for i in range(0, len(items), size)]


def _send_with_retry(
    esp_client: ESPClient,
    campaign_id: str,
    batch: list[dict[str, Any]],
    *,
    batch_index: int,
    sleep: Any = time.sleep,
) -> bool:
    """Send one batch, retrying on transient errors.

    Args:
        esp_client: The ESP client to call.
        campaign_id: ESP-side campaign identifier.
        batch: Recipients to send. Caller guarantees ``len(batch) <= MAX_BATCH_SIZE``.
        batch_index: Zero-based index of this batch within the run, used
            in log lines so failures can be matched to a position.
        sleep: Sleep function (injected for tests).

    Returns:
        ``True`` if the ESP returned a 2xx response within the retry budget,
        ``False`` if the batch failed after exhausting retries or hit a
        non-retriable error.
    """
    last_status: int | None = None
    last_error: str | None = None

    for attempt in range(MAX_RETRIES + 1):
        try:
            response = esp_client.send_batch(campaign_id, batch)
        except Exception as exc:
            last_error = repr(exc)
            _LOG.warning(
                "esp send raised exception",
                extra={
                    "batch_index": batch_index,
                    "attempt": attempt,
                    "error": last_error,
                },
            )
            if attempt >= MAX_RETRIES:
                return False
            sleep(_backoff_delay(attempt))
            continue

        last_status = response.status_code

        if 200 <= last_status < 300:
            _LOG.info(
                "esp batch accepted",
                extra={
                    "batch_index": batch_index,
                    "attempt": attempt,
                    "status_code": last_status,
                    "batch_size": len(batch),
                },
            )
            return True

        if last_status not in TRANSIENT_STATUS_CODES:
            _LOG.error(
                "esp batch rejected with non-retriable status",
                extra={
                    "batch_index": batch_index,
                    "attempt": attempt,
                    "status_code": last_status,
                },
            )
            return False

        _LOG.warning(
            "esp batch transient failure, will retry",
            extra={
                "batch_index": batch_index,
                "attempt": attempt,
                "status_code": last_status,
            },
        )
        if attempt >= MAX_RETRIES:
            break
        sleep(_backoff_delay(attempt))

    _LOG.error(
        "esp batch failed after exhausting retries",
        extra={
            "batch_index": batch_index,
            "max_retries": MAX_RETRIES,
            "last_status_code": last_status,
            "last_error": last_error,
        },
    )
    return False


def _filter_already_sent(
    audience: list[dict[str, Any]],
    sent_log: SentLog,
) -> tuple[list[dict[str, Any]], int]:
    """Drop recipients already present in ``sent_log``.

    Args:
        audience: The full audience for the campaign.
        sent_log: Persistent record of previously sent renter ids.

    Returns:
        A tuple ``(remaining, skipped)`` where ``remaining`` is the audience
        minus duplicates and renters already sent, and ``skipped`` is the
        count of dropped entries.
    """
    seen_in_run: set[str] = set()
    remaining: list[dict[str, Any]] = []
    skipped = 0

    for recipient in audience:
        renter_id = recipient.get(RECIPIENT_ID_KEY)
        if renter_id is None:
            _LOG.warning(
                "audience entry missing renter_id; dropping",
                extra={"recipient_keys": list(recipient.keys())},
            )
            skipped += 1
            continue
        if renter_id in sent_log or renter_id in seen_in_run:
            skipped += 1
            continue
        seen_in_run.add(renter_id)
        remaining.append(recipient)

    return remaining, skipped


def execute_campaign_send(
    campaign_id: str,
    audience: list[dict[str, Any]],
    esp_client: ESPClient,
    sent_log_path: str = "sent_renters.json",
) -> dict[str, Any]:
    """Send an audience to the ESP with batching, backoff, and dedup.

    The function is idempotent at the run level: running it twice with the
    same ``campaign_id`` and ``sent_log_path`` will not send a renter
    twice. Per the brief, a single batch failure does not abort the run.

    Args:
        campaign_id: ESP-side campaign identifier.
        audience: Recipients to send. Each must contain a ``renter_id`` key.
        esp_client: ESP client implementing :class:`lifecycle.esp_client.ESPClient`.
        sent_log_path: Path to the JSON log of renter ids already sent for
            this campaign. Created on first use.

    Returns:
        A mapping with the keys ``total_sent``, ``total_failed``,
        ``total_skipped``, and ``elapsed_seconds`` (seconds, rounded to 3dp).
    """
    metrics = CampaignMetrics()
    started = time.monotonic()

    with log_context(campaign_id=campaign_id, audience_size=len(audience)):
        _LOG.info("campaign send starting")

        sent_log = SentLog(sent_log_path, campaign_id)
        to_send, metrics.total_skipped = _filter_already_sent(audience, sent_log)
        _LOG.info(
            "audience filtered for previously sent recipients",
            extra={
                "audience_size": len(audience),
                "to_send": len(to_send),
                "skipped": metrics.total_skipped,
            },
        )

        batches = _chunk(to_send, MAX_BATCH_SIZE)
        _LOG.info(
            "audience split into batches",
            extra={"batch_count": len(batches), "batch_size": MAX_BATCH_SIZE},
        )

        for batch_index, batch in enumerate(batches):
            renter_ids = [r[RECIPIENT_ID_KEY] for r in batch]
            success = _send_with_retry(
                esp_client,
                campaign_id,
                batch,
                batch_index=batch_index,
            )
            if success:
                sent_log.add(renter_ids)
                metrics.total_sent += len(batch)
            else:
                metrics.total_failed += len(batch)
                metrics.failed_batches.append(
                    {
                        "batch_index": batch_index,
                        "size": len(batch),
                        "renter_ids": renter_ids,
                    }
                )

        metrics.elapsed_seconds = time.monotonic() - started
        _LOG.info(
            "campaign send finished",
            extra={
                "total_sent": metrics.total_sent,
                "total_failed": metrics.total_failed,
                "total_skipped": metrics.total_skipped,
                "elapsed_seconds": round(metrics.elapsed_seconds, 3),
                "failed_batches": len(metrics.failed_batches),
            },
        )

    return metrics.to_summary()
