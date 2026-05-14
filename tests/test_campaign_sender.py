"""Unit tests for :mod:`lifecycle.campaign_sender`."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from lifecycle.campaign_sender import (
    MAX_BATCH_SIZE,
    MAX_RETRIES,
    SentLog,
    _backoff_delay,
    _chunk,
    _filter_already_sent,
    execute_campaign_send,
)
from tests.conftest import FakeESPClient, FakeResponse


class TestChunk:
    """Behavioral tests for :func:`_chunk`."""

    def test_returns_empty_for_empty_input(self) -> None:
        assert _chunk([], 100) == []

    def test_splits_into_full_then_partial_batch(self) -> None:
        items = [{"renter_id": str(i)} for i in range(7)]
        assert _chunk(items, 3) == [items[0:3], items[3:6], items[6:7]]

    def test_rejects_non_positive_size(self) -> None:
        with pytest.raises(ValueError):
            _chunk([{"renter_id": "1"}], 0)


class TestBackoffDelay:
    """Behavioral tests for :func:`_backoff_delay`."""

    def test_grows_exponentially_until_cap(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr("lifecycle.campaign_sender.random.uniform", lambda _a, b: b)
        assert _backoff_delay(0) == 1.0
        assert _backoff_delay(1) == 2.0
        assert _backoff_delay(2) == 4.0

    def test_capped_at_cap_seconds(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr("lifecycle.campaign_sender.random.uniform", lambda _a, b: b)
        assert _backoff_delay(20) == 30.0


class TestSentLog:
    """Behavioral tests for :class:`SentLog`."""

    def test_starts_empty_when_file_absent(self, tmp_sent_log: Path) -> None:
        log = SentLog(tmp_sent_log, "camp")
        assert "anything" not in log

    def test_persists_atomically_across_instances(self, tmp_sent_log: Path) -> None:
        log_a = SentLog(tmp_sent_log, "camp")
        log_a.add(["r1", "r2"])

        log_b = SentLog(tmp_sent_log, "camp")
        assert "r1" in log_b
        assert "r2" in log_b

    def test_rejects_mismatched_campaign(self, tmp_sent_log: Path, write_sent_log) -> None:
        write_sent_log(tmp_sent_log, "other_campaign", ["r1"])
        with pytest.raises(ValueError, match="other_campaign"):
            SentLog(tmp_sent_log, "camp")

    def test_handles_legacy_file_without_campaign_id(self, tmp_sent_log: Path) -> None:
        tmp_sent_log.write_text(json.dumps({"sent_renters": ["r1"]}))
        log = SentLog(tmp_sent_log, "camp")
        assert "r1" in log


class TestFilterAlreadySent:
    """Behavioral tests for :func:`_filter_already_sent`."""

    def test_drops_previously_sent(self, tmp_sent_log: Path) -> None:
        log = SentLog(tmp_sent_log, "camp")
        log.add(["r1"])

        audience = [{"renter_id": "r1"}, {"renter_id": "r2"}]
        remaining, skipped = _filter_already_sent(audience, log)
        assert [r["renter_id"] for r in remaining] == ["r2"]
        assert skipped == 1

    def test_dedupes_within_run(self, tmp_sent_log: Path) -> None:
        log = SentLog(tmp_sent_log, "camp")
        audience = [{"renter_id": "r1"}, {"renter_id": "r1"}]
        remaining, skipped = _filter_already_sent(audience, log)
        assert len(remaining) == 1
        assert skipped == 1

    def test_drops_entries_missing_renter_id(self, tmp_sent_log: Path) -> None:
        log = SentLog(tmp_sent_log, "camp")
        audience = [{"phone": "+1"}, {"renter_id": "r2"}]
        remaining, skipped = _filter_already_sent(audience, log)
        assert [r["renter_id"] for r in remaining] == ["r2"]
        assert skipped == 1


@pytest.mark.usefixtures("no_sleep", "deterministic_jitter")
class TestExecuteCampaignSend:
    """End-to-end behavioral tests for :func:`execute_campaign_send`."""

    def test_batches_at_max_size(
        self,
        make_audience,
        tmp_sent_log: Path,
    ) -> None:
        audience = make_audience(MAX_BATCH_SIZE * 2 + 5)
        client = FakeESPClient()

        summary = execute_campaign_send(
            campaign_id="camp",
            audience=audience,
            esp_client=client,
            sent_log_path=str(tmp_sent_log),
        )

        assert summary["total_sent"] == len(audience)
        assert summary["total_failed"] == 0
        assert summary["total_skipped"] == 0
        assert len(client.calls) == 3
        assert len(client.calls[0][1]) == MAX_BATCH_SIZE
        assert len(client.calls[1][1]) == MAX_BATCH_SIZE
        assert len(client.calls[2][1]) == 5

    def test_retries_on_429_then_succeeds(
        self,
        make_audience,
        tmp_sent_log: Path,
    ) -> None:
        client = FakeESPClient(
            responses=[
                FakeResponse(status_code=429),
                FakeResponse(status_code=429),
                FakeResponse(status_code=200, body={"ok": True}),
            ]
        )
        summary = execute_campaign_send(
            campaign_id="camp",
            audience=make_audience(3),
            esp_client=client,
            sent_log_path=str(tmp_sent_log),
        )
        assert summary["total_sent"] == 3
        assert summary["total_failed"] == 0
        assert len(client.calls) == 3

    def test_gives_up_after_max_retries(
        self,
        make_audience,
        tmp_sent_log: Path,
    ) -> None:
        client = FakeESPClient(
            responses=[FakeResponse(status_code=429) for _ in range(MAX_RETRIES + 1)]
        )
        summary = execute_campaign_send(
            campaign_id="camp",
            audience=make_audience(3),
            esp_client=client,
            sent_log_path=str(tmp_sent_log),
        )
        assert summary["total_sent"] == 0
        assert summary["total_failed"] == 3
        assert len(client.calls) == MAX_RETRIES + 1

    def test_one_failed_batch_does_not_abort_others(
        self,
        make_audience,
        tmp_sent_log: Path,
    ) -> None:
        client = FakeESPClient(
            responses=(
                [FakeResponse(status_code=429) for _ in range(MAX_RETRIES + 1)]
                + [FakeResponse(status_code=200)]
            )
        )
        summary = execute_campaign_send(
            campaign_id="camp",
            audience=make_audience(MAX_BATCH_SIZE + 3),
            esp_client=client,
            sent_log_path=str(tmp_sent_log),
        )
        assert summary["total_sent"] == 3
        assert summary["total_failed"] == MAX_BATCH_SIZE

    def test_non_retriable_status_fails_immediately(
        self,
        make_audience,
        tmp_sent_log: Path,
    ) -> None:
        client = FakeESPClient(responses=[FakeResponse(status_code=400)])
        summary = execute_campaign_send(
            campaign_id="camp",
            audience=make_audience(2),
            esp_client=client,
            sent_log_path=str(tmp_sent_log),
        )
        assert summary["total_sent"] == 0
        assert summary["total_failed"] == 2
        assert len(client.calls) == 1

    def test_skips_previously_sent_on_rerun(
        self,
        make_audience,
        tmp_sent_log: Path,
    ) -> None:
        audience = make_audience(3)
        first = execute_campaign_send(
            campaign_id="camp",
            audience=audience,
            esp_client=FakeESPClient(),
            sent_log_path=str(tmp_sent_log),
        )
        second_client = FakeESPClient()
        second = execute_campaign_send(
            campaign_id="camp",
            audience=audience,
            esp_client=second_client,
            sent_log_path=str(tmp_sent_log),
        )
        assert first["total_sent"] == 3
        assert second["total_sent"] == 0
        assert second["total_skipped"] == 3
        assert second_client.calls == []

    def test_recovers_from_transport_exception(
        self,
        make_audience,
        tmp_sent_log: Path,
    ) -> None:
        client = FakeESPClient(
            responses=[FakeResponse(status_code=200)],
            raise_at={0},
        )
        summary = execute_campaign_send(
            campaign_id="camp",
            audience=make_audience(1),
            esp_client=client,
            sent_log_path=str(tmp_sent_log),
        )
        assert summary["total_sent"] == 1
        assert len(client.calls) == 2

    def test_summary_keys_match_brief(
        self,
        make_audience,
        tmp_sent_log: Path,
    ) -> None:
        summary = execute_campaign_send(
            campaign_id="camp",
            audience=make_audience(1),
            esp_client=FakeESPClient(),
            sent_log_path=str(tmp_sent_log),
        )
        assert set(summary.keys()) == {
            "total_sent",
            "total_failed",
            "total_skipped",
            "elapsed_seconds",
        }
        assert isinstance(summary["elapsed_seconds"], float)
