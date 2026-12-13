"""Routed recovery must reject invalid work without losing other queued jobs."""

from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from sqlalchemy.exc import SQLAlchemyError

from aegra_api.services import worker_routing as routing
from aegra_api.services.lease_reaper import LeaseReaper
from aegra_api.services.worker_executor import _acquire_and_load
from aegra_api.settings import settings


@pytest.fixture
def session(monkeypatch: pytest.MonkeyPatch) -> AsyncMock:
    monkeypatch.setattr(settings.worker, "WORKER_QUEUE_BY_GRAPH", True)
    db = AsyncMock()
    maker = MagicMock(return_value=db)
    db.__aenter__.return_value = db
    monkeypatch.setattr(routing, "_get_session_maker", lambda: maker)
    monkeypatch.setattr("aegra_api.services.worker_executor._get_session_maker", lambda: maker)
    monkeypatch.setattr("aegra_api.services.lease_reaper._get_session_maker", lambda: maker)
    return db


@pytest.mark.parametrize(
    ("params", "field"),
    [(None, "execution_params"), (42, "execution_params"), ({}, "graph_id"), ({"graph_id": "  "}, "graph_id")],
)
async def test_invalid_pending_signals_the_bad_field_after_commit(
    session: AsyncMock, params: object, field: str
) -> None:
    result = MagicMock()
    result.one_or_none.return_value = SimpleNamespace(user_id="u", thread_id="t", execution_params=params)
    session.execute.side_effect = [SimpleNamespace(rowcount=0), result, MagicMock(), MagicMock()]
    with (
        patch("aegra_api.services.worker_executor.get_langgraph_service") as service,
        patch.object(routing, "set_thread_status_if_no_active_runs") as reconcile,
        patch.object(routing.streaming_service, "signal_run_error") as error,
        patch.object(routing, "_signal_run_done") as done,
    ):
        service.return_value.list_graphs.return_value = ["chat"]
        loaded = await _acquire_and_load("bad", "worker", graph_id="chat")
    assert loaded is None
    session.commit.assert_awaited_once()
    reconcile.assert_awaited_once_with(session, ["t"], "error", user_id="u")
    error.assert_awaited_once()
    assert error.await_args.args[1].startswith(field)
    done.assert_awaited_once_with("bad")


async def test_one_failed_transition_does_not_prevent_valid_queue_repair(session: AsyncMock) -> None:
    session.execute.side_effect = [[("bad", None), ("good", "offline")], SQLAlchemyError("update failed")]
    redis = AsyncMock()
    redis.execute_command.return_value = ["good"]
    with patch("aegra_api.services.lease_reaper.redis_manager.get_client", return_value=redis):
        restored = await LeaseReaper._repair_queues(["bad", "good"])
    assert restored == {"good"}
    assert redis.execute_command.await_args.args[3:] == (settings.worker.queue_key("offline"), "good")


async def test_invalid_expired_run_fails_without_retrying_or_stopping_valid_sibling(session: AsyncMock) -> None:
    lease = ("worker", datetime(2025, 1, 1, tzinfo=UTC))
    locked, updated = MagicMock(), MagicMock()
    locked.fetchall.return_value = [
        ("bad", "t", "u", [], "a", None, *lease),
        ("good", "t", "u", {"graph_id": "chat"}, "a", None, *lease),
    ]
    updated.scalar_one_or_none.return_value = "good"
    session.execute.side_effect = [locked, MagicMock(), updated, MagicMock()]
    with (
        patch("aegra_api.services.lease_reaper.set_thread_status_if_no_active_runs") as reconcile,
        patch.object(routing.streaming_service, "signal_run_error") as error,
        patch.object(routing, "_signal_run_done") as done,
    ):
        result = await LeaseReaper._recover_crashed_runs({"bad": lease, "good": lease})
    assert result == (["good"], [])
    reconcile.assert_awaited_once_with(session, {"t"}, "error", user_id="u")
    assert error.await_args.args[1].startswith("execution_params")
    done.assert_awaited_once_with("bad")
