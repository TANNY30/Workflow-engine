"""Unit tests for the Chronos Python SDK deterministic replay engine, Saga rollback, and fan-out."""

from __future__ import annotations

import asyncio
import pytest

from chronos_sdk import (
    ActivityError,
    NonDeterminismError,
    RetryPolicy,
    Saga,
    replay_workflow,
    workflow,
)


@workflow.defn
class SampleOrderWorkflow:
    @workflow.run
    async def run(self, order: dict) -> dict:
        trace_id = workflow.uuid4()
        started_ts = workflow.now()
        charge = await workflow.execute_activity("charge_payment", {"amount": order["amount"]})
        await workflow.sleep(1.5, timer_id="settlement-wait")
        ship = await workflow.execute_activity("ship_order", {"charge_id": charge["id"]})
        return {
            "trace_id": trace_id,
            "started_ts": started_ts,
            "settled_ts": workflow.now(),
            "tracking": ship["tracking"],
        }


@workflow.defn
class ParallelFanOutWorkflow:
    @workflow.run
    async def run(self, data: dict) -> dict:
        res_a, res_b = await asyncio.gather(
            workflow.execute_activity("agent_research", {"q": data["q"]}),
            workflow.execute_activity("agent_risk", {"q": data["q"]}),
        )
        return {"research": res_a, "risk": res_b}


@workflow.defn
class SagaCompensatingWorkflow:
    @workflow.run
    async def run(self, data: dict) -> dict:
        saga = Saga()
        try:
            await workflow.execute_activity("step_debit", {"amt": data["amt"]})
            saga.add_compensation("comp_refund_debit", {"amt": data["amt"]})

            await workflow.execute_activity("step_credit", {"amt": data["amt"]})
            saga.add_compensation("comp_reverse_credit", {"amt": data["amt"]})

            await workflow.execute_activity("step_finalize", {"amt": data["amt"]})
            return {"status": "COMPLETED"}
        except ActivityError as err:
            await saga.compensate()
            return {"status": "COMPENSATED", "reason": str(err)}


def test_deterministic_replay_reconstructs_state_without_reexecuting_past_steps():
    """
    WHAT IT DOES:
        Replays a multi-step workflow (`charge_payment` -> `sleep(1.5s)` -> `ship_order`) across
        three progressive history snapshots, simulating a worker crash and restart between every step.

    EXPECTED / SUCCESS STATE:
        - Snapshot 1 (only STARTED): emits exactly 1 `SCHEDULE_ACTIVITY_TASK` for `charge_payment`.
        - Snapshot 2 (`charge_payment` completed): replays past `charge_payment` without re-scheduling it,
          and emits `START_TIMER` (1500ms).
        - Snapshot 3 (timer fired + `ship_order` completed): returns `COMPLETED` with deterministic
          `uuid4()` and `now()` values that match identically on repeated replays.

    FAILED CASE:
        - Re-scheduling an already-completed activity, failing to suspend at an unfinished step, or
          producing different `uuid4()` / `now()` values on replay.

    WHAT FAILURE INDICATES:
        - Broken decision cursor advancement in `_WorkflowReplayContext` or reliance on wall-clock
          time / random UUIDs instead of history-derived values.

    HOW TO REMEDY:
        - Inspect `sdk/python/chronos_sdk/replay.py` decision cursor matching and deterministic
          `now()` / `uuid4()` helpers.
    """
    h1 = [
        {
            "eventId": 1,
            "eventType": "WORKFLOW_EXECUTION_STARTED",
            "payload": {"workflowType": "SampleOrderWorkflow", "input": {"amount": 500}, "startedAtEpochMs": 1700000000000},
        }
    ]
    out1 = replay_workflow(SampleOrderWorkflow, workflow_id="wf-1", run_id="run-1", history=h1)
    assert not out1.completed
    assert len(out1.commands) == 1
    assert out1.commands[0]["commandType"] == "SCHEDULE_ACTIVITY_TASK"
    assert out1.commands[0]["activityType"] == "charge_payment"

    h2 = h1 + [
        {"eventId": 2, "eventType": "ACTIVITY_TASK_SCHEDULED", "payload": {"activityType": "charge_payment", "activityId": "act-1"}},
        {"eventId": 3, "eventType": "ACTIVITY_TASK_COMPLETED", "payload": {"scheduledEventId": 2, "result": {"id": "ch_123"}}},
    ]
    out2 = replay_workflow(SampleOrderWorkflow, workflow_id="wf-1", run_id="run-1", history=h2)
    assert not out2.completed
    assert len(out2.commands) == 1
    assert out2.commands[0]["commandType"] == "START_TIMER"
    assert out2.commands[0]["durationMs"] == 1500

    h3 = h2 + [
        {"eventId": 4, "eventType": "TIMER_STARTED", "payload": {"timerId": "settlement-wait", "durationMs": 1500}},
        {"eventId": 5, "eventType": "TIMER_FIRED", "payload": {"startedEventId": 4, "firedAtEpochMs": 1700000001500}},
        {"eventId": 6, "eventType": "ACTIVITY_TASK_SCHEDULED", "payload": {"activityType": "ship_order", "activityId": "act-3"}},
        {"eventId": 7, "eventType": "ACTIVITY_TASK_COMPLETED", "payload": {"scheduledEventId": 6, "result": {"tracking": "TRK-9"}}},
    ]
    out3a = replay_workflow(SampleOrderWorkflow, workflow_id="wf-1", run_id="run-1", history=h3)
    out3b = replay_workflow(SampleOrderWorkflow, workflow_id="wf-1", run_id="run-1", history=h3)
    assert out3a.completed
    assert out3a.result == out3b.result
    assert out3a.result["tracking"] == "TRK-9"
    assert out3a.result["started_ts"] == 1700000000.0
    assert out3a.result["settled_ts"] == 1700000001.5


def test_nondeterminism_error_detected_when_code_diverges_from_history():
    """
    WHAT IT DOES:
        Feeds a recorded event history where decision #1 was `ACTIVITY_TASK_SCHEDULED(different_activity)`
        into `SampleOrderWorkflow` (which expects `charge_payment` as decision #1).

    EXPECTED / SUCCESS STATE:
        - `replay_workflow()` raises `NonDeterminismError` identifying the mismatch between history
          and current workflow code.

    FAILED CASE:
        - Replay silently accepts the wrong activity result or succeeds without raising `NonDeterminismError`.

    WHAT FAILURE INDICATES:
        - Missing history-vs-command validation during replay, which in production can corrupt state
          after incompatible workflow deployments.

    HOW TO REMEDY:
        - Verify eventType and activityType assertions in `_WorkflowReplayContext.execute_activity()`
          in `sdk/python/chronos_sdk/replay.py`.
    """
    corrupted_history = [
        {"eventId": 1, "eventType": "WORKFLOW_EXECUTION_STARTED", "payload": {"input": {"amount": 100}}},
        {"eventId": 2, "eventType": "ACTIVITY_TASK_SCHEDULED", "payload": {"activityType": "unexpected_activity"}},
    ]
    with pytest.raises(NonDeterminismError) as exc_info:
        replay_workflow(SampleOrderWorkflow, workflow_id="wf-nd", run_id="run-nd", history=corrupted_history)
    assert "unexpected_activity" in str(exc_info.value)


def test_parallel_fan_out_gather_schedules_both_activities_and_replays_cleanly():
    """
    WHAT IT DOES:
        Replays `ParallelFanOutWorkflow` using `asyncio.gather()` to schedule two activities
        concurrently (`agent_research` and `agent_risk`), then verifies partial completion suspends
        until both finish, and full completion returns both results.

    EXPECTED / SUCCESS STATE:
        - Initial replay emits BOTH `SCHEDULE_ACTIVITY_TASK` commands in a single workflow task.
        - Partial history (only `agent_research` done) emits 0 new commands and stays suspended.
        - Complete history (both done) finishes with both results aggregated.

    FAILED CASE:
        - Only one activity scheduled on initial pass, premature completion before both finish, or
          event-loop deadlock during `asyncio.gather()`.

    WHAT FAILURE INDICATES:
        - Deterministic micro-task pump stopped before draining sibling tasks created by `asyncio.gather()`.

    HOW TO REMEDY:
        - Check the `while loop._ready:` drain loop in `sdk/python/chronos_sdk/replay.py`.
    """
    h0 = [{"eventId": 1, "eventType": "WORKFLOW_EXECUTION_STARTED", "payload": {"input": {"q": "AI"}}}]
    out0 = replay_workflow(ParallelFanOutWorkflow, workflow_id="wf-par", run_id="run-par", history=h0)
    assert not out0.completed
    assert [c["activityType"] for c in out0.commands] == ["agent_research", "agent_risk"]

    h_partial = h0 + [
        {"eventId": 2, "eventType": "ACTIVITY_TASK_SCHEDULED", "payload": {"activityType": "agent_research", "activityId": "act-1"}},
        {"eventId": 3, "eventType": "ACTIVITY_TASK_SCHEDULED", "payload": {"activityType": "agent_risk", "activityId": "act-2"}},
        {"eventId": 4, "eventType": "ACTIVITY_TASK_COMPLETED", "payload": {"scheduledEventId": 2, "result": "ok-r"}},
    ]
    out_partial = replay_workflow(ParallelFanOutWorkflow, workflow_id="wf-par", run_id="run-par", history=h_partial)
    assert not out_partial.completed
    assert out_partial.commands == []

    h_full = h_partial + [
        {"eventId": 5, "eventType": "ACTIVITY_TASK_COMPLETED", "payload": {"scheduledEventId": 3, "result": "ok-risk"}},
    ]
    out_full = replay_workflow(ParallelFanOutWorkflow, workflow_id="wf-par", run_id="run-par", history=h_full)
    assert out_full.completed
    assert out_full.result == {"research": "ok-r", "risk": "ok-risk"}


def test_saga_executes_compensations_in_strict_lifo_order():
    """
    WHAT IT DOES:
        Simulates a 3-step Saga where `step_debit` and `step_credit` succeed, then `step_finalize`
        permanently fails (`ACTIVITY_TASK_FAILED`). Steps through the compensation replay.

    EXPECTED / SUCCESS STATE:
        - First compensation scheduled is `comp_reverse_credit` (LIFO — reverse of registration order).
        - After `comp_reverse_credit` completes, `comp_refund_debit` is scheduled next.
        - After both compensations complete, workflow finishes with `{"status": "COMPENSATED", ...}`.

    FAILED CASE:
        - Compensations run in FIFO order, any compensation is skipped, or workflow crashes unhandled.

    WHAT FAILURE INDICATES:
        - Bug in `Saga.compensate()` ordering or exception propagation of `ActivityError` during replay.

    HOW TO REMEDY:
        - Inspect `sdk/python/chronos_sdk/saga.py` (`reversed(self._compensations)`).
    """
    h_fail = [
        {"eventId": 1, "eventType": "WORKFLOW_EXECUTION_STARTED", "payload": {"input": {"amt": 500}}},
        {"eventId": 2, "eventType": "ACTIVITY_TASK_SCHEDULED", "payload": {"activityType": "step_debit"}},
        {"eventId": 3, "eventType": "ACTIVITY_TASK_COMPLETED", "payload": {"scheduledEventId": 2, "result": {}}},
        {"eventId": 4, "eventType": "ACTIVITY_TASK_SCHEDULED", "payload": {"activityType": "step_credit"}},
        {"eventId": 5, "eventType": "ACTIVITY_TASK_COMPLETED", "payload": {"scheduledEventId": 4, "result": {}}},
        {"eventId": 6, "eventType": "ACTIVITY_TASK_SCHEDULED", "payload": {"activityType": "step_finalize"}},
        {
            "eventId": 7,
            "eventType": "ACTIVITY_TASK_FAILED",
            "payload": {"scheduledEventId": 6, "errorType": "SettlementRejected", "errorMessage": "Bank rejected"},
        },
    ]
    out_c1 = replay_workflow(SagaCompensatingWorkflow, workflow_id="wf-saga", run_id="run-saga", history=h_fail)
    assert not out_c1.completed
    assert out_c1.commands[0]["activityType"] == "comp_reverse_credit"

    h_c2 = h_fail + [
        {"eventId": 8, "eventType": "ACTIVITY_TASK_SCHEDULED", "payload": {"activityType": "comp_reverse_credit"}},
        {"eventId": 9, "eventType": "ACTIVITY_TASK_COMPLETED", "payload": {"scheduledEventId": 8, "result": {}}},
    ]
    out_c2 = replay_workflow(SagaCompensatingWorkflow, workflow_id="wf-saga", run_id="run-saga", history=h_c2)
    assert not out_c2.completed
    assert out_c2.commands[0]["activityType"] == "comp_refund_debit"

    h_done = h_c2 + [
        {"eventId": 10, "eventType": "ACTIVITY_TASK_SCHEDULED", "payload": {"activityType": "comp_refund_debit"}},
        {"eventId": 11, "eventType": "ACTIVITY_TASK_COMPLETED", "payload": {"scheduledEventId": 10, "result": {}}},
    ]
    out_done = replay_workflow(SagaCompensatingWorkflow, workflow_id="wf-saga", run_id="run-saga", history=h_done)
    assert out_done.completed
    assert out_done.result["status"] == "COMPENSATED"
