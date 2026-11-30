"""End-to-end integration tests for the Ledger Money-Transfer Saga and A2A Multi-Agent demos."""

from __future__ import annotations

import asyncio
import uuid
import pytest

import httpx
from chronos_sdk import ChronosClient, Worker
from demos.a2a_runner.activities import ALL_A2A_ACTIVITIES
from demos.a2a_runner.workflows import DurableMultiAgentWorkflow
from demos.ledger_saga.activities import ALL_LEDGER_ACTIVITIES
from demos.ledger_saga.workflows import MoneyTransferSagaWorkflow
from tests.harness import A2AAgentServerProcess, ServerProcess, find_free_port


@pytest.fixture(scope="module")
def live_server():
    port = find_free_port()
    srv = ServerProcess(port=port)
    srv.start()
    yield srv
    srv.stop()


@pytest.fixture(scope="module")
def remote_a2a_agents():
    """Spawns 3 independent remote A2A protocol agent HTTP server processes on distinct ports."""
    agents = {
        "research-agent": A2AAgentServerProcess("research-agent", find_free_port()),
        "risk-compliance-agent": A2AAgentServerProcess("risk-compliance-agent", find_free_port()),
        "reviewer-agent": A2AAgentServerProcess("reviewer-agent", find_free_port()),
    }
    for proc in agents.values():
        proc.start()
    yield agents
    for proc in agents.values():
        proc.stop()


@pytest.mark.asyncio
async def test_ledger_money_transfer_saga_happy_path_and_durable_timer(live_server: ServerProcess):
    """
    WHAT IT DOES:
        Starts an end-to-end `MoneyTransferSagaWorkflow` transferring $45.00 from Alice ($200.00)
        to Bob ($100.00) with a 0.25s durable settlement timer and 1 transient gateway failure
        that must automatically recover via retry policy.

    EXPECTED / SUCCESS STATE:
        - Workflow finishes with `status == "COMPLETED"`.
        - Alice's final balance is exactly 15,500 cents ($155.00).
        - Bob's final balance is exactly 14,500 cents ($145.00).
        - Total system funds remain strictly conserved at 30,000 cents ($300.00).
        - Ledger transfer record status is `COMPLETED` with exactly 2 double-entry rows (DEBIT + CREDIT).

    FAILED CASE:
        - Transfer fails instead of retrying transient error, balances do not equal 15500/14500,
          duplicate ledger entries exist, or workflow times out waiting for the durable timer.

    WHAT FAILURE INDICATES:
        - Broken activity retry loop, missing idempotency key deduplication, or TimerProcessor not
          firing due timers.

    HOW TO REMEDY:
        - Inspect Kotlin server logs, verify `TimerProcessor` is started in `Application.kt`, and
          verify `RetryPolicy` in `demos/ledger_saga/workflows.py`.
    """
    suffix = uuid.uuid4().hex[:8]
    queue = f"ledger-e2e-{suffix}"
    acc_alice = f"alice-{suffix}"
    acc_bob = f"bob-{suffix}"
    tx_id = f"tx-ok-{suffix}"

    async with ChronosClient(server_url=live_server.url, api_key=live_server.api_key) as client:
        await client.create_account(acc_alice, "Alice", 20_000)
        await client.create_account(acc_bob, "Bob", 10_000)

        worker = Worker(
            client,
            task_queue=queue,
            workflows=[MoneyTransferSagaWorkflow],
            activities=ALL_LEDGER_ACTIVITIES,
            workflow_pollers=2,
            activity_pollers=4,
            poll_timeout_ms=500,
        )
        worker_task = asyncio.create_task(worker.run())
        try:
            wf_id = f"wf-transfer-ok-{suffix}"
            await client.start_workflow(
                workflow_id=wf_id,
                workflow_type="MoneyTransferSagaWorkflow",
                task_queue=queue,
                arg={
                    "transfer_id": tx_id,
                    "from_account_id": acc_alice,
                    "to_account_id": acc_bob,
                    "amount_cents": 4_500,
                    "settlement_delay_s": 0.25,
                    "simulate_transient_failures": 1,
                },
            )
            result = await client.await_result(wf_id, timeout_s=25.0)
            assert result["status"] == "COMPLETED"

            alice = await client.get_account(acc_alice)
            bob = await client.get_account(acc_bob)
            assert alice["balanceCents"] == 15_500
            assert bob["balanceCents"] == 14_500
            assert alice["balanceCents"] + bob["balanceCents"] == 30_000

            entries = await client.list_ledger_entries(tx_id)
            assert len(entries) == 2
        finally:
            worker.stop()
            worker_task.cancel()
            await asyncio.gather(worker_task, return_exceptions=True)


@pytest.mark.asyncio
async def test_ledger_money_transfer_saga_compensates_on_destination_rejection(live_server: ServerProcess):
    """
    WHAT IT DOES:
        Executes a `MoneyTransferSagaWorkflow` where `debit_source_account` succeeds (deducting $60.00
        from Alice), then `credit_destination_account` fails with a non-retryable `DestinationRejectedError`.

    EXPECTED / SUCCESS STATE:
        - Workflow catches `ActivityError` and runs Saga compensation (`compensate_refund_debit`).
        - Workflow finishes cleanly with `result["status"] == "COMPENSATED"` and `compensations_executed == 1`.
        - Alice's balance returns to the exact starting amount (20,000 cents) and Bob remains at 10,000 cents.
        - Transfer row is marked `COMPENSATED` in Postgres.

    FAILED CASE:
        - Alice's money remains missing (14,000 cents), workflow crashes in `FAILED` state without
          running compensation, or transfer remains stuck in `DEBITED`.

    WHAT FAILURE INDICATES:
        - Broken `Saga.compensate()` rollback, non-retryable error misclassified, or ActivityError not
          re-raised during deterministic replay.

    HOW TO REMEDY:
        - Check `sdk/python/chronos_sdk/saga.py`, `replay.py` `ACTIVITY_TASK_FAILED` handling, and
          `demos/ledger_saga/workflows.py`.
    """
    suffix = uuid.uuid4().hex[:8]
    queue = f"ledger-comp-{suffix}"
    acc_alice = f"alice-c-{suffix}"
    acc_bob = f"bob-c-{suffix}"
    tx_id = f"tx-comp-{suffix}"

    async with ChronosClient(server_url=live_server.url, api_key=live_server.api_key) as client:
        await client.create_account(acc_alice, "Alice", 20_000)
        await client.create_account(acc_bob, "Bob", 10_000)

        worker = Worker(
            client,
            task_queue=queue,
            workflows=[MoneyTransferSagaWorkflow],
            activities=ALL_LEDGER_ACTIVITIES,
            workflow_pollers=2,
            activity_pollers=4,
            poll_timeout_ms=500,
        )
        worker_task = asyncio.create_task(worker.run())
        try:
            wf_id = f"wf-transfer-comp-{suffix}"
            await client.start_workflow(
                workflow_id=wf_id,
                workflow_type="MoneyTransferSagaWorkflow",
                task_queue=queue,
                arg={
                    "transfer_id": tx_id,
                    "from_account_id": acc_alice,
                    "to_account_id": acc_bob,
                    "amount_cents": 6_000,
                    "simulate_credit_failure": True,
                },
            )
            result = await client.await_result(wf_id, timeout_s=25.0)
            assert result["status"] == "COMPENSATED"
            assert result["compensations_executed"] == 1

            alice = await client.get_account(acc_alice)
            bob = await client.get_account(acc_bob)
            assert alice["balanceCents"] == 20_000
            assert bob["balanceCents"] == 10_000

            transfer = await client.get_transfer(tx_id)
            assert transfer["status"] == "COMPENSATED"
        finally:
            worker.stop()
            worker_task.cancel()
            await asyncio.gather(worker_task, return_exceptions=True)


@pytest.mark.asyncio
async def test_ledger_saga_rejects_missing_account_cleanly_without_404_transfer_error(live_server: ServerProcess):
    """
    WHAT IT DOES:
        Starts a `MoneyTransferSagaWorkflow` referencing a non-existent `to_account_id`.

    EXPECTED / SUCCESS STATE:
        - `initiate_transfer` fails fast with non-retryable `InvalidTransferError`.
        - Workflow does NOT call `mark_transfer_compensated` on a non-existent transfer row and
          finishes cleanly with `result["status"] == "REJECTED"` and `compensations_executed == 0`.

    FAILED CASE:
        - Workflow crashes in `FAILED` state with `[404] TRANSFER_NOT_FOUND` or retries 6 times.

    WHAT FAILURE INDICATES:
        - Missing `transfer_initiated` guard in `demos/ledger_saga/workflows.py` or missing
          non-retryable `ACCOUNT_NOT_FOUND` mapping in `initiate_transfer`.

    HOW TO REMEDY:
        - Check `demos/ledger_saga/workflows.py` (`transfer_initiated`) and `activities.py`.
    """
    suffix = uuid.uuid4().hex[:8]
    queue = f"ledger-rej-{suffix}"
    acc_alice = f"alice-r-{suffix}"

    async with ChronosClient(server_url=live_server.url, api_key=live_server.api_key) as client:
        await client.create_account(acc_alice, "Alice", 20_000)

        worker = Worker(
            client,
            task_queue=queue,
            workflows=[MoneyTransferSagaWorkflow],
            activities=ALL_LEDGER_ACTIVITIES,
            workflow_pollers=2,
            activity_pollers=4,
            poll_timeout_ms=500,
        )
        worker_task = asyncio.create_task(worker.run())
        try:
            wf_id = f"wf-transfer-rej-{suffix}"
            await client.start_workflow(
                workflow_id=wf_id,
                workflow_type="MoneyTransferSagaWorkflow",
                task_queue=queue,
                arg={
                    "transfer_id": f"tx-rej-{suffix}",
                    "from_account_id": acc_alice,
                    "to_account_id": f"does-not-exist-{suffix}",
                    "amount_cents": 1_000,
                },
            )
            result = await client.await_result(wf_id, timeout_s=15.0)
            assert result["status"] == "REJECTED"
            assert result["compensations_executed"] == 0
            assert "ACCOUNT_NOT_FOUND" in result["reason"]
        finally:
            worker.stop()
            worker_task.cancel()
            await asyncio.gather(worker_task, return_exceptions=True)


@pytest.mark.asyncio
async def test_a2a_durable_multi_agent_runner_parallel_fanout_and_retry(
    live_server: ServerProcess,
    remote_a2a_agents: dict[str, A2AAgentServerProcess],
):
    """
    WHAT IT DOES:
        1. Verifies all 3 separate remote A2A agent OS processes serve valid Agent Cards at
           `GET /.well-known/agent.json`.
        2. Executes `DurableMultiAgentWorkflow`: Planner discovers remote Agent Cards over HTTP
           -> parallel JSON-RPC 2.0 `tasks/send` calls to separate `research-agent` & `risk-compliance-agent`
           HTTP servers (with 1 simulated HTTP 503 transient rate-limit on `research-agent`)
           -> 0.15s cooldown timer -> JSON-RPC 2.0 `tasks/send` to separate `reviewer-agent` server.

    EXPECTED / SUCCESS STATE:
        - Each remote agent server exposes `GET /.well-known/agent.json` with matching `name` & `skills`.
        - Workflow finishes with `status == "COMPLETED"`, `protocol == "A2A/JSON-RPC-2.0"`, and `approved is True`.
        - Both remote specialist agents execute in parallel over HTTP and produce verified evidence hashes.
        - Postgres `a2a_tasks` table contains exactly 4 durable checkpoints (planner, research, risk, reviewer)
          with zero duplicates despite the remote HTTP 503 retry.

    FAILED CASE:
        - AgentCard discovery fails, JSON-RPC 2.0 call fails on transient 503 without retrying,
          missing specialist artifact, duplicate checkpoint rows, or parallel fan-out stalls.

    WHAT FAILURE INDICATES:
        - Broken `/.well-known/agent.json` server, broken JSON-RPC 2.0 `tasks/send` serialization/retry,
          `asyncio.gather()` replay bug, or broken A2A idempotency key deduplication.

    HOW TO REMEDY:
        - Check `demos/a2a_runner/agent_server.py`, `a2a_client.py`, `activities.py`, and
          `server/src/main/kotlin/com/chronos/a2a/A2AService.kt`.
    """
    # Verify independent AgentCard discovery on all 3 separate remote agent servers
    for expected_name, proc in remote_a2a_agents.items():
        card_resp = httpx.get(f"{proc.url}/.well-known/agent.json", timeout=5.0)
        assert card_resp.status_code == 200
        card = card_resp.json()
        assert card["name"] == expected_name
        assert len(card["skills"]) >= 1

    endpoints = {name: proc.url for name, proc in remote_a2a_agents.items()}
    suffix = uuid.uuid4().hex[:8]
    queue = f"a2a-e2e-{suffix}"
    wf_id = f"wf-a2a-{suffix}"

    async with ChronosClient(server_url=live_server.url, api_key=live_server.api_key) as client:
        worker = Worker(
            client,
            task_queue=queue,
            workflows=[DurableMultiAgentWorkflow],
            activities=ALL_A2A_ACTIVITIES,
            workflow_pollers=2,
            activity_pollers=4,
            poll_timeout_ms=500,
        )
        worker_task = asyncio.create_task(worker.run())
        try:
            await client.start_workflow(
                workflow_id=wf_id,
                workflow_type="DurableMultiAgentWorkflow",
                task_queue=queue,
                arg={
                    "goal": "Design multi-region active-active ledger settlement",
                    "specialists": ["research-agent", "risk-compliance-agent"],
                    "agent_endpoints": endpoints,
                    "step_delay_ms": 120,
                    "simulate_transient_failures": 1,
                    "review_cooldown_s": 0.15,
                },
            )
            result = await client.await_result(wf_id, timeout_s=25.0)
            assert result["status"] == "COMPLETED"
            assert result["protocol"] == "A2A/JSON-RPC-2.0"
            assert result["approved"] is True
            assert set(result["agents_executed"]) == {"research-agent", "risk-compliance-agent"}
            assert set(result["discovered_agents"].keys()) == {
                "research-agent",
                "risk-compliance-agent",
                "reviewer-agent",
            }

            tasks = await client.list_a2a_tasks(workflow_id=wf_id)
            assert len(tasks) == 4
            assert {t["agentName"] for t in tasks} == {
                "planner-agent",
                "research-agent",
                "risk-compliance-agent",
                "reviewer-agent",
            }
        finally:
            worker.stop()
            worker_task.cancel()
            await asyncio.gather(worker_task, return_exceptions=True)
