"""Chaos Engineering Test Suite: randomly SIGKILLs workers and the Kotlin server mid-flight
and proves every workflow completes exactly once from the caller's point of view.
"""

from __future__ import annotations

import asyncio
import random
import uuid
import pytest

from chronos_sdk import ChronosClient
from tests.harness import A2AAgentServerProcess, ServerProcess, WorkerProcess, find_free_port


@pytest.mark.asyncio
async def test_chaos_random_worker_and_server_sigkills_guarantee_exactly_once_ledger_and_a2a():
    """
    WHAT IT DOES:
        1. Boots a live Kotlin Chronos server JVM + 2 Ledger Saga worker OS processes + 2 A2A
           orchestrator worker OS processes + 3 separate Remote A2A Protocol Agent HTTP server
           processes (`research-agent`, `risk-compliance-agent`, `reviewer-agent`).
        2. Creates 4 Ledger accounts ($1,000.00 each = $4,000.00 total pool) and launches 12 concurrent
           workflows: 8 Money-Transfer Sagas (including 2 forced-compensation transfers) + 4 A2A
           Multi-Agent workflows invoking remote agents over JSON-RPC 2.0 `tasks/send`.
        3. While workflows are actively mid-flight, a chaos monkey randomly `SIGKILL`s (kill -9)
           worker processes, hard-kills + restarts the remote `research-agent` A2A HTTP server,
           AND hard-kills + restarts the Kotlin workflow server JVM mid-flight.
        4. Awaits completion of all 12 workflows and verifies strict financial & durability invariants.

    EXPECTED / SUCCESS STATE:
        - ALL 12 workflows reach terminal `COMPLETED` status (zero stuck/lost workflows).
        - Every non-failing money transfer completes with status `COMPLETED`; every fault-injected
          transfer cleanly rolls back to `COMPENSATED`.
        - **Exact-once invariant**: Total sum across all 4 accounts equals EXACTLY 400,000 cents
          ($4,000.00) — zero double debits, zero double credits, zero lost cents!
        - Exact per-account final balances match the analytical expected balances to the penny.
        - Every A2A workflow finishes with `approved == True`, `protocol == "A2A/JSON-RPC-2.0"`,
          and exactly 4 deduplicated agent checkpoints despite remote agent `SIGKILL`s.

    FAILED CASE:
        - Any workflow times out or ends in `FAILED`, total money in the ledger drifts from 400,000 cents,
          an account balance disagrees with expected net transfers, or duplicate ledger/A2A entries appear.

    WHAT FAILURE INDICATES:
        - Non-idempotent activity side effects under at-least-once retry, lost Postgres transactions on
          server crash, broken remote A2A retry handling, broken lease timeout reaping (`TimerProcessor`),
          or non-deterministic replay bugs.

    HOW TO REMEDY:
        - Inspect `TimerProcessor.kt` lease expiration reaper, `LedgerService.kt` `idempotency_key` check,
          `demos/a2a_runner/a2a_client.py`, `ChronosClient._request()`, and `replay.py`.
    """
    rng = random.Random(42)
    port = find_free_port()
    suffix = uuid.uuid4().hex[:8]
    ledger_queue = f"chaos-ledger-{suffix}"
    a2a_queue = f"chaos-a2a-{suffix}"

    server = ServerProcess(port=port)
    remote_agents = {
        "research-agent": A2AAgentServerProcess("research-agent", find_free_port()),
        "risk-compliance-agent": A2AAgentServerProcess("risk-compliance-agent", find_free_port()),
        "reviewer-agent": A2AAgentServerProcess("reviewer-agent", find_free_port()),
    }
    a2a_env = {
        "A2A_RESEARCH_AGENT_URL": remote_agents["research-agent"].url,
        "A2A_RISK_AGENT_URL": remote_agents["risk-compliance-agent"].url,
        "A2A_REVIEWER_AGENT_URL": remote_agents["reviewer-agent"].url,
    }
    ledger_workers = [
        WorkerProcess("demos.ledger_saga.worker", server.url, ledger_queue),
        WorkerProcess("demos.ledger_saga.worker", server.url, ledger_queue),
    ]
    a2a_workers = [
        WorkerProcess("demos.a2a_runner.worker", server.url, a2a_queue, extra_env=a2a_env),
        WorkerProcess("demos.a2a_runner.worker", server.url, a2a_queue, extra_env=a2a_env),
    ]

    server.start()
    for agent_proc in remote_agents.values():
        agent_proc.start()
    for w in ledger_workers + a2a_workers:
        w.start()

    try:
        async with ChronosClient(
            server_url=server.url,
            api_key=server.api_key,
            timeout_s=10.0,
            max_transport_retries=15,
        ) as client:
            # Seed 4 accounts with $1,000.00 each (400,000 cents total)
            accounts = [f"chaos-acc-{i}-{suffix}" for i in range(4)]
            initial_balance = 100_000
            expected_balances = {a: initial_balance for a in accounts}
            for acc in accounts:
                await client.create_account(acc, f"Owner-{acc}", initial_balance)

            # Launch 8 Money-Transfer Sagas (6 successful + 2 compensating)
            ledger_wf_ids: list[tuple[str, bool]] = []
            for idx in range(8):
                src = accounts[idx % 4]
                dst = accounts[(idx + 1) % 4]
                amount = 5_000 + (idx * 500)
                should_fail_credit = idx in (3, 7)
                wf_id = f"chaos-tx-wf-{idx}-{suffix}"
                tx_id = f"chaos-tx-{idx}-{suffix}"

                await client.start_workflow(
                    workflow_id=wf_id,
                    workflow_type="MoneyTransferSagaWorkflow",
                    task_queue=ledger_queue,
                    arg={
                        "transfer_id": tx_id,
                        "from_account_id": src,
                        "to_account_id": dst,
                        "amount_cents": amount,
                        "step_delay_ms": 180,
                        "settlement_delay_s": 0.2,
                        "simulate_credit_failure": should_fail_credit,
                    },
                )
                ledger_wf_ids.append((wf_id, should_fail_credit))
                if not should_fail_credit:
                    expected_balances[src] -= amount
                    expected_balances[dst] += amount

            # Launch 4 A2A Multi-Agent workflows
            a2a_wf_ids: list[str] = []
            for idx in range(4):
                wf_id = f"chaos-a2a-wf-{idx}-{suffix}"
                await client.start_workflow(
                    workflow_id=wf_id,
                    workflow_type="DurableMultiAgentWorkflow",
                    task_queue=a2a_queue,
                    arg={
                        "goal": f"Chaos durability audit #{idx}",
                        "specialists": ["research-agent", "risk-compliance-agent"],
                        "step_delay_ms": 200,
                        "review_cooldown_s": 0.15,
                    },
                )
                a2a_wf_ids.append(wf_id)

            # Chaos Injection Phase: SIGKILL random workers + remote A2A agent server + Kotlin server!
            await asyncio.sleep(0.35)
            victim_lw = rng.choice(ledger_workers)
            victim_lw.kill_hard()
            victim_aw = rng.choice(a2a_workers)
            victim_aw.kill_hard()
            # Also hard-kill the separate Remote A2A Research Agent HTTP server mid-flight!
            remote_agents["research-agent"].kill_hard()

            await asyncio.sleep(0.25)
            # Hard-kill Kotlin workflow server mid-flight!
            server.kill_hard()
            await asyncio.sleep(0.3)
            # Restart Kotlin server, remote A2A research agent, and replacement workers
            server.start(wait_ready_s=20.0)
            remote_agents["research-agent"].start(wait_ready_s=10.0)
            victim_lw.start()
            victim_aw.start()

            # Second wave of worker chaos
            await asyncio.sleep(0.45)
            other_lw = [w for w in ledger_workers if w is not victim_lw][0]
            other_lw.kill_hard()
            await asyncio.sleep(0.2)
            other_lw.start()

            # Await ALL 12 workflows and assert exact-once semantics
            for wf_id, should_compensate in ledger_wf_ids:
                res = await client.await_result(wf_id, timeout_s=45.0)
                expected_status = "COMPENSATED" if should_compensate else "COMPLETED"
                assert res["status"] == expected_status, f"{wf_id} expected {expected_status}, got {res}"

            for wf_id in a2a_wf_ids:
                res = await client.await_result(wf_id, timeout_s=45.0)
                assert res["status"] == "COMPLETED"
                assert res["protocol"] == "A2A/JSON-RPC-2.0"
                assert res["approved"] is True
                tasks = await client.list_a2a_tasks(workflow_id=wf_id)
                assert len(tasks) == 4, f"Expected 4 deduplicated A2A tasks for {wf_id}, found {len(tasks)}"

            # Verify strict financial conservation & exact per-account balances
            total_cents = 0
            for acc in accounts:
                actual = (await client.get_account(acc))["balanceCents"]
                total_cents += actual
                assert actual == expected_balances[acc], (
                    f"Account {acc} balance mismatch! Expected {expected_balances[acc]}, got {actual}"
                )
            assert total_cents == initial_balance * len(accounts), (
                f"Conservation violated! Expected {initial_balance * len(accounts)}, got {total_cents}"
            )
    finally:
        for w in ledger_workers + a2a_workers:
            w.stop()
        for agent_proc in remote_agents.values():
            agent_proc.stop()
        server.stop()
