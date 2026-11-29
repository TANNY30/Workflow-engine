"""Durable Money-Transfer Saga workflow with LIFO compensations and durable settlement timers."""

from __future__ import annotations

from typing import Any

from chronos_sdk import ActivityError, RetryPolicy, Saga, workflow


@workflow.defn(name="MoneyTransferSagaWorkflow")
class MoneyTransferSagaWorkflow:
    @workflow.run
    async def run(self, transfer: dict[str, Any]) -> dict[str, Any]:
        saga = Saga()
        transfer_id = transfer["transfer_id"]
        trace_id = workflow.uuid4()

        retry = RetryPolicy(
            initial_interval_ms=100,
            backoff_coefficient=2.0,
            max_interval_ms=2_000,
            max_attempts=6,
            non_retryable_error_types=(
                "InvalidTransferError",
                "InsufficientFundsError",
                "DestinationRejectedError",
                "SettlementRejectedError",
            ),
        )

        transfer_initiated = False
        try:
            await workflow.execute_activity(
                "initiate_transfer",
                transfer,
                start_to_close_timeout_s=10.0,
                retry_policy=retry,
            )
            transfer_initiated = True

            # Step 1: Debit source account (idempotent)
            debit_entry = await workflow.execute_activity(
                "debit_source_account",
                transfer,
                start_to_close_timeout_s=10.0,
                retry_policy=retry,
            )
            saga.add_compensation("compensate_refund_debit", transfer)

            # Optional durable settlement delay (survives server/worker restarts)
            settlement_delay_s = float(transfer.get("settlement_delay_s", 0.0))
            if settlement_delay_s > 0.0:
                await workflow.sleep(settlement_delay_s, timer_id=f"settle-{transfer_id}")

            # Step 2: Credit destination account (idempotent)
            credit_entry = await workflow.execute_activity(
                "credit_destination_account",
                transfer,
                start_to_close_timeout_s=10.0,
                retry_policy=retry,
            )
            saga.add_compensation("compensate_reverse_credit", transfer)

            # Step 3: Finalize transfer
            finalized = await workflow.execute_activity(
                "finalize_transfer",
                transfer,
                start_to_close_timeout_s=10.0,
                retry_policy=retry,
            )

            return {
                "transfer_id": transfer_id,
                "trace_id": trace_id,
                "status": "COMPLETED",
                "debit_entry_id": debit_entry["entryId"],
                "credit_entry_id": credit_entry["entryId"],
                "transfer_status": finalized["status"],
            }

        except ActivityError as err:
            comp_results = await saga.compensate()
            if transfer_initiated:
                await workflow.execute_activity(
                    "mark_transfer_compensated",
                    {"transfer_id": transfer_id, "reason": f"{err.error_type}: {err}"},
                    start_to_close_timeout_s=10.0,
                    retry_policy=RetryPolicy(initial_interval_ms=100, max_attempts=10),
                )
            return {
                "transfer_id": transfer_id,
                "trace_id": trace_id,
                "status": "COMPENSATED" if transfer_initiated else "REJECTED",
                "reason": str(err),
                "compensations_executed": len(comp_results),
            }
