"""Idempotent double-entry ledger activities for the Money-Transfer Saga workflow."""

from __future__ import annotations

import asyncio
import os
from typing import Any

from chronos_sdk import ApplicationError, ChronosClient, activity


def _make_client() -> ChronosClient:
    try:
        info = activity.info()
        url = info.server_url or os.environ.get("CHRONOS_SERVER_URL", "http://127.0.0.1:8080")
        key = info.api_key or os.environ["CHRONOS_API_KEY"]
    except RuntimeError:
        url = os.environ.get("CHRONOS_SERVER_URL", "http://127.0.0.1:8080")
        key = os.environ["CHRONOS_API_KEY"]
    return ChronosClient(server_url=url, api_key=key)


@activity.defn(name="initiate_transfer")
async def initiate_transfer(payload: dict[str, Any]) -> dict[str, Any]:
    info = activity.info()
    async with _make_client() as client:
        try:
            return await client.initiate_transfer(
                transfer_id=payload["transfer_id"],
                workflow_id=info.workflow_id,
                from_account_id=payload["from_account_id"],
                to_account_id=payload["to_account_id"],
                amount_cents=int(payload["amount_cents"]),
                currency=payload.get("currency", "USD"),
            )
        except Exception as exc:
            msg = str(exc)
            if any(code in msg for code in ("ACCOUNT_NOT_FOUND", "INVALID_AMOUNT", "SAME_ACCOUNT")):
                raise ApplicationError(msg, error_type="InvalidTransferError", non_retryable=True) from exc
            raise


@activity.defn(name="debit_source_account")
async def debit_source_account(payload: dict[str, Any]) -> dict[str, Any]:
    info = activity.info()
    if payload.get("step_delay_ms"):
        await asyncio.sleep(float(payload["step_delay_ms"]) / 1000.0)

    async with _make_client() as client:
        try:
            entry = await client.post_ledger_entry(
                transfer_id=payload["transfer_id"],
                account_id=payload["from_account_id"],
                direction="DEBIT",
                amount_cents=int(payload["amount_cents"]),
                idempotency_key=f"{info.idempotency_key}:debit",
                description=f"Saga debit for transfer {payload['transfer_id']}",
            )
        except Exception as exc:
            if "INSUFFICIENT_FUNDS" in str(exc) or "ACCOUNT_NOT_FOUND" in str(exc):
                raise ApplicationError(str(exc), error_type="InsufficientFundsError", non_retryable=True) from exc
            raise
        await client.update_transfer_status(payload["transfer_id"], "DEBITED")
        return entry


@activity.defn(name="credit_destination_account")
async def credit_destination_account(payload: dict[str, Any]) -> dict[str, Any]:
    info = activity.info()
    if payload.get("step_delay_ms"):
        await asyncio.sleep(float(payload["step_delay_ms"]) / 1000.0)

    # Support deterministic fault injection for Saga compensation & retry tests
    transient_fail_until = int(payload.get("simulate_transient_failures", 0))
    if transient_fail_until > 0 and info.attempt <= transient_fail_until:
        raise ApplicationError(
            f"Simulated transient bank gateway timeout on attempt {info.attempt}",
            error_type="TransientGatewayError",
            non_retryable=False,
        )

    if payload.get("simulate_credit_failure"):
        raise ApplicationError(
            "Destination bank rejected credit (compliance hold)",
            error_type="DestinationRejectedError",
            non_retryable=True,
        )

    async with _make_client() as client:
        entry = await client.post_ledger_entry(
            transfer_id=payload["transfer_id"],
            account_id=payload["to_account_id"],
            direction="CREDIT",
            amount_cents=int(payload["amount_cents"]),
            idempotency_key=f"{info.idempotency_key}:credit",
            description=f"Saga credit for transfer {payload['transfer_id']}",
        )
        await client.update_transfer_status(payload["transfer_id"], "CREDITED")
        return entry


@activity.defn(name="finalize_transfer")
async def finalize_transfer(payload: dict[str, Any]) -> dict[str, Any]:
    if payload.get("simulate_finalize_failure"):
        raise ApplicationError(
            "Settlement clearing house rejected finalization",
            error_type="SettlementRejectedError",
            non_retryable=True,
        )
    async with _make_client() as client:
        return await client.update_transfer_status(payload["transfer_id"], "COMPLETED")


@activity.defn(name="compensate_reverse_credit")
async def compensate_reverse_credit(payload: dict[str, Any]) -> dict[str, Any]:
    info = activity.info()
    async with _make_client() as client:
        await client.update_transfer_status(payload["transfer_id"], "COMPENSATING")
        return await client.post_ledger_entry(
            transfer_id=payload["transfer_id"],
            account_id=payload["to_account_id"],
            direction="DEBIT",
            amount_cents=int(payload["amount_cents"]),
            idempotency_key=f"{info.idempotency_key}:comp-reverse-credit",
            description=f"Saga compensation: reverse credit for transfer {payload['transfer_id']}",
        )


@activity.defn(name="compensate_refund_debit")
async def compensate_refund_debit(payload: dict[str, Any]) -> dict[str, Any]:
    info = activity.info()
    async with _make_client() as client:
        await client.update_transfer_status(payload["transfer_id"], "COMPENSATING")
        return await client.post_ledger_entry(
            transfer_id=payload["transfer_id"],
            account_id=payload["from_account_id"],
            direction="CREDIT",
            amount_cents=int(payload["amount_cents"]),
            idempotency_key=f"{info.idempotency_key}:comp-refund-debit",
            description=f"Saga compensation: refund debit for transfer {payload['transfer_id']}",
        )


@activity.defn(name="mark_transfer_compensated")
async def mark_transfer_compensated(payload: dict[str, Any]) -> dict[str, Any]:
    async with _make_client() as client:
        try:
            return await client.update_transfer_status(
                payload["transfer_id"],
                "COMPENSATED",
                failure_reason=payload.get("reason", "Compensated by Saga"),
            )
        except Exception as exc:
            if "TRANSFER_NOT_FOUND" in str(exc):
                return {"transferId": payload["transfer_id"], "status": "REJECTED_BEFORE_INIT"}
            raise


ALL_LEDGER_ACTIVITIES = [
    initiate_transfer,
    debit_source_account,
    credit_destination_account,
    finalize_transfer,
    compensate_reverse_credit,
    compensate_refund_debit,
    mark_transfer_compensated,
]
