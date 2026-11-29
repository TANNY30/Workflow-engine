package com.chronos.ledger

import com.chronos.db.DatabaseFactory
import com.chronos.engine.ChronosDomainException
import com.chronos.model.*
import java.util.UUID

/**
 * Transactional double-entry Postgres ledger designed for at-least-once workflow activities.
 * Every debit/credit mutation requires a deterministic `idempotencyKey`; duplicate calls return
 * the previously committed entry without mutating the account balance a second time.
 */
class LedgerService(private val db: DatabaseFactory) {

    fun createOrGetAccount(req: CreateAccountRequest): AccountDTO {
        if (req.accountId.isBlank() || req.ownerName.isBlank()) {
            throw ChronosDomainException("INVALID_ARGUMENT", "accountId and ownerName are required", 400)
        }
        if (req.initialBalanceCents < 0) {
            throw ChronosDomainException("INVALID_ARGUMENT", "initialBalanceCents must be >= 0", 400)
        }
        return db.inTransaction { conn ->
            conn.prepareStatement(
                """
                INSERT INTO ledger_accounts (account_id, owner_name, currency, balance_cents)
                VALUES (?, ?, ?, ?)
                ON CONFLICT (account_id) DO NOTHING
                """.trimIndent()
            ).use { ps ->
                ps.setString(1, req.accountId)
                ps.setString(2, req.ownerName)
                ps.setString(3, req.currency.uppercase())
                ps.setLong(4, req.initialBalanceCents)
                ps.executeUpdate()
            }
            getAccountTx(conn, req.accountId)
        }
    }

    fun getAccount(accountId: String): AccountDTO = db.inTransaction { getAccountTx(it, accountId) }

    fun listAccounts(): List<AccountDTO> = db.inTransaction { conn ->
        conn.prepareStatement("SELECT * FROM ledger_accounts ORDER BY account_id ASC").use { ps ->
            ps.executeQuery().use { rs ->
                val list = mutableListOf<AccountDTO>()
                while (rs.next()) {
                    list.add(
                        AccountDTO(
                            accountId = rs.getString("account_id"),
                            ownerName = rs.getString("owner_name"),
                            currency = rs.getString("currency"),
                            balanceCents = rs.getLong("balance_cents"),
                            version = rs.getLong("version"),
                            updatedAt = rs.getTimestamp("updated_at").toInstant().toString()
                        )
                    )
                }
                list
            }
        }
    }

    fun initiateTransfer(req: InitiateTransferRequest): LedgerTransferDTO {
        if (req.amountCents <= 0) {
            throw ChronosDomainException("INVALID_AMOUNT", "amountCents must be > 0", 400)
        }
        if (req.fromAccountId == req.toAccountId) {
            throw ChronosDomainException("SAME_ACCOUNT", "fromAccountId and toAccountId must differ", 400)
        }
        return db.inTransaction { conn ->
            // Ensure both accounts exist
            getAccountTx(conn, req.fromAccountId)
            getAccountTx(conn, req.toAccountId)

            conn.prepareStatement(
                """
                INSERT INTO ledger_transfers (
                    transfer_id, workflow_id, from_account_id, to_account_id, amount_cents, currency, status
                ) VALUES (?, ?, ?, ?, ?, ?, 'INITIATED')
                ON CONFLICT (transfer_id) DO NOTHING
                """.trimIndent()
            ).use { ps ->
                ps.setString(1, req.transferId)
                ps.setString(2, req.workflowId)
                ps.setString(3, req.fromAccountId)
                ps.setString(4, req.toAccountId)
                ps.setLong(5, req.amountCents)
                ps.setString(6, req.currency.uppercase())
                ps.executeUpdate()
            }
            getTransferTx(conn, req.transferId)
        }
    }

    fun postEntry(req: PostLedgerEntryRequest): LedgerEntryDTO {
        val dir = req.direction.uppercase()
        if (dir != "DEBIT" && dir != "CREDIT") {
            throw ChronosDomainException("INVALID_DIRECTION", "direction must be DEBIT or CREDIT", 400)
        }
        if (req.amountCents <= 0) {
            throw ChronosDomainException("INVALID_AMOUNT", "amountCents must be > 0", 400)
        }
        if (req.idempotencyKey.isBlank()) {
            throw ChronosDomainException("INVALID_ARGUMENT", "idempotencyKey is required", 400)
        }

        return db.inTransaction { conn ->
            // Lock account row first to serialize concurrent debits/credits on this account
            val currentBalance = conn.prepareStatement(
                "SELECT balance_cents FROM ledger_accounts WHERE account_id = ? FOR UPDATE"
            ).use { ps ->
                ps.setString(1, req.accountId)
                ps.executeQuery().use { rs ->
                    if (!rs.next()) {
                        throw ChronosDomainException("ACCOUNT_NOT_FOUND", "Account '${req.accountId}' not found", 404)
                    }
                    rs.getLong("balance_cents")
                }
            }

            // Idempotency check BEFORE mutating balance!
            conn.prepareStatement(
                """
                SELECT entry_id, transfer_id, account_id, direction, amount_cents, idempotency_key, description, created_at
                FROM ledger_entries WHERE idempotency_key = ?
                """.trimIndent()
            ).use { ps ->
                ps.setString(1, req.idempotencyKey)
                ps.executeQuery().use { rs ->
                    if (rs.next()) {
                        return@inTransaction LedgerEntryDTO(
                            entryId = rs.getObject("entry_id").toString(),
                            transferId = rs.getString("transfer_id"),
                            accountId = rs.getString("account_id"),
                            direction = rs.getString("direction"),
                            amountCents = rs.getLong("amount_cents"),
                            idempotencyKey = rs.getString("idempotency_key"),
                            description = rs.getString("description"),
                            alreadyExisted = true,
                            newBalanceCents = currentBalance,
                            createdAt = rs.getTimestamp("created_at").toInstant().toString()
                        )
                    }
                }
            }

            val newBalance = if (dir == "DEBIT") {
                if (currentBalance < req.amountCents) {
                    throw ChronosDomainException(
                        "INSUFFICIENT_FUNDS",
                        "Account '${req.accountId}' has balance $currentBalance < debit ${req.amountCents}",
                        422
                    )
                }
                currentBalance - req.amountCents
            } else {
                currentBalance + req.amountCents
            }

            val entryId = UUID.randomUUID()
            conn.prepareStatement(
                """
                INSERT INTO ledger_entries (entry_id, transfer_id, account_id, direction, amount_cents, idempotency_key, description)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """.trimIndent()
            ).use { ps ->
                ps.setObject(1, entryId)
                ps.setString(2, req.transferId)
                ps.setString(3, req.accountId)
                ps.setString(4, dir)
                ps.setLong(5, req.amountCents)
                ps.setString(6, req.idempotencyKey)
                ps.setString(7, req.description)
                ps.executeUpdate()
            }

            conn.prepareStatement(
                """
                UPDATE ledger_accounts
                SET balance_cents = ?, version = version + 1, updated_at = NOW()
                WHERE account_id = ?
                """.trimIndent()
            ).use { ps ->
                ps.setLong(1, newBalance)
                ps.setString(2, req.accountId)
                ps.executeUpdate()
            }

            LedgerEntryDTO(
                entryId = entryId.toString(),
                transferId = req.transferId,
                accountId = req.accountId,
                direction = dir,
                amountCents = req.amountCents,
                idempotencyKey = req.idempotencyKey,
                description = req.description,
                alreadyExisted = false,
                newBalanceCents = newBalance,
                createdAt = java.time.Instant.now().toString()
            )
        }
    }

    fun updateTransferStatus(transferId: String, req: UpdateTransferStatusRequest): LedgerTransferDTO {
        val allowed = setOf("INITIATED", "DEBITED", "CREDITED", "COMPLETED", "COMPENSATING", "COMPENSATED", "FAILED")
        val status = req.status.uppercase()
        if (status !in allowed) {
            throw ChronosDomainException("INVALID_STATUS", "Unsupported transfer status '$status'", 400)
        }
        return db.inTransaction { conn ->
            val updated = conn.prepareStatement(
                """
                UPDATE ledger_transfers
                SET status = ?, failure_reason = COALESCE(?, failure_reason), updated_at = NOW()
                WHERE transfer_id = ?
                """.trimIndent()
            ).use { ps ->
                ps.setString(1, status)
                if (req.failureReason != null) ps.setString(2, req.failureReason) else ps.setNull(2, java.sql.Types.VARCHAR)
                ps.setString(3, transferId)
                ps.executeUpdate()
            }
            if (updated == 0) {
                throw ChronosDomainException("TRANSFER_NOT_FOUND", "Transfer '$transferId' not found", 404)
            }
            getTransferTx(conn, transferId)
        }
    }

    fun listTransfers(limit: Int = 50): List<LedgerTransferDTO> = db.inTransaction { conn ->
        conn.prepareStatement("SELECT * FROM ledger_transfers ORDER BY created_at DESC LIMIT ?").use { ps ->
            ps.setInt(1, limit.coerceIn(1, 200))
            ps.executeQuery().use { rs ->
                val list = mutableListOf<LedgerTransferDTO>()
                while (rs.next()) {
                    list.add(mapTransfer(rs))
                }
                list
            }
        }
    }

    fun getTransfer(transferId: String): LedgerTransferDTO = db.inTransaction { getTransferTx(it, transferId) }

    fun listEntries(transferId: String? = null, limit: Int = 100): List<LedgerEntryDTO> = db.inTransaction { conn ->
        val sql = if (transferId != null) {
            """
            SELECT e.*, a.balance_cents
            FROM ledger_entries e
            JOIN ledger_accounts a ON a.account_id = e.account_id
            WHERE e.transfer_id = ?
            ORDER BY e.created_at ASC
            """.trimIndent()
        } else {
            """
            SELECT e.*, a.balance_cents
            FROM ledger_entries e
            JOIN ledger_accounts a ON a.account_id = e.account_id
            ORDER BY e.created_at DESC
            LIMIT ?
            """.trimIndent()
        }
        conn.prepareStatement(sql).use { ps ->
            if (transferId != null) ps.setString(1, transferId) else ps.setInt(1, limit.coerceIn(1, 500))
            ps.executeQuery().use { rs ->
                val list = mutableListOf<LedgerEntryDTO>()
                while (rs.next()) {
                    list.add(
                        LedgerEntryDTO(
                            entryId = rs.getObject("entry_id").toString(),
                            transferId = rs.getString("transfer_id"),
                            accountId = rs.getString("account_id"),
                            direction = rs.getString("direction"),
                            amountCents = rs.getLong("amount_cents"),
                            idempotencyKey = rs.getString("idempotency_key"),
                            description = rs.getString("description"),
                            alreadyExisted = false,
                            newBalanceCents = rs.getLong("balance_cents"),
                            createdAt = rs.getTimestamp("created_at").toInstant().toString()
                        )
                    )
                }
                list
            }
        }
    }

    private fun getAccountTx(conn: java.sql.Connection, accountId: String): AccountDTO {
        conn.prepareStatement("SELECT * FROM ledger_accounts WHERE account_id = ?").use { ps ->
            ps.setString(1, accountId)
            ps.executeQuery().use { rs ->
                if (!rs.next()) {
                    throw ChronosDomainException("ACCOUNT_NOT_FOUND", "Account '$accountId' not found", 404)
                }
                return AccountDTO(
                    accountId = rs.getString("account_id"),
                    ownerName = rs.getString("owner_name"),
                    currency = rs.getString("currency"),
                    balanceCents = rs.getLong("balance_cents"),
                    version = rs.getLong("version"),
                    updatedAt = rs.getTimestamp("updated_at").toInstant().toString()
                )
            }
        }
    }

    private fun getTransferTx(conn: java.sql.Connection, transferId: String): LedgerTransferDTO {
        conn.prepareStatement("SELECT * FROM ledger_transfers WHERE transfer_id = ?").use { ps ->
            ps.setString(1, transferId)
            ps.executeQuery().use { rs ->
                if (!rs.next()) {
                    throw ChronosDomainException("TRANSFER_NOT_FOUND", "Transfer '$transferId' not found", 404)
                }
                return mapTransfer(rs)
            }
        }
    }

    private fun mapTransfer(rs: java.sql.ResultSet) = LedgerTransferDTO(
        transferId = rs.getString("transfer_id"),
        workflowId = rs.getString("workflow_id"),
        fromAccountId = rs.getString("from_account_id"),
        toAccountId = rs.getString("to_account_id"),
        amountCents = rs.getLong("amount_cents"),
        currency = rs.getString("currency"),
        status = rs.getString("status"),
        failureReason = rs.getString("failure_reason"),
        createdAt = rs.getTimestamp("created_at").toInstant().toString(),
        updatedAt = rs.getTimestamp("updated_at").toInstant().toString()
    )
}
