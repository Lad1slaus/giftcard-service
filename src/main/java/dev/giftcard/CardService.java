package dev.giftcard;

import java.sql.Types;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;

import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

@Service
class CardService {
    private static final RowMapper<Operation> OPERATION_MAPPER = (row, number) -> new Operation(
            row.getObject("id", UUID.class),
            row.getString("type"),
            row.getLong("amount"),
            row.getLong("balance_after"),
            row.getObject("occurred_at", OffsetDateTime.class).toInstant()
    );

    private final JdbcClient jdbc;
    private final RedemptionOutbox outbox;

    CardService(JdbcClient jdbc, RedemptionOutbox outbox) {
        this.jdbc = jdbc;
        this.outbox = outbox;
    }

    @Transactional
    public Card issue(long amount) {
        UUID id = UUID.randomUUID();
        jdbc.sql("INSERT INTO gift_card (id, balance) VALUES (?, ?)").params(id, amount).update();
        addOperation(id, "ISSUED", amount, amount, null);
        return new Card(id, amount);
    }

    public Card balance(UUID cardId) {
        long balance = jdbc.sql("SELECT balance FROM gift_card WHERE id = ?")
                .param(cardId).query(Long.class).optional().orElseThrow(CardService::cardNotFound);
        return new Card(cardId, balance);
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public Operation redeem(UUID cardId, long amount, String key) {
        // All writers for a card acquire this lock before looking up the request key.
        long balance = jdbc.sql("SELECT balance FROM gift_card WHERE id = ? FOR UPDATE")
                .param(cardId).query(Long.class).optional().orElseThrow(CardService::cardNotFound);

        var previous = jdbc.sql("""
                SELECT id, type, amount, balance_after, occurred_at
                FROM card_operation WHERE card_id = ? AND idempotency_key = ?
                """).params(cardId, key).query(OPERATION_MAPPER).optional();
        if (previous.isPresent()) {
            Operation operation = previous.get();
            if (operation.amount() != amount) {
                throw conflict("IDEMPOTENCY_KEY_REUSED", "This key was already used with another amount.");
            }
            return operation;
        }
        if (amount > balance) {
            throw conflict("INSUFFICIENT_BALANCE", "The card has insufficient balance.");
        }

        long remaining = balance - amount;
        jdbc.sql("UPDATE gift_card SET balance = ? WHERE id = ?").params(remaining, cardId).update();
        var operation = addOperation(cardId, "REDEEMED", amount, remaining, key);
        outbox.enqueue(cardId, operation);
        return operation;
    }

    public List<Operation> history(UUID cardId, int limit, long offset) {
        balance(cardId);
        return jdbc.sql("""
                SELECT id, type, amount, balance_after, occurred_at
                FROM card_operation WHERE card_id = ?
                ORDER BY position DESC LIMIT ? OFFSET ?
                """).params(cardId, limit, offset).query(OPERATION_MAPPER).list();
    }

    private Operation addOperation(UUID cardId, String type, long amount, long remaining, String key) {
        return jdbc.sql("""
                INSERT INTO card_operation (id, card_id, type, amount, balance_after, idempotency_key)
                VALUES (?, ?, ?, ?, ?, ?)
                RETURNING id, type, amount, balance_after, occurred_at
                """)
                .param(UUID.randomUUID()).param(cardId).param(type).param(amount).param(remaining)
                .param(6, key, Types.VARCHAR)
                .query(OPERATION_MAPPER).single();
    }

    private static ResponseStatusException cardNotFound() {
        return new ResponseStatusException(HttpStatus.NOT_FOUND, "Gift card does not exist.");
    }

    private static ResponseStatusException conflict(String code, String detail) {
        var error = new ResponseStatusException(HttpStatus.CONFLICT, detail);
        error.getBody().setProperty("code", code);
        return error;
    }

    record Card(UUID id, long balance) {}

    record Operation(UUID id, String type, long amount, long balanceAfter, Instant occurredAt) {}
}
