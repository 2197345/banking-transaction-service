package dev.mahesh.bank;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.List;
import java.util.UUID;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

@Service
public class Transfers {
    public record Order(String from, String to, long amountCents) {}
    public record Receipt(String id, Order transfer) {}
    public record Account(String id, long balanceCents) {}
    public record Result(Receipt receipt, boolean replay) {}

    static class Failure extends RuntimeException {
        final int status;

        Failure(int status, String message) {
            super(message);
            this.status = status;
        }
    }

    private final JdbcTemplate db;
    private final TransactionTemplate tx;
    private final ObjectMapper json;

    public Transfers(JdbcTemplate db, TransactionTemplate tx, ObjectMapper json) {
        this.db = db;
        this.tx = tx;
        this.json = json;
    }

    public List<Account> accounts() {
        return db.query("SELECT id, cents FROM accounts ORDER BY id",
                (row, n) -> new Account(row.getString(1), row.getLong(2)));
    }

    public Receipt find(String id) {
        return db.query("SELECT * FROM transfers WHERE id = ?", Transfers::map, id)
                .stream().findFirst().orElseThrow(() -> new Failure(404, "Transfer not found"));
    }

    private static Receipt map(java.sql.ResultSet row, int index) throws java.sql.SQLException {
        return new Receipt(row.getString("id"), new Order(row.getString("sender"),
                row.getString("recipient"), row.getLong("cents")));
    }

    private Result replay(String key, Order order) {
        var rows = db.query("SELECT * FROM transfers WHERE request_key = ?", Transfers::map, key);
        if (rows.isEmpty()) return null;
        var existing = rows.getFirst();
        if (!existing.transfer().equals(order)) {
            throw new Failure(409, "Key already used for another transfer");
        }
        return new Result(existing, true);
    }

    public Result submit(String key, Order order) {
        if (key == null || !key.matches("[A-Za-z0-9_-]{1,80}")) {
            throw new Failure(400, "Invalid Idempotency-Key");
        }
        if (order == null || order.from() == null || order.to() == null
                || order.from().isBlank() || order.to().isBlank() || order.from().equals(order.to())
                || order.amountCents() < 1 || order.amountCents() > 500000) {
            throw new Failure(400, "Use distinct accounts and 1 to 500000 USD cents");
        }
        try {
            return tx.execute(status -> post(key, order));
        } catch (DuplicateKeyException race) {
            // A competing request on disjoint accounts can win the unique key.
            // The failed transaction has rolled back before we read its winner.
            Result winner = replay(key, order);
            if (winner == null) throw race;
            return winner;
        }
    }

    private Result post(String key, Order order) {
        // Both directions acquire locks in the same order to avoid circular waits.
        var accounts = db.query("""
                SELECT id, cents FROM accounts WHERE id IN (?, ?) ORDER BY id FOR UPDATE
                """, (row, n) -> new Account(row.getString(1), row.getLong(2)), order.from(), order.to());
        Result prior = replay(key, order);
        if (prior != null) return prior;
        if (accounts.size() != 2) throw new Failure(404, "Account not found");
        int debited = db.update("UPDATE accounts SET cents = cents - ? WHERE id = ? AND cents >= ?",
                order.amountCents(), order.from(), order.amountCents());
        if (debited != 1) throw new Failure(422, "Insufficient funds");
        db.update("UPDATE accounts SET cents = cents + ? WHERE id = ?", order.amountCents(), order.to());
        var receipt = new Receipt(UUID.randomUUID().toString(), order);
        db.update("INSERT INTO transfers(id, request_key, sender, recipient, cents) VALUES (?, ?, ?, ?, ?)",
                receipt.id(), key, order.from(), order.to(), order.amountCents());
        try {
            db.update("INSERT INTO outbox(transfer_id, payload) VALUES (?, ?)",
                    receipt.id(), json.writeValueAsString(receipt));
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Could not serialize receipt", e);
        }
        return new Result(receipt, false);
    }
}
