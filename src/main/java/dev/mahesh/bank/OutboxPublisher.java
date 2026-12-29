package dev.mahesh.bank;

import java.util.concurrent.TimeUnit;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "bank.publish", havingValue = "true")
class OutboxPublisher {
    static final String TOPIC = "transfers.completed";
    private final JdbcTemplate db;
    private final KafkaTemplate<String, String> kafka;

    OutboxPublisher(JdbcTemplate db, KafkaTemplate<String, String> kafka) {
        this.db = db;
        this.kafka = kafka;
    }

    record Event(String id, String payload) {}

    @Scheduled(fixedDelay = 2000)
    void publish() {
        var batch = db.query("""
                SELECT transfer_id, payload FROM outbox
                WHERE published_at IS NULL ORDER BY transfer_id LIMIT 50
                """, (row, n) -> new Event(row.getString(1), row.getString(2)));
        for (Event event : batch) {
            try {
                kafka.send(TOPIC, event.id(), event.payload()).get(10, TimeUnit.SECONDS);
                db.update("UPDATE outbox SET published_at = CURRENT_TIMESTAMP WHERE transfer_id = ?", event.id());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (Exception e) {
                LoggerFactory.getLogger(OutboxPublisher.class).warn("Event {} pending retry", event.id(), e);
                return;
            }
        }
    }
}
