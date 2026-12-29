package dev.mahesh.bank;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.*;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.web.servlet.MockMvc;
import static dev.mahesh.bank.Transfers.*;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest(properties = {"bank.publish=false", "logging.level.root=WARN",
        "spring.datasource.url=${test.db.url:jdbc:h2:mem:tests;MODE=PostgreSQL;DB_CLOSE_DELAY=-1}",
        "spring.datasource.username=${test.db.user:sa}", "spring.datasource.password=${test.db.password:}"})
@AutoConfigureMockMvc
@EmbeddedKafka(kraft = true, partitions = 1, topics = OutboxPublisher.TOPIC)
class TransferTest {
    @Autowired Transfers transfers;
    @Autowired MockMvc api;
    @Autowired JdbcTemplate db;
    @Autowired EmbeddedKafkaBroker broker;
    @Autowired KafkaTemplate<String, String> kafka;
    final Order payment = new Order("checking", "savings", 25000);

    @BeforeEach
    void resetDemo() {
        // Use an isolated test database only.
        db.update("DELETE FROM outbox");
        db.update("DELETE FROM transfers");
        db.update("UPDATE accounts SET cents = CASE WHEN id='checking' THEN 100000 ELSE 25000 END");
    }

    int pending() {
        return db.queryForObject("SELECT COUNT(*) FROM outbox WHERE published_at IS NULL", Integer.class);
    }

    @Test void receiptIsRetrievableAndReplayIsStable() throws Exception {
        String payload = """
                {"from":"checking","to":"savings","amountCents":25000}
                """;
        var first = api.perform(post("/api/transfers").header("Idempotency-Key", "order1")
                .contentType("application/json").content(payload)).andExpect(status().isCreated())
                .andReturn().getResponse();
        api.perform(get(first.getHeader("Location"))).andExpect(status().isOk())
                .andExpect(content().string(first.getContentAsString()));
        api.perform(post("/api/transfers").header("Idempotency-Key", "order1")
                .contentType("application/json").content(payload)).andExpect(status().isOk())
                .andExpect(header().string("Idempotent-Replay", "true"))
                .andExpect(content().string(first.getContentAsString()));
        api.perform(get("/api/accounts")).andExpect(jsonPath("$[0].balanceCents").value(75000))
                .andExpect(jsonPath("$[1].balanceCents").value(50000));
        assertThat(pending()).isOne();
    }

    @Test void differentPayloadConflicts() {
        transfers.submit("once", payment);
        assertThatThrownBy(() -> transfers.submit("once", new Order("checking","savings",1)))
                .isInstanceOfSatisfying(Failure.class, e -> assertThat(e.status).isEqualTo(409));
    }

    @Test void invalidTransfersLeaveBalancesAlone() {
        var before = transfers.accounts();
        for (Order order : List.of(new Order("checking","checking",100), new Order("x","savings",1),
                new Order("checking","savings",0), new Order("checking","savings",-1),
                new Order("checking","savings",500001), new Order("checking","savings",100001))) {
            assertThatThrownBy(() -> transfers.submit("invalid", order)).isInstanceOf(Failure.class);
        }
        assertThat(transfers.accounts()).isEqualTo(before);
        assertThat(pending()).isZero();
    }

    @Test void fractionalCentsAndMissingKeysAreRejected() throws Exception {
        api.perform(post("/api/transfers").header("Idempotency-Key","half").contentType("application/json")
                .content("{\"from\":\"checking\",\"to\":\"savings\",\"amountCents\":1.5}"))
                .andExpect(status().isBadRequest());
        api.perform(post("/api/transfers").contentType("application/json").content("{}"))
                .andExpect(status().isBadRequest());
    }

    @Test void rollbackOnOutboxFailure() {
        var before = transfers.accounts();
        db.execute("ALTER TABLE outbox ADD CONSTRAINT reject_event CHECK (payload = 'invalid')");
        try {
            assertThatThrownBy(() -> transfers.submit("retry", payment)).isInstanceOf(DataAccessException.class);
            assertThat(transfers.accounts()).isEqualTo(before);
            assertThat(db.queryForObject("SELECT COUNT(*) FROM transfers", Integer.class)).isZero();
        } finally {
            db.execute("ALTER TABLE outbox DROP CONSTRAINT reject_event");
        }
        assertThat(transfers.submit("retry", payment).replay()).isFalse();
    }

    @Test void simultaneousRetriesDebitOnce() throws Exception {
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var start = new CountDownLatch(1);
            var calls = new java.util.ArrayList<Future<Result>>();
            for (int i = 0; i < 16; i++) {
                calls.add(pool.submit(() -> { start.await(); return transfers.submit("same", payment); }));
            }
            start.countDown();
            int posted = 0;
            for (var f : calls) if (!f.get(15, TimeUnit.SECONDS).replay()) posted++;
            assertThat(posted).isOne();
            assertThat(pending()).isOne();
            assertThat(transfers.accounts().getFirst().balanceCents()).isEqualTo(75000);
        }
    }

    @Test void concurrentWithdrawalsCannotOverdraw() throws Exception {
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var calls = new java.util.ArrayList<Future<Boolean>>();
            for (int i = 0; i < 8; i++) {
                String key = "order-" + i;
                calls.add(pool.submit(() -> {
                    try { return !transfers.submit(key, payment).replay(); }
                    catch (Failure e) { assertThat(e.status).isEqualTo(422); return false; }
                }));
            }
            int posted = 0;
            for (var call : calls) if (call.get(15, TimeUnit.SECONDS)) posted++;
            assertThat(posted).isEqualTo(4);
            assertThat(transfers.accounts()).containsExactly(new Account("checking",0), new Account("savings",125000));
        }
    }

    @Test void failedSendStaysPendingThenReachesKafka() {
        var id = transfers.submit("event", payment).receipt().id();
        KafkaTemplate<String,String> offline = mock(KafkaTemplate.class);
        when(offline.send(anyString(), anyString(), anyString()))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("offline")));
        new OutboxPublisher(db, offline).publish();
        assertThat(pending()).isOne();
        var props = KafkaTestUtils.consumerProps("reader", "false", broker);
        props.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        try (var consumer = new KafkaConsumer<String,String>(props)) {
            broker.consumeFromAnEmbeddedTopic(consumer, OutboxPublisher.TOPIC);
            new OutboxPublisher(db, kafka).publish();
            var event = KafkaTestUtils.getSingleRecord(consumer, OutboxPublisher.TOPIC, Duration.ofSeconds(15));
            assertThat(event.key()).isEqualTo(id);
            assertThat(event.value()).contains(id, "25000");
            assertThat(pending()).isZero();
        }
    }
}
