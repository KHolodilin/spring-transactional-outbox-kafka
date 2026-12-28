package com.kholodilin.outbox.order;

import com.kholodilin.outbox.events.CreateOrderRequest;
import com.kholodilin.outbox.events.OrderItemRequest;
import com.kholodilin.outbox.publisher.ReactiveBatchPublisherWorker;
import com.kholodilin.outbox.queue.InMemoryEventQueue;
import com.kholodilin.outbox.recovery.RecoveryWorker;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import reactor.test.StepVerifier;

import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.NONE,
        properties = {
                "management.tracing.enabled=false",
                "management.otlp.metrics.export.enabled=false",
                "app.outbox.publisher.enabled=false",
                "app.outbox.recovery.enabled=false"
        }
)
@Testcontainers
class OrderTransactionServiceIntegrationTest {
    @MockitoBean
    private ReactiveBatchPublisherWorker reactiveBatchPublisherWorker;

    @MockitoBean
    private RecoveryWorker recoveryWorker;

    @Container
    static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>("postgres:16-alpine")
                    .withDatabaseName("outbox_reactive")
                    .withUsername("outbox")
                    .withPassword("outbox");

    @DynamicPropertySource
    static void databaseProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.r2dbc.url", () ->
                "r2dbc:postgresql://" + POSTGRES.getHost() + ":" + POSTGRES.getMappedPort(5432)
                        + "/" + POSTGRES.getDatabaseName());
        registry.add("spring.r2dbc.username", POSTGRES::getUsername);
        registry.add("spring.r2dbc.password", POSTGRES::getPassword);
        registry.add("spring.liquibase.url", POSTGRES::getJdbcUrl);
        registry.add("spring.liquibase.user", POSTGRES::getUsername);
        registry.add("spring.liquibase.password", POSTGRES::getPassword);
    }

    @Autowired
    private OrderTransactionService orderTransactionService;

    @Autowired
    private DatabaseClient databaseClient;

    @MockitoSpyBean
    private InMemoryEventQueue eventQueue;

    @BeforeEach
    void setUp() {
        dropFailureTrigger();
        databaseClient.sql("""
                DELETE FROM outbox_events;
                DELETE FROM order_items;
                DELETE FROM orders;
                DELETE FROM idempotency_records;
                """).fetch().rowsUpdated().block();
        clearInvocations(eventQueue);
    }

    @AfterEach
    void tearDown() {
        dropFailureTrigger();
    }

    @Test
    void rollbackOnOutboxInsertFailure_thenRetryAndReplayIdempotently() {
        String idempotencyKey = "idem-" + UUID.randomUUID();
        CreateOrderRequest request = new CreateOrderRequest(
                1001L,
                List.of(
                        new OrderItemRequest("PROD-10", 2, new BigDecimal("19.99")),
                        new OrderItemRequest("PROD-20", 1, new BigDecimal("49.50"))
                ),
                "corr-" + idempotencyKey
        );

        // 1. Rollback: force PostgreSQL to reject outbox_events insert
        armOutboxInsertFailure();

        StepVerifier.create(orderTransactionService.createOrder(request, idempotencyKey))
                .expectErrorSatisfies(ex -> assertThat(rootCauseMessage(ex))
                        .containsIgnoringCase("outbox_events"))
                .verify();

        assertTableCount("orders", 0);
        assertTableCount("order_items", 0);
        assertTableCount("outbox_events", 0);
        assertIdempotencyCount("CREATE_ORDER", idempotencyKey, 0);
        verify(eventQueue, never()).enqueue(anyLong());

        // 2. Retry: remove failure, repeat exact request + key
        dropFailureTrigger();

        AtomicReference<OrderCreateOutcome> secondRef = new AtomicReference<>();
        StepVerifier.create(orderTransactionService.createOrder(request, idempotencyKey))
                .consumeNextWith(secondRef::set)
                .verifyComplete();

        OrderCreateOutcome secondOutcome = secondRef.get();
        assertThat(secondOutcome).isNotNull();
        assertThat(secondOutcome.created()).isTrue();
        long orderId = secondOutcome.response().orderId();
        long eventId = secondOutcome.response().eventId();

        assertTableCount("orders", 1);
        assertTableCount("order_items", 2);
        assertTableCount("outbox_events", 1);
        assertOrderLinks(orderId, eventId);
        assertIdempotencyCount("CREATE_ORDER", idempotencyKey, 1);
        verify(eventQueue, times(1)).enqueue(eventId);

        // 3. Replay: repeat exact request + key
        AtomicReference<OrderCreateOutcome> thirdRef = new AtomicReference<>();
        StepVerifier.create(orderTransactionService.createOrder(request, idempotencyKey))
                .consumeNextWith(thirdRef::set)
                .verifyComplete();

        OrderCreateOutcome thirdOutcome = thirdRef.get();
        assertThat(thirdOutcome).isNotNull();
        assertThat(thirdOutcome.created()).isFalse();
        assertThat(thirdOutcome.response().orderId()).isEqualTo(orderId);
        assertThat(thirdOutcome.response().eventId()).isEqualTo(eventId);

        assertTableCount("orders", 1);
        assertTableCount("order_items", 2);
        assertTableCount("outbox_events", 1);
        assertOrderLinks(orderId, eventId);
        assertIdempotencyCount("CREATE_ORDER", idempotencyKey, 1);
        verify(eventQueue, times(1)).enqueue(eventId);
    }

    private void armOutboxInsertFailure() {
        databaseClient.sql("""
                CREATE OR REPLACE FUNCTION test_reject_outbox_insert() RETURNS trigger AS $$
                BEGIN
                    RAISE EXCEPTION 'simulated outbox_events insert failure';
                END;
                $$ LANGUAGE plpgsql;

                CREATE TRIGGER trg_test_reject_outbox_insert
                    BEFORE INSERT ON outbox_events
                    FOR EACH ROW
                    EXECUTE FUNCTION test_reject_outbox_insert();
                """).fetch().rowsUpdated().block();
    }

    private void dropFailureTrigger() {
        databaseClient.sql("""
                DROP TRIGGER IF EXISTS trg_test_reject_outbox_insert ON outbox_events;
                DROP FUNCTION IF EXISTS test_reject_outbox_insert();
                """).fetch().rowsUpdated().block();
    }

    private void assertTableCount(String table, long expected) {
        Long count = databaseClient.sql("SELECT COUNT(*) FROM " + table)
                .map((row, meta) -> row.get(0, Long.class))
                .one()
                .block();
        assertThat(count).isEqualTo(expected);
    }

    private void assertOrderLinks(long orderId, long eventId) {
        Long linkedItems = databaseClient.sql(
                        "SELECT COUNT(*) FROM order_items WHERE order_id = :orderId")
                .bind("orderId", orderId)
                .map((row, meta) -> row.get(0, Long.class))
                .one()
                .block();
        assertThat(linkedItems).isEqualTo(2);

        Long linkedOutboxEvents = databaseClient.sql(
                        "SELECT COUNT(*) FROM outbox_events WHERE id = :eventId AND order_id = :orderId AND customer_id = :customerId")
                .bind("eventId", eventId)
                .bind("orderId", orderId)
                .bind("customerId", 1001L)
                .map((row, meta) -> row.get(0, Long.class))
                .one()
                .block();
        assertThat(linkedOutboxEvents).isEqualTo(1);
    }

    private void assertIdempotencyCount(String operation, String key, long expected) {
        Long count = databaseClient.sql(
                        "SELECT COUNT(*) FROM idempotency_records WHERE operation = :op AND idempotency_key = :key")
                .bind("op", operation)
                .bind("key", key)
                .map((row, meta) -> row.get(0, Long.class))
                .one()
                .block();
        assertThat(count).isEqualTo(expected);
    }

    private static String rootCauseMessage(Throwable ex) {
        Throwable cur = ex;
        StringBuilder sb = new StringBuilder(cur.toString());
        while (cur.getCause() != null && cur.getCause() != cur) {
            cur = cur.getCause();
            sb.append(" -> ").append(cur);
        }
        return sb.toString();
    }
}