package com.kholodilin.outbox.consumer;

import com.kholodilin.outbox.config.NotificationStubProperties;
import com.kholodilin.outbox.events.EventEnvelope;
import com.kholodilin.outbox.notification.NotificationStubHandler;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.kafka.receiver.KafkaReceiver;
import reactor.kafka.receiver.ReceiverOffset;
import reactor.kafka.receiver.ReceiverRecord;
import reactor.test.StepVerifier;
import reactor.test.scheduler.VirtualTimeScheduler;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class KafkaNotificationConsumerTest {

    @Mock
    private KafkaReceiver<String, EventEnvelope> kafkaReceiver;

    @Mock
    private NotificationStubHandler handler;

    private NotificationStubProperties properties;

    private KafkaNotificationConsumer consumer;

    @BeforeEach
    void setUp() {
        properties = new NotificationStubProperties();
        consumer = new KafkaNotificationConsumer(
                List.of(kafkaReceiver),
                handler,
                properties
        );
    }

    @AfterEach
    void tearDown() {
        consumer.stop();
    }

    @Test
    void processBatchReturnsLastRecordOfEachPartitionWithoutAcknowledging() {
        TestRecord p0o1 = record(0, 1L);
        TestRecord p0o2 = record(0, 2L);
        TestRecord p0o3 = record(0, 3L);

        TestRecord p1o4 = record(1, 4L);
        TestRecord p1o7 = record(1, 7L);

        List<ReceiverRecord<String, EventEnvelope>> batch =
                List.of(
                        p0o1.record(),
                        p1o4.record(),
                        p0o2.record(),
                        p0o3.record(),
                        p1o7.record()
                );

        when(handler.handleBatch(anyList()))
                .thenReturn(Mono.empty());

        StepVerifier.create(
                        consumer.processBatch(batch).collectList()
                )
                .assertNext(last -> assertThat(last)
                        .containsExactlyInAnyOrder(
                                p0o3.record(),
                                p1o7.record()
                        ))
                .verifyComplete();

        verify(handler).handleBatch(List.of(
                p0o1.record(),
                p0o2.record(),
                p0o3.record()
        ));
        verify(handler).handleBatch(List.of(
                p1o4.record(),
                p1o7.record()
        ));

        for (TestRecord testRecord : List.of(p0o1, p0o2, p0o3, p1o4, p1o7)) {
            verify(testRecord.offset(), never()).acknowledge();
        }
    }

    @Test
    void validThenMalformedWaitsForValidRecordAndSurvivesRetry() {
        TestRecord valid = record(0, 100L);
        TestRecord malformed = nullValueRecord(0, 101L);
        Sinks.Empty<Void> pending = Sinks.empty();

        when(kafkaReceiver.receive())
                .thenReturn(Flux.just(valid.record(), malformed.record()));
        when(handler.handleBatch(anyList()))
                .thenReturn(pending.asMono())
                .thenReturn(Mono.empty());

        consumer.start();

        verify(handler, timeout(1000)).handleBatch(List.of(valid.record()));
        verify(malformed.offset(), after(300).never()).acknowledge();
        verify(valid.offset(), never()).acknowledge();

        pending.tryEmitError(new IllegalStateException("database unavailable"));

        verify(malformed.offset(), after(500).never()).acknowledge();

        verify(handler, timeout(5000).times(2)).handleBatch(List.of(valid.record()));
        verify(malformed.offset(), timeout(2000)).acknowledge();
        verify(valid.offset(), never()).acknowledge();
    }

    @Test
    void malformedThenValidSendsOnlyValidRecordAndAcknowledgesLast() {
        TestRecord malformed = nullValueRecord(0, 100L);
        TestRecord valid = record(0, 101L);

        when(kafkaReceiver.receive())
                .thenReturn(Flux.just(malformed.record(), valid.record()));
        when(handler.handleBatch(anyList())).thenReturn(Mono.empty());

        consumer.start();

        verify(valid.offset(), timeout(1000)).acknowledge();
        verify(handler).handleBatch(List.of(valid.record()));
        verify(malformed.offset(), never()).acknowledge();
    }

    @Test
    void allMalformedSkipsHandlerAcknowledgesLastAndKeepsConsuming() {
        TestRecord first = nullValueRecord(0, 1L);
        TestRecord second = nullValueRecord(0, 2L);
        TestRecord later = record(0, 3L);
        Sinks.Many<ReceiverRecord<String, EventEnvelope>> records =
                Sinks.many().unicast().onBackpressureBuffer();

        when(kafkaReceiver.receive()).thenReturn(records.asFlux());

        consumer.start();

        records.tryEmitNext(first.record());
        records.tryEmitNext(second.record());

        verify(second.offset(), timeout(1000)).acknowledge();
        verify(first.offset(), never()).acknowledge();
        verifyNoInteractions(handler);

        when(handler.handleBatch(anyList())).thenReturn(Mono.empty());
        records.tryEmitNext(later.record());

        verify(later.offset(), timeout(1000)).acknowledge();
        verify(handler).handleBatch(List.of(later.record()));
    }

    @Test
    void failedPartitionGroupIsNotAcknowledged() throws InterruptedException {
        TestRecord p0o1 = record(0, 1L);
        TestRecord p0o2 = record(0, 2L);
        TestRecord p1o5 = record(1, 5L);
        TestRecord p1o6 = record(1, 6L);
        TestRecord p2o8 = record(2, 8L);
        TestRecord p2o9 = record(2, 9L);

        List<Sinks.Empty<Void>> results =
                List.of(Sinks.empty(), Sinks.empty(), Sinks.empty());
        CountDownLatch acknowledging = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicBoolean firstSubscription = new AtomicBoolean(true);
        Runnable resubscribed = mock(Runnable.class);

        // retryWhen subscribes to the same Flux again; deliver the records once.
        when(kafkaReceiver.receive())
                .thenReturn(Flux.defer(() -> {
                    if (firstSubscription.getAndSet(false)) {
                        return Flux.just(
                                p0o1.record(),
                                p1o5.record(),
                                p2o8.record(),
                                p0o2.record(),
                                p1o6.record(),
                                p2o9.record()
                        );
                    }
                    resubscribed.run();
                    return Flux.never();
                }));
        when(handler.handleBatch(anyList())).thenAnswer(invocation -> {
            List<?> group = invocation.getArgument(0);
            ReceiverRecord<?, ?> first = (ReceiverRecord<?, ?>) group.get(0);
            return results.get(first.partition()).asMono();
        });
        doAnswer(invocation -> {
            acknowledging.countDown();
            release.await(5, TimeUnit.SECONDS);
            return null;
        }).when(p0o2.offset()).acknowledge();

        consumer.start();
        verify(handler, timeout(1000).times(3)).handleBatch(anyList());

        // While partition 0 is being acknowledged, partition 1 succeeds and partition 2 fails.
        Thread partition0 = new Thread(() -> results.get(0).tryEmitEmpty());
        partition0.start();
        assertThat(acknowledging.await(5, TimeUnit.SECONDS)).isTrue();
        results.get(1).tryEmitEmpty();
        results.get(2).tryEmitError(new IllegalStateException("database unavailable"));
        verify(p1o6.offset(), never()).acknowledge();
        release.countDown();
        partition0.join(5000);

        verify(p1o6.offset(), timeout(1000)).acknowledge();
        verify(resubscribed, timeout(5000)).run();
        verify(p0o2.offset(), times(1)).acknowledge();
        verify(p1o6.offset(), times(1)).acknowledge();
        for (TestRecord testRecord : List.of(p0o1, p1o5, p2o8, p2o9)) {
            verify(testRecord.offset(), never()).acknowledge();
        }
    }

    @Test
    void nextBatchWaitsForCurrentBatch() {
        properties.getKafka().setBatchSize(1);
        TestRecord first = record(0, 1L);
        TestRecord second = record(1, 2L);
        Sinks.Empty<Void> pending = Sinks.empty();

        when(kafkaReceiver.receive())
                .thenReturn(Flux.just(first.record(), second.record()));
        when(handler.handleBatch(anyList()))
                .thenReturn(pending.asMono())
                .thenReturn(Mono.empty());

        consumer.start();

        verify(handler, timeout(1000)).handleBatch(List.of(first.record()));
        verify(handler, after(300).times(1)).handleBatch(anyList());
        verify(first.offset(), never()).acknowledge();

        pending.tryEmitEmpty();

        verify(first.offset(), timeout(1000)).acknowledge();
        verify(handler, timeout(1000)).handleBatch(List.of(second.record()));
        verify(second.offset(), timeout(1000)).acknowledge();
    }

    @Test
    void batchThatTimesOutDuringASlowBatchWaitsWithoutRetry() {
        VirtualTimeScheduler time = VirtualTimeScheduler.getOrSet();
        try {
            Duration batchWait = properties.getKafka().getBatchWait();
            TestRecord first = record(0, 1L);
            TestRecord second = record(0, 2L);
            Sinks.Many<ReceiverRecord<String, EventEnvelope>> records =
                    Sinks.many().unicast().onBackpressureBuffer();
            Sinks.Empty<Void> pending = Sinks.empty();
            AtomicInteger subscriptions = new AtomicInteger();

            when(kafkaReceiver.receive()).thenReturn(
                    records.asFlux().doOnSubscribe(ignored -> subscriptions.incrementAndGet()));
            when(handler.handleBatch(anyList()))
                    .thenReturn(pending.asMono())
                    .thenReturn(Mono.empty());

            consumer.start();
            records.tryEmitNext(first.record()).orThrow();
            time.advanceTimeBy(batchWait);
            verify(handler).handleBatch(List.of(first.record()));

            records.tryEmitNext(second.record()).orThrow();
            // Far past the second timer and the first retry delay.
            time.advanceTimeBy(batchWait.plusSeconds(60));

            assertThat(subscriptions).hasValue(1);
            verify(handler, times(1)).handleBatch(anyList());
            verify(first.offset(), never()).acknowledge();
            verify(second.offset(), never()).acknowledge();

            pending.tryEmitEmpty().orThrow();
            time.advanceTimeBy(batchWait);

            InOrder order = inOrder(handler, first.offset(), second.offset());
            order.verify(first.offset()).acknowledge();
            order.verify(handler).handleBatch(List.of(second.record()));
            order.verify(second.offset()).acknowledge();
            verify(handler, times(2)).handleBatch(anyList());
            assertThat(subscriptions).hasValue(1);
        } finally {
            consumer.stop();
            VirtualTimeScheduler.reset();
        }
    }

    @Test
    void startSubscribesAfterReadyAndIsIdempotent() {
        when(kafkaReceiver.receive()).thenReturn(Flux.never());

        verify(kafkaReceiver, never()).receive();

        consumer.start();
        consumer.start();

        verify(kafkaReceiver, times(1)).receive();
    }

    @Test
    void stopIsSafeWhenNeverStarted() {
        consumer.stop();
    }

    @Test
    void logsWhenReceiverFailsToStart() {
        when(kafkaReceiver.receive()).thenThrow(new IllegalStateException("broker unavailable"));

        consumer.start();
    }

    @Test
    void startSkipsPoisonAndProcessesValidRecords() {
        TestRecord poison = nullValueRecord(0, 1L);
        TestRecord valid = record(0, 2L);

        when(kafkaReceiver.receive()).thenReturn(Flux.just(poison.record(), valid.record()));
        when(handler.handleBatch(anyList())).thenReturn(Mono.empty());

        consumer.start();

        verify(valid.offset(), timeout(1000)).acknowledge();
        verify(handler).handleBatch(argThat(batch ->
                batch.size() == 1 && batch.get(0).offset() == 2L));
        verify(poison.offset(), never()).acknowledge();
    }

    @Test
    void startRetriesAfterTechnicalFailure() {
        TestRecord valid = record(0, 2L);

        when(kafkaReceiver.receive()).thenReturn(Flux.just(valid.record()));
        when(handler.handleBatch(anyList()))
                .thenReturn(Mono.error(new IllegalStateException("database unavailable")))
                .thenReturn(Mono.empty());

        consumer.start();

        verify(handler, timeout(5000).times(2)).handleBatch(anyList());
        verify(valid.offset(), timeout(2000)).acknowledge();
    }

    @Test
    void technicalFailureDoesNotAcknowledge() {
        TestRecord testRecord =
                record(0, 10L);

        List<ReceiverRecord<String, EventEnvelope>> batch =
                List.of(testRecord.record());

        IllegalStateException failure =
                new IllegalStateException(
                        "database unavailable"
                );

        when(handler.handleBatch(batch))
                .thenReturn(Mono.error(failure));

        StepVerifier.create(
                        consumer.processBatch(batch)
                )
                .expectErrorMatches(
                        error -> error == failure
                )
                .verify();

        verify(testRecord.offset(), never())
                .acknowledge();
    }

    private TestRecord record(
            int partition,
            long offset
    ) {
        EventEnvelope event =
                new EventEnvelope(
                        offset,
                        2L,
                        3L,
                        "OrderCreated",
                        Map.of("version", 1),
                        "corr",
                        null,
                        null
                );

        ConsumerRecord<String, EventEnvelope> consumerRecord =
                new ConsumerRecord<>(
                        "orders.events",
                        partition,
                        offset,
                        String.valueOf(event.customerId()),
                        event
                );

        ReceiverOffset receiverOffset =
                mock(ReceiverOffset.class);

        ReceiverRecord<String, EventEnvelope> receiverRecord =
                new ReceiverRecord<>(
                        consumerRecord,
                        receiverOffset
                );

        return new TestRecord(
                receiverRecord,
                receiverOffset
        );
    }

    private TestRecord nullValueRecord(int partition, long offset) {
        ConsumerRecord<String, EventEnvelope> consumerRecord =
                new ConsumerRecord<>(
                        "orders.events",
                        partition,
                        offset,
                        "9001",
                        null
                );

        ReceiverOffset receiverOffset = mock(ReceiverOffset.class);
        ReceiverRecord<String, EventEnvelope> receiverRecord =
                new ReceiverRecord<>(consumerRecord, receiverOffset);

        return new TestRecord(receiverRecord, receiverOffset);
    }

    private record TestRecord(
            ReceiverRecord<String, EventEnvelope> record,
            ReceiverOffset offset
    ) {
    }
}