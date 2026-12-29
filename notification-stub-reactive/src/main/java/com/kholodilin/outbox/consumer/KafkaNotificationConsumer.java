package com.kholodilin.outbox.consumer;

import com.kholodilin.outbox.config.NotificationStubProperties;
import com.kholodilin.outbox.events.EventEnvelope;
import com.kholodilin.outbox.notification.NotificationStubHandler;
import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.TopicPartition;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.boot.sql.init.dependency.DependsOnDatabaseInitialization;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.kafka.receiver.KafkaReceiver;
import reactor.kafka.receiver.ReceiverRecord;
import reactor.util.concurrent.Queues;
import reactor.util.retry.Retry;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

@Slf4j
@Component
@RequiredArgsConstructor
@DependsOnDatabaseInitialization
public class KafkaNotificationConsumer {

    private final List<KafkaReceiver<String, EventEnvelope>> kafkaReceivers;
    private final NotificationStubHandler notificationStubHandler;
    private final NotificationStubProperties properties;

    private final AtomicBoolean started = new AtomicBoolean(false);
    private Disposable subscription;

    @EventListener(ApplicationReadyEvent.class)
    void start() {
        if (!started.compareAndSet(false, true)) {
            return;
        }

        log.info("Notification Kafka consumer starting after database initialization");

        subscription = Flux.fromIterable(kafkaReceivers)
                .flatMap(this::consume)
                .subscribe(
                        ignored -> {
                        },
                        exception ->
                                log.error(
                                        "Notification Kafka consumer terminated",
                                        exception
                                )
                );
    }

    private Flux<?> consume(KafkaReceiver<String, EventEnvelope> receiver) {
        return receiver.receive()
                .bufferTimeout(
                        properties.getKafka().getBatchSize(),
                        properties.getKafka().getBatchWait(),
                        true // a batch that is ready while another one runs waits, instead of failing
                )
                .filter(batch -> !batch.isEmpty())
                /*
                 * One batch at a time. A partition's last record is
                 * acknowledged only after its group was processed, so a
                 * malformed record can never move the offset past an
                 * earlier valid record that has not been saved yet.
                 */
                .concatMap(batch -> processBatch(batch)
                        .doOnNext(record -> {
                            log.debug(
                                    "Acknowledging Kafka partition={} offset={}",
                                    record.partition(),
                                    record.offset()
                            );
                            record.receiverOffset().acknowledge();
                        })
                        .then(Mono.just(Boolean.TRUE)))
                /*
                 * Technical error terminates this receiver only.
                 * The failing group was never acknowledged,
                 * so Kafka can redeliver it after the receiver retries.
                 */
                .retryWhen(
                        Retry.backoff(
                                        Long.MAX_VALUE,
                                        Duration.ofSeconds(1)
                                )
                                .maxBackoff(Duration.ofSeconds(30))
                                .doBeforeRetry(signal ->
                                        log.warn(
                                                "Notification Kafka consumer retrying after failure attempt={} reason={}",
                                                signal.totalRetries() + 1,
                                                signal.failure().toString()
                                        )
                                )
                );
    }

    /**
     * Split a batch into one group per Kafka partition.
     * Different partitions run concurrently; records inside a partition
     * keep their order. Emits the last record of each group that was
     * processed successfully, for {@link #consume} to acknowledge.
     * An error is passed on only after all groups have ended.
     */
    Flux<ReceiverRecord<String, EventEnvelope>> processBatch(
            List<ReceiverRecord<String, EventEnvelope>> batch
    ) {
        Map<TopicPartition, List<ReceiverRecord<String, EventEnvelope>>>
                groups = new LinkedHashMap<>();

        for (ReceiverRecord<String, EventEnvelope> record : batch) {
            groups.computeIfAbsent(
                    new TopicPartition(record.topic(), record.partition()),
                    partition -> new ArrayList<>()
            ).add(record);
        }

        // Plain flatMap could drop the result of a finished group when another
        // group fails. Here the error waits until every group has ended.
        return Flux.fromIterable(groups.values())
                .flatMapDelayError(
                        this::processPartition,
                        Queues.SMALL_BUFFER_SIZE,
                        Queues.XS_BUFFER_SIZE
                );
    }

    /**
     * Poison JSON becomes a null value via {@code ErrorHandlingDeserializer}.
     * It is logged and left out of the handler call, but the group's last
     * record is still returned, so the offset moves past it after success.
     */
    private Mono<ReceiverRecord<String, EventEnvelope>> processPartition(
            List<ReceiverRecord<String, EventEnvelope>> group
    ) {
        List<ReceiverRecord<String, EventEnvelope>> valid = new ArrayList<>();

        for (ReceiverRecord<String, EventEnvelope> record : group) {
            if (record.value() == null) {
                log.warn(
                        "Notification Kafka consumer skipped malformed record partition={} offset={}",
                        record.partition(),
                        record.offset()
                );
            } else {
                valid.add(record);
            }
        }

        ReceiverRecord<String, EventEnvelope> last = group.get(group.size() - 1);

        if (valid.isEmpty()) {
            return Mono.just(last);
        }

        return notificationStubHandler
                .handleBatch(valid)
                .then(Mono.just(last));
    }

    @PreDestroy
    void stop() {
        if (subscription != null) {
            subscription.dispose();
        }
    }
}
