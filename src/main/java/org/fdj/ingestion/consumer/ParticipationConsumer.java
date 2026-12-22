package org.fdj.ingestion.consumer;

import io.smallrye.reactive.messaging.annotations.Blocking;
import io.smallrye.reactive.messaging.kafka.KafkaRecordBatch;
import jakarta.enterprise.context.ApplicationScoped;
import org.eclipse.microprofile.reactive.messaging.Acknowledgment;
import org.eclipse.microprofile.reactive.messaging.Incoming;
import org.fdj.ingestion.PersistenceService;
import org.fdj.model.Participation;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;

@ApplicationScoped
public class ParticipationConsumer {
    private static final Logger log = LoggerFactory.getLogger(ParticipationConsumer.class);
    private final PersistenceService persistence;

    public ParticipationConsumer(PersistenceService persistence) {
        this.persistence = persistence;
    }

    @Incoming("participations")
    @Blocking
    @Acknowledgment(Acknowledgment.Strategy.MANUAL)
    public CompletionStage<Void> consume(KafkaRecordBatch<String, Participation> records) {
        int count = records.getRecords().size();
        log.info("Batch received: {} records", count);
        long start = System.nanoTime();
        var failures = persistence.insert(records);
        return acknowledge(records, failures).thenRun(() ->
                log.info("Batch finished: {} records in {} ms", count,
                        TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start)));
    }

    private CompletionStage<Void> acknowledge(KafkaRecordBatch<String, Participation> batch,
                                             Map<Integer, Throwable> failures) {
        var records = batch.getRecords();
        if (failures.isEmpty() && !batch.getRecords().isEmpty()) return batch.ack();
        CompletionStage<Void> done = CompletableFuture.completedFuture(null);
        for (int i = 0; i < records.size(); i++) {
            var record = records.get(i);
            var cause = failures.get(i);
            done = done.thenCompose(ignored -> cause == null ? record.ack() : record.nack(cause));
        }
        return done;
    }
}
