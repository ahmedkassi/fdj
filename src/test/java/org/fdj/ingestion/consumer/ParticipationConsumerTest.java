package org.fdj.ingestion.consumer;

import com.mongodb.MongoBulkWriteException;
import com.mongodb.MongoException;
import com.mongodb.MongoTimeoutException;
import com.mongodb.ServerAddress;
import com.mongodb.bulk.BulkWriteError;
import com.mongodb.bulk.BulkWriteResult;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import io.smallrye.reactive.messaging.kafka.KafkaRecord;
import io.smallrye.reactive.messaging.kafka.KafkaRecordBatch;
import org.bson.BsonDocument;
import org.fdj.ingestion.PersistenceService;
import org.fdj.model.Participation;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.*;

@SuppressWarnings("unchecked")
class ParticipationConsumerTest {
    private static final Participation FIRST = event("1");
    private static final Participation SECOND = event("2");
    private final KafkaRecordBatch<String, Participation> batch = mock(KafkaRecordBatch.class);
    private final List<KafkaRecord<String, Participation>> records = new ArrayList<>();
    private final MongoCollection<Participation> collection = mock(MongoCollection.class);

    private static Participation event(String id) {
        return new Participation(id, "player", "draw", Instant.EPOCH, true);
    }

    @Test
    void shouldNackNullRecordsWithoutInsertion() {
        var batchElements = new ArrayList<Participation>();
        batchElements.add(null);
        poll(batchElements);
        consume().toCompletableFuture().join();
        verifyNoInteractions(collection);
        verify(records.getFirst()).nack(isA(IllegalArgumentException.class));
        verify(records.getFirst(), never()).ack();
    }

    @Test
    void shouldNackInvalidecordsWithoutInsertion() {
        var batchElements = new ArrayList<Participation>();
        var invalidParticipation = new Participation(null, "player", "draw", Instant.EPOCH, null);
        batchElements.add(invalidParticipation);
        poll(batchElements);
        consume().toCompletableFuture().join();
        verifyNoInteractions(collection);
        verify(records.getFirst()).nack(isA(IllegalArgumentException.class));
        verify(records.getFirst(), never()).ack();
    }

    @Test
    void shouldAckValidParticipationsGivenInvalidBatchParticipations() {
        var batchElements = new ArrayList<Participation>();
        batchElements.add(null);
        batchElements.add(null);
        batchElements.add(null);
        batchElements.add(FIRST);
        batchElements.add(SECOND);

        poll(batchElements);

        when(collection.insertMany(anyList(), any())).thenThrow(bulkResult(1,
                new BulkWriteError(121, "invalid", new BsonDocument(), 0)));

        consume().toCompletableFuture().join();

        verify(records.get(0)).nack(isA(IllegalArgumentException.class));
        verify(records.get(1)).nack(isA(IllegalArgumentException.class));
        verify(records.get(2)).nack(isA(IllegalArgumentException.class));
        verify(records.get(3)).nack(isA(MongoException.class));
        verify(records.get(4)).ack();
    }

    @Test
    void emptyBatch() {
        poll(new ArrayList<>());
        consume().toCompletableFuture().join();
        verifyNoInteractions(collection);
        // Pas sur de ça ???
        verify(batch, never()).ack();
    }

    @Test
    void shouldNackAllRecords() {
        var batchElements = new ArrayList<Participation>();
        batchElements.add(null);
        batchElements.add(null);
        poll(batchElements);

        consume().toCompletableFuture().join();

        verifyNoInteractions(collection);

        for (var record : records) verify(record).nack(isA(IllegalArgumentException.class));

        verify(batch, never()).ack();
    }

    @Test
    void shouldRejectsDuplicateRecord() {
        var batchElements = new ArrayList<Participation>();
        batchElements.add(FIRST);
        batchElements.add(FIRST);
        poll(batchElements);
        when(collection.insertMany(anyList(), any()))
                .thenThrow(bulkResult(1, new BulkWriteError(11000, "duplicate", new BsonDocument(), 1)));

        consume().toCompletableFuture().join();

        verify(records.getFirst()).ack();
        verify(records.getFirst(), never()).nack(any());
        verify(records.getLast()).nack(isA(MongoException.class));
        verify(collection).insertMany(anyList(), any());
        verifyNoMoreInteractions(collection);
    }

    @Test
    void shouldThrowExceptionUnvailableDB() {
        var batchElements = new ArrayList<Participation>();
        batchElements.add(FIRST);
        poll(batchElements);

        when(collection.insertMany(anyList(), any())).thenThrow(new MongoTimeoutException("db Indisponible"));

        assertThrows(RuntimeException.class, () -> consume().toCompletableFuture().join());

        verify(batch, never()).ack();
        verify(records.getFirst(), never()).ack();
        verify(records.getFirst(), never()).nack(any());
    }

    private CompletionStage<Void> consume() {
        var client = mock(MongoClient.class);
        var database = mock(MongoDatabase.class);
        when(client.getDatabase("db")).thenReturn(database);
        when(database.getCollection("participations", Participation.class)).thenReturn(collection);
        return new ParticipationConsumer(new PersistenceService(client, "db")).consume(batch);
    }

    private void poll(List<Participation> payloads) {
        for (var payload : payloads) {
            KafkaRecord<String, Participation> record = mock(KafkaRecord.class);
            when(record.getPayload()).thenReturn(payload);
            when(record.ack()).thenReturn(CompletableFuture.completedFuture(null));
            when(record.nack(any())).thenReturn(CompletableFuture.completedFuture(null));
            records.add(record);
        }
        when(batch.getRecords()).thenReturn(records);
    }

    private MongoBulkWriteException bulkResult(int inserted, BulkWriteError... errors) {
        return new MongoBulkWriteException(BulkWriteResult.acknowledged(inserted, 0, 0, 0, List.of(), List.of()),
                List.of(errors), null, new ServerAddress(), Set.of());
    }
}
