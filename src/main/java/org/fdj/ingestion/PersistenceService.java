package org.fdj.ingestion;

import com.mongodb.MongoBulkWriteException;
import com.mongodb.MongoException;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.InsertManyOptions;
import io.smallrye.reactive.messaging.kafka.KafkaRecordBatch;
import jakarta.enterprise.context.ApplicationScoped;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.fdj.model.Participation;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;

@ApplicationScoped
public class PersistenceService {
    private final MongoCollection<Participation> collection;
    private static final InsertManyOptions UNORDERED = new InsertManyOptions().ordered(false);

    public PersistenceService(MongoClient client, @ConfigProperty(name = "quarkus.mongodb.database") String database) {
        collection = client.getDatabase(database).getCollection("participations", Participation.class);
    }

    public Map<Integer, Throwable> insert(KafkaRecordBatch<String, Participation> batch) {
        var records = batch.getRecords();
        var payloads = new ArrayList<Participation>(records.size());
        var originalIndexes = new int[records.size()];
        var failures = new HashMap<Integer, Throwable>();
        for (int i = 0; i < records.size(); i++) {
            var payload = records.get(i).getPayload();
            if (payload == null || !payload.valid()) {
                failures.put(i, new IllegalArgumentException("Invalid participation payload"));
                continue;
            }
            originalIndexes[payloads.size()] = i;
            payloads.add(payload);
        }
        if (payloads.isEmpty()) return failures;
        try {
            collection.insertMany(payloads, UNORDERED);
        } catch (MongoBulkWriteException error) {
            if (!hasOnlyIndexedFailures(error, payloads.size())) throw error;
            for (var failure : error.getWriteErrors()) {
                int index = originalIndexes[failure.getIndex()];
                failures.put(index, new MongoException(failure.getCode(), failure.getMessage()));
            }
        }
        return failures;
    }

    private boolean hasOnlyIndexedFailures(MongoBulkWriteException error, int submitted) {
        return error.getWriteConcernError() == null
                && !error.getWriteErrors().isEmpty()
                && error.getWriteResult().getInsertedCount() + error.getWriteErrors().size() == submitted;
    }
}
