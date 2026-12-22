package org.fdj.api.service;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import jakarta.enterprise.context.ApplicationScoped;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.fdj.api.dto.DrawStatistics;
import org.fdj.api.dto.DrawWinners;
import org.fdj.api.dto.UserParticipations;
import org.fdj.api.dto.UserStatistics;
import org.fdj.model.*;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static com.mongodb.client.model.Accumulators.sum;
import static com.mongodb.client.model.Aggregates.group;
import static com.mongodb.client.model.Aggregates.match;
import static com.mongodb.client.model.Filters.*;
import static com.mongodb.client.model.Sorts.descending;

@ApplicationScoped
public class ParticipationService {
    private final MongoCollection<Participation> collection;

    public ParticipationService(MongoClient client,
            @ConfigProperty(name = "quarkus.mongodb.database") String database) {
        collection = client.getDatabase(database).getCollection("participations", Participation.class);
    }

    public UserParticipations userParticipations(String userId) {
        return new UserParticipations(findParticipations(eq("userId", userId)));
    }

    public DrawWinners winners(String drawId) {
        return new DrawWinners(findParticipations(and(eq("drawId", drawId), eq("winning", true))));
    }

    private List<Participation> findParticipations(Bson filter) {
        return collection.find(filter)
                .sort(descending("participatedAt", "_id"))
                .maxTime(5, TimeUnit.SECONDS)
                .into(new ArrayList<>());
    }

    public UserStatistics userStatistics(String userId) {
        var counts = statistics(eq("userId", userId));
        return new UserStatistics(userId, counts.total(), counts.winning(), counts.winningRate());
    }

    public DrawStatistics drawStatistics(String drawId) {
        var counts = statistics(eq("drawId", drawId));
        return new DrawStatistics(drawId, counts.total(), counts.winning(), counts.winningRate());
    }

    private Counts statistics(Bson filter) {
        var winningCondition = new Document("$cond", List.of("$winning", 1, 0));
        var pipeline = List.of(match(filter),
                group(null, sum("total", 1), sum("winning", winningCondition)));
        var result = collection.aggregate(pipeline, Document.class)
                .maxTime(5, TimeUnit.SECONDS)
                .first();
        if (result == null) {
            return new Counts(0, 0);
        }
        long total = result.get("total", Number.class).longValue();
        long winning = result.get("winning", Number.class).longValue();
        return new Counts(total, winning);
    }

    private record Counts(long total, long winning) {
        double winningRate() {
            return total == 0 ? 0 : (double) winning / total;
        }
    }
}
