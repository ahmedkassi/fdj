package org.fdj.model;

import io.quarkus.mongodb.panache.common.MongoEntity;
import org.bson.codecs.pojo.annotations.BsonId;

import java.time.Instant;

@MongoEntity(collection = "participations")
public record Participation(@BsonId String participationId, String userId, String drawId,
                            Instant participatedAt,
                            Boolean winning) {

    public boolean valid() {
        return participationId != null
                && !participationId.isEmpty()
                && participationId.length() < 200
                && userId != null
                && !userId.isEmpty()
                && drawId != null
                && !drawId.isEmpty()
                && participatedAt != null
                && winning != null;
    }
}
