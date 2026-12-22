package org.fdj.model;

import io.quarkus.mongodb.panache.common.MongoEntity;
import org.bson.codecs.pojo.annotations.BsonId;

import java.time.Instant;

@MongoEntity(collection = "participations")
public record Participation(@BsonId String participationId, String userId, String drawId,
                            Instant participatedAt,
                            Boolean winning) {
}
