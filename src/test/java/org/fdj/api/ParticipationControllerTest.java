package org.fdj.api;

import com.mongodb.client.*;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.fdj.api.dto.DrawStatistics;
import org.fdj.api.dto.UserStatistics;
import org.fdj.model.*;
import org.fdj.api.service.ParticipationService;
import org.jspecify.annotations.NonNull;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.IntStream;

import static com.mongodb.client.model.Filters.and;
import static com.mongodb.client.model.Filters.eq;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.*;

class ParticipationControllerTest {
    private final ParticipationController controller = new ParticipationController();
    private final MongoCollection<Participation> collection = mock(MongoCollection.class);

    ParticipationControllerTest() {
        var client = mock(MongoClient.class);
        var db = mock(MongoDatabase.class);
        when(client.getDatabase("test")).thenReturn(db);
        when(db.getCollection("participations", Participation.class)).thenReturn(collection);
        controller.participationService = new ParticipationService(client, "test");
    }

    @Test
    void shouldReturnsAllUserParticipations() {
        var participations = sampleParticipations("u1", 10);

        FindIterable<Participation> query = mock(FindIterable.class, RETURNS_SELF);
        when(collection.find(eq("userId", "u1"))).thenReturn(query);
        doReturn(participations).when(query).into(anyList());

        assertEquals(participations, controller.userParticipations("u1").items());
    }



    @Test
    void shouldReturnsuserStatistics() {
        AggregateIterable<Document> query = mock(AggregateIterable.class, RETURNS_SELF);
        when(collection.aggregate(anyList(), org.mockito.ArgumentMatchers.eq(Document.class))).thenReturn(query);

        when(query.first()).thenReturn(new Document("total", 4L).append("winning", 1));

        assertEquals(new UserStatistics("u1", 4, 1, 0.25),
                controller.userStatistics("u1"));
    }

    @Test
    void shouldReturnsZeroStatistics() {
        AggregateIterable<Document> query = mock(AggregateIterable.class, RETURNS_SELF);
        when(collection.aggregate(anyList(), org.mockito.ArgumentMatchers.eq(Document.class))).thenReturn(query);

        when(query.first()).thenReturn(null);

        assertEquals(new DrawStatistics("d1", 0, 0, 0),
                controller.drawStatistics("d1"));
    }

    @Test
    void shouldReturnsDrawWinners() {
        var participations = sampleParticipations("u1", 10);

        FindIterable<Participation> query = mock(FindIterable.class, RETURNS_SELF);
        when(collection.find(and(eq("drawId", "d1"), eq("winning", true)))).thenReturn(query);
        doReturn(participations).when(query).into(anyList());

        assertEquals(participations, controller.winners("d1").items());
    }

    private static List<Participation> sampleParticipations(String userId, int size) {
        var items = new ArrayList<Participation>();
        for (int i = 0; i < size; i++) {
            items.add(new Participation("p" + i, userId, "d1", Instant.EPOCH, true));
        }
        return items;
    }

}
