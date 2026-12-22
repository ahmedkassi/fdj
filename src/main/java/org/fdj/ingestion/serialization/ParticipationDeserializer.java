package org.fdj.ingestion.serialization;

import io.quarkus.kafka.client.serialization.ObjectMapperDeserializer;
import org.fdj.model.Participation;

public class ParticipationDeserializer extends ObjectMapperDeserializer<Participation> {
    public ParticipationDeserializer() {
        super(Participation.class);
    }
}
