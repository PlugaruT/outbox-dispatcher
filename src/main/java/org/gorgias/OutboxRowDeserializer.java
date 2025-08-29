package org.gorgias;

import io.quarkus.debezium.engine.deserializer.ObjectMapperDeserializer;

public class OutboxRowDeserializer extends ObjectMapperDeserializer<OutboxRow> {
    public OutboxRowDeserializer() {
        super(OutboxRow.class);
    }
}
