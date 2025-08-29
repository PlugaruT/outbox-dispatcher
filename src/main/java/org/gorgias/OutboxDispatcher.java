package org.gorgias;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.cloudevents.CloudEvent;
import io.cloudevents.jackson.JsonFormat;
import io.cloudevents.kafka.CloudEventSerializer;
import io.cloudevents.kafka.PartitionKeyExtensionInterceptor;
import io.debezium.runtime.Capturing;
import io.debezium.runtime.CapturingEvent;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import jakarta.enterprise.context.ApplicationScoped;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;

@ApplicationScoped
public class OutboxDispatcher {

    private final Logger logger = LoggerFactory.getLogger(OutboxDispatcher.class);
    private final ObjectMapper objectMapper = new ObjectMapper();
    
    {
        // Register CloudEvents JSON format for proper serialization/deserialization
        objectMapper.registerModule(JsonFormat.getCloudEventJacksonModule());
    }
    
    private KafkaProducer<String, CloudEvent> producer;
    
    @ConfigProperty(name = "kafka.bootstrap.servers")
    String bootstrapServers;
    
    @ConfigProperty(name = "kafka.client.id")
    String clientId;
    
    @ConfigProperty(name = "kafka.acks")
    String acks;
    
    @ConfigProperty(name = "kafka.retries")
    int retries;
    
    @ConfigProperty(name = "kafka.batch.size")
    int batchSize;
    
    @ConfigProperty(name = "kafka.linger.ms")
    int lingerMs;
    
    @ConfigProperty(name = "kafka.buffer.memory")
    long bufferMemory;
    
    @ConfigProperty(name = "kafka.key.serializer")
    String keySerializer;
    
    @ConfigProperty(name = "kafka.value.serializer")
    String valueSerializer;
    
    @PostConstruct
    public void init() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.CLIENT_ID_CONFIG, clientId);
        props.put(ProducerConfig.ACKS_CONFIG, acks);
        props.put(ProducerConfig.RETRIES_CONFIG, retries);
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, batchSize);
        props.put(ProducerConfig.LINGER_MS_CONFIG, lingerMs);
        props.put(ProducerConfig.BUFFER_MEMORY_CONFIG, bufferMemory);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, keySerializer);
        props.put(ProducerConfig.INTERCEPTOR_CLASSES_CONFIG, PartitionKeyExtensionInterceptor.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, CloudEventSerializer.class.getName());
        
        producer = new KafkaProducer<>(props);
        logger.info("Kafka producer initialized with bootstrap servers: {}", bootstrapServers);
    }

    @Capturing()
    public void outboxEvents(CapturingEvent<OutboxRow> event) throws Exception {
        CloudEvent cloudEvent = parseCloudEvent(event.record());
        logger.info("Parsed CloudEvent with ID: {} and type: {}", cloudEvent.getId(), cloudEvent.getType());
        
        // Route the CloudEvent to the appropriate topic
        routeToTopic(cloudEvent);
    }
    
    private CloudEvent parseCloudEvent(OutboxRow outboxRow) throws Exception {
        return objectMapper.readValue(outboxRow.data(), CloudEvent.class);
    }
    
    private void routeToTopic(CloudEvent cloudEvent) {
        try {
            String topic = cloudEvent.getType();

            ProducerRecord<String, CloudEvent> kafkaRecord = new ProducerRecord<>(topic, cloudEvent);
            
            producer.send(kafkaRecord, (metadata, exception) -> {
                if (exception != null) {
                    logger.error("Failed to send CloudEvent {} to topic {}: {}", 
                            cloudEvent.getId(), topic, exception.getMessage(), exception);
                } else {
                    logger.info("Successfully sent CloudEvent {} to topic {} at partition {} with offset {}", 
                            cloudEvent.getId(), metadata.topic(), metadata.partition(), metadata.offset());
                }
            });
            
        } catch (Exception e) {
            logger.error("Error routing CloudEvent {} to topic: {}", 
                    cloudEvent.getId(), e.getMessage(), e);
        }
    }
    
    @PreDestroy
    public void cleanup() {
        if (producer != null) {
            logger.info("Closing Kafka producer");
            producer.close();
        }
    }
}
