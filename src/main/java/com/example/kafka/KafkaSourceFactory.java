package com.example.kafka;

import com.example.avro.ManufacturingData;
import com.example.config.FlinkConfig;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.formats.avro.registry.confluent.ConfluentRegistryAvroDeserializationSchema;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import java.util.Map;

@ApplicationScoped
public class KafkaSourceFactory {
    
    @Inject
    FlinkConfig config;
    
    public KafkaSource<ManufacturingData> createManufacturingDataSource() {
        Map<String, String> registryConfig = Map.of(
            "specific.avro.reader", "true",
            "key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer"
        );
        
        return KafkaSource.<ManufacturingData>builder()
            .setBootstrapServers(config.bootstrapServers())
            .setTopics(config.sourceTopic())
            .setGroupId(config.consumerGroup())
            .setClientIdPrefix("mljoiner-consumer")
            .setProperty("interceptor.classes", "io.confluent.monitoring.clients.interceptor.MonitoringConsumerInterceptor")
            .setDeserializer(KafkaRecordDeserializationSchema.valueOnly(
                ConfluentRegistryAvroDeserializationSchema.forSpecific(
                    ManufacturingData.class, 
                    config.schemaRegistryUrl(), 
                    5, // max cached schemas
                    registryConfig
                )
            ))
            .setStartingOffsets(OffsetsInitializer.latest())
            .build();
    }
}