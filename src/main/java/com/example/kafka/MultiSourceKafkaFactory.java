package com.example.kafka;

import com.example.avro.DmoData;
import com.example.avro.HistorianData;
import com.example.avro.ManufacturingData;
import com.example.config.FlinkConfig;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.formats.avro.registry.confluent.ConfluentRegistryAvroDeserializationSchema;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

/**
 * Factory for creating Kafka sources for multiple data streams:
 * - Manufacturing Data (existing)
 * - Historian Data (time-series sensor data)
 * - DMO Data (production order data)
 */
@ApplicationScoped
public class MultiSourceKafkaFactory {
    
    private final FlinkConfig config;
    
    @Inject
    public MultiSourceKafkaFactory(FlinkConfig config) {
        this.config = config;
    }
    
    /**
     * Create Kafka source for Manufacturing Data (existing)
     */
    public KafkaSource<ManufacturingData> createManufacturingDataSource() {
        DeserializationSchema<ManufacturingData> deserializer = ConfluentRegistryAvroDeserializationSchema
                .forSpecific(ManufacturingData.class, config.schemaRegistry().url());

        return KafkaSource.<ManufacturingData>builder()
                .setBootstrapServers(config.bootstrapServers())
                .setTopics(config.sourceTopic())
                .setGroupId(config.consumerGroup())
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(deserializer)
                .build();
    }
    
    /**
     * Create Kafka source for Historian Data
     */
    public KafkaSource<HistorianData> createHistorianDataSource() {
        DeserializationSchema<HistorianData> deserializer = ConfluentRegistryAvroDeserializationSchema
                .forSpecific(HistorianData.class, config.schemaRegistry().url());

        return KafkaSource.<HistorianData>builder()
                .setBootstrapServers(config.bootstrapServers())
                .setTopics(config.historianTopic())
                .setGroupId(config.consumerGroup() + "-historian")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(deserializer)
                .build();
    }
    
    /**
     * Create Kafka source for DMO Data
     */
    public KafkaSource<DmoData> createDmoDataSource() {
        DeserializationSchema<DmoData> deserializer = ConfluentRegistryAvroDeserializationSchema
                .forSpecific(DmoData.class, config.schemaRegistry().url());

        return KafkaSource.<DmoData>builder()
                .setBootstrapServers(config.bootstrapServers())
                .setTopics(config.dmoTopic())
                .setGroupId(config.consumerGroup() + "-dmo")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(deserializer)
                .build();
    }
}