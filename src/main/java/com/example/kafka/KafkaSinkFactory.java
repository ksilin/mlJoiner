package com.example.kafka;

import com.example.avro.ManufacturingData;
import com.example.config.FlinkConfig;
import com.example.http.EnrichedManufacturingData;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.formats.avro.registry.confluent.ConfluentRegistryAvroSerializationSchema;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

@ApplicationScoped
public class KafkaSinkFactory {
    
    @Inject
    FlinkConfig config;
    
    private final ObjectMapper objectMapper = new ObjectMapper();
    
    /**
     * Creates the original manufacturing data sink (legacy).
     */
    public KafkaSink<ManufacturingData> createManufacturingDataSink() {
        return KafkaSink.<ManufacturingData>builder()
            .setBootstrapServers(config.bootstrapServers())
            .setProperty("interceptor.classes", "io.confluent.monitoring.clients.interceptor.MonitoringProducerInterceptor")
            .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
            .setRecordSerializer(
                KafkaRecordSerializationSchema.builder()
                    .setValueSerializationSchema(
                        ConfluentRegistryAvroSerializationSchema.forSpecific(
                            ManufacturingData.class,
                            "manufacturing-data-value", // subject name
                            config.schemaRegistryUrl()
                        )
                    )
                    .setTopic(config.sinkTopic())
                    .build()
            )
            .build();
    }
    
    /**
     * Creates a sink for successfully processed records.
     * These contain both the original data and the API response.
     */
    public KafkaSink<EnrichedManufacturingData> createSuccessTopicSink() {
        return KafkaSink.<EnrichedManufacturingData>builder()
            .setBootstrapServers(config.bootstrapServers())
            .setProperty("interceptor.classes", "io.confluent.monitoring.clients.interceptor.MonitoringProducerInterceptor")
            .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
            .setRecordSerializer(
                KafkaRecordSerializationSchema.builder()
                    .setValueSerializationSchema(
                        (EnrichedManufacturingData element) -> {
                            try {
                                // Serialize the enriched data as JSON
                                return objectMapper.writeValueAsString(element).getBytes();
                            } catch (JsonProcessingException e) {
                                throw new RuntimeException("Failed to serialize enriched manufacturing data", e);
                            }
                        }
                    )
                    .setTopic(config.successTopic())
                    .build()
            )
            .build();
    }
    
    /**
     * Creates a sink for failed records (Dead Letter Queue).
     * These contain the original data and error information.
     */
    public KafkaSink<EnrichedManufacturingData> createDlqTopicSink() {
        return KafkaSink.<EnrichedManufacturingData>builder()
            .setBootstrapServers(config.bootstrapServers())
            .setProperty("interceptor.classes", "io.confluent.monitoring.clients.interceptor.MonitoringProducerInterceptor")
            .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
            .setRecordSerializer(
                KafkaRecordSerializationSchema.builder()
                    .setValueSerializationSchema(
                        (EnrichedManufacturingData element) -> {
                            try {
                                // Serialize the failed data with error message as JSON
                                return objectMapper.writeValueAsString(element).getBytes();
                            } catch (JsonProcessingException e) {
                                throw new RuntimeException("Failed to serialize failed manufacturing data", e);
                            }
                        }
                    )
                    .setTopic(config.dlqTopic())
                    .build()
            )
            .build();
    }
}