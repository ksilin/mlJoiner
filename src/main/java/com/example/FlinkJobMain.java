package com.example;

import com.example.avro.ManufacturingData;
import com.example.config.FlinkConfig;
import com.example.kafka.KafkaSinkFactory;
import com.example.kafka.MultiSourceKafkaFactory;
import com.example.pipeline.ManufacturingDataPipeline;
import com.example.processor.ManufacturingDataProcessor;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.formats.avro.registry.confluent.ConfluentRegistryAvroDeserializationSchema;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;

/**
 * Main class for Flink deployment (without Quarkus runtime).
 * This creates a plain Flink job that can be submitted to a Flink cluster.
 */
public class FlinkJobMain {
    
    private static final Logger log = LoggerFactory.getLogger(FlinkJobMain.class);
    
    public static void main(String[] args) throws Exception {
        log.info("Starting Manufacturing Data Processing Flink Job");
        
        // Create Flink execution environment
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        
        // Create configuration (using defaults or system properties)
        FlinkConfig config = createConfig();
        
        // Create processor (we'll create sink factory with manual dependency injection)
        ManufacturingDataProcessor processor = new ManufacturingDataProcessor();
        KafkaSinkFactory sinkFactory = createSinkFactory(config);
        
        // Create pipeline
        ManufacturingDataPipeline pipeline = new ManufacturingDataPipeline(config, processor, sinkFactory);
        
        // Create multi-source Kafka factory (without dependency injection)
        MultiSourceKafkaFactory sourceFactory = createMultiSourceFactory(config);
        
        // Build and execute pipeline
        DataStream<?> result = pipeline.createHttpApiPipeline(env, sourceFactory);
        
        log.info("Executing Manufacturing Data Processing job");
        env.execute("Manufacturing Data Processing with HTTP API");
    }
    
    /**
     * Create configuration from system properties or defaults.
     */
    private static FlinkConfig createConfig() {
        return new FlinkConfig() {
            @Override
            public String bootstrapServers() {
                return System.getProperty("flink.job.bootstrap-servers", "localhost:9092");
            }
            
            @Override
            public String schemaRegistryUrl() {
                return System.getProperty("flink.job.schema-registry-url", "http://localhost:8081");
            }
            
            @Override
            public String sourceTopic() {
                return System.getProperty("flink.job.source-topic", "manufacturing-data");
            }
            
            @Override
            public String sinkTopic() {
                return System.getProperty("flink.job.sink-topic", "enriched-manufacturing-data");
            }
            
            @Override
            public String successTopic() {
                return System.getProperty("flink.job.success-topic", "manufacturing-success");
            }
            
            @Override
            public String dlqTopic() {
                return System.getProperty("flink.job.dlq-topic", "manufacturing-dlq");
            }
            
            @Override
            public String historianTopic() {
                return System.getProperty("flink.job.historian-topic", "historian-data-topic");
            }
            
            @Override
            public String dmoTopic() {
                return System.getProperty("flink.job.dmo-topic", "dmo-data-topic");
            }
            
            @Override
            public SchemaRegistryConfig schemaRegistry() {
                return new SchemaRegistryConfig() {
                    @Override
                    public String url() {
                        return System.getProperty("flink.job.schema-registry.url", "http://localhost:8081");
                    }
                };
            }
            
            @Override
            public String consumerGroup() {
                return System.getProperty("flink.job.consumer-group", "manufacturing-processor");
            }
            
            @Override
            public Integer parallelism() {
                return Integer.parseInt(System.getProperty("flink.job.parallelism", "2"));
            }
            
            @Override
            public HttpApiConfig httpApi() {
                return new HttpApiConfig() {
                    @Override
                    public String url() {
                        return System.getProperty("flink.job.http-api.url", "http://localhost:8080/api/process");
                    }
                    
                    @Override
                    public Integer timeoutSeconds() {
                        return Integer.parseInt(System.getProperty("flink.job.http-api.timeout-seconds", "2"));
                    }
                    
                    @Override
                    public Integer maxRetries() {
                        return Integer.parseInt(System.getProperty("flink.job.http-api.max-retries", "1"));
                    }
                    
                    @Override
                    public String authUsername() {
                        return System.getProperty("flink.job.http-api.auth-username", "api-user");
                    }
                    
                    @Override
                    public String authPassword() {
                        return System.getProperty("flink.job.http-api.auth-password", "api-pass");
                    }
                    
                    @Override
                    public Integer parallelism() {
                        return Integer.parseInt(System.getProperty("flink.job.http-api.parallelism", "2"));
                    }
                    
                    @Override
                    public Integer capacity() {
                        return Integer.parseInt(System.getProperty("flink.job.http-api.capacity", "10"));
                    }
                };
            }
        };
    }
    
    /**
     * Create KafkaSinkFactory with manual dependency injection.
     */
    private static KafkaSinkFactory createSinkFactory(FlinkConfig config) {
        KafkaSinkFactory factory = new KafkaSinkFactory();
        // Manually inject config using reflection or a setter
        try {
            java.lang.reflect.Field configField = KafkaSinkFactory.class.getDeclaredField("config");
            configField.setAccessible(true);
            configField.set(factory, config);
            return factory;
        } catch (Exception e) {
            throw new RuntimeException("Failed to inject config into KafkaSinkFactory", e);
        }
    }
    
    /**
     * Create Kafka source for ManufacturingData without dependency injection.
     */
    private static KafkaSource<ManufacturingData> createKafkaSource(FlinkConfig config) {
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
    
    /**
     * Create MultiSourceKafkaFactory with manual dependency injection.
     */
    private static MultiSourceKafkaFactory createMultiSourceFactory(FlinkConfig config) {
        MultiSourceKafkaFactory factory = new MultiSourceKafkaFactory(config);
        return factory;
    }
}