package com.example.config;

import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithDefault;

/**
 * Flink job configuration using Quarkus @ConfigMapping.
 * 
 * - Properties can be overridden with environment variables using MicroProfile Config rules
 * - Convert property names to UPPERCASE and replace dots/dashes with underscores
 * - Examples:
 *   - flink.job.bootstrap-servers → FLINK_JOB_BOOTSTRAP_SERVERS
 *
 * Usage in Kubernetes:
 * - Set environment variables in ConfigMap or deployment spec
 * - Environment variables automatically override application.properties values
 */
@ConfigMapping(prefix = "flink.job")
public interface FlinkConfig {
    
    /**
     * Property: flink.job.bootstrap-servers
     * Environment Variable: FLINK_JOB_BOOTSTRAP_SERVERS
     */
    @WithDefault("kafka.confluent.svc:9071")
    String bootstrapServers();
    
    /**
     * Property: flink.job.schema-registry-url
     * Environment Variable: FLINK_JOB_SCHEMA_REGISTRY_URL
     */
    @WithDefault("http://schemaregistry.confluent.svc:8081")
    String schemaRegistryUrl();
    
    /**
     * Property: flink.job.source-topic
     * Environment Variable: FLINK_JOB_SOURCE_TOPIC
     */
    @WithDefault("dmo-msg-avro")
    String sourceTopic();
    
    /**
     * Property: flink.job.sink-topic
     * Environment Variable: FLINK_JOB_SINK_TOPIC  
     */
    @WithDefault("dmo-msg-avro")
    String sinkTopic();
    
    /**
     * Property: flink.job.consumer-group
     * Environment Variable: FLINK_JOB_CONSUMER_GROUP
     */
    @WithDefault("mljoiner-consumer-group")
    String consumerGroup();
    
    /**
     * Property: flink.job.parallelism
     * Environment Variable: FLINK_JOB_PARALLELISM
     */
    @WithDefault("2")
    Integer parallelism();
    
    /**
     * Property: flink.job.success-topic
     * Environment Variable: FLINK_JOB_SUCCESS_TOPIC
     */
    @WithDefault("manufacturing-data-success")
    String successTopic();
    
    /**
     * Property: flink.job.dlq-topic
     * Environment Variable: FLINK_JOB_DLQ_TOPIC
     */
    @WithDefault("manufacturing-data-dlq")
    String dlqTopic();
    
    /**
     * Property: flink.job.historian-topic
     * Environment Variable: FLINK_JOB_HISTORIAN_TOPIC
     */
    @WithDefault("historian-data-topic")
    String historianTopic();
    
    /**
     * Property: flink.job.dmo-topic
     * Environment Variable: FLINK_JOB_DMO_TOPIC
     */
    @WithDefault("dmo-data-topic")
    String dmoTopic();
    
    /**
     * Schema Registry configuration nested interface.
     */
    SchemaRegistryConfig schemaRegistry();
    
    /**
     * HTTP API configuration nested interface.
     */
    HttpApiConfig httpApi();
    
    /**
     * Nested configuration interface for Schema Registry settings.
     */
    interface SchemaRegistryConfig {
        
        /**
         * Property: flink.job.schema-registry.url
         * Environment Variable: FLINK_JOB_SCHEMA_REGISTRY_URL
         */
        @WithDefault("http://schemaregistry.confluent.svc:8081")
        String url();
    }
    
    /**
     * Nested configuration interface for HTTP API settings.
     */
    interface HttpApiConfig {
        
        /**
         * Property: flink.job.http-api.url
         * Environment Variable: FLINK_JOB_HTTP_API_URL
         */
        @WithDefault("http://localhost:8080/api/process")
        String url();
        
        /**
         * Property: flink.job.http-api.timeout-seconds
         * Environment Variable: FLINK_JOB_HTTP_API_TIMEOUT_SECONDS
         */
        @WithDefault("30")
        Integer timeoutSeconds();
        
        /**
         * Property: flink.job.http-api.max-retries
         * Environment Variable: FLINK_JOB_HTTP_API_MAX_RETRIES
         */
        @WithDefault("2")
        Integer maxRetries();
        
        /**
         * Property: flink.job.http-api.auth-username
         * Environment Variable: FLINK_JOB_HTTP_API_AUTH_USERNAME
         */
        @WithDefault("api-user")
        String authUsername();
        
        /**
         * Property: flink.job.http-api.auth-password
         * Environment Variable: FLINK_JOB_HTTP_API_AUTH_PASSWORD
         */
        @WithDefault("api-password")
        String authPassword();
        
        /**
         * Async function parallelism.
         * Property: flink.job.http-api.parallelism
         * Environment Variable: FLINK_JOB_HTTP_API_PARALLELISM
         */
        @WithDefault("10")
        Integer parallelism();
        
        /**
         * Async buffer size.
         * Property: flink.job.http-api.capacity
         * Environment Variable: FLINK_JOB_HTTP_API_CAPACITY
         */
        @WithDefault("100")
        Integer capacity();
    }
}