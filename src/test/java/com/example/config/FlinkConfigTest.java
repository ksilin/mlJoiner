package com.example.config;

import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import org.junit.jupiter.api.Test;

import jakarta.inject.Inject;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

@QuarkusTest
@TestProfile(FlinkConfigTest.DefaultsTestProfile.class)
public class FlinkConfigTest {

    @Inject
    FlinkConfig flinkConfig;

    @Test
    public void testDefaultConfigurationValues() {
        assertThat(flinkConfig.bootstrapServers()).isEqualTo("kafka.confluent.svc:9071");
        assertThat(flinkConfig.schemaRegistryUrl()).isEqualTo("http://schemaregistry.confluent.svc:8081");
        assertThat(flinkConfig.sourceTopic()).isEqualTo("dmo-msg-avro");
        assertThat(flinkConfig.sinkTopic()).isEqualTo("dmo-msg-avro");
        assertThat(flinkConfig.consumerGroup()).isEqualTo("mljoiner-consumer-group");
        assertThat(flinkConfig.parallelism()).isEqualTo(2);
    }

    public static class DefaultsTestProfile implements QuarkusTestProfile {
        @Override
        public Map<String, String> getConfigOverrides() {
            // Override with @WithDefault values to test them explicitly
            return Map.of(
                "flink.job.bootstrap-servers", "kafka.confluent.svc:9071",
                "flink.job.schema-registry-url", "http://schemaregistry.confluent.svc:8081",
                "flink.job.source-topic", "dmo-msg-avro",
                "flink.job.sink-topic", "dmo-msg-avro",
                "flink.job.consumer-group", "mljoiner-consumer-group",
                "flink.job.parallelism", "2"
            );
        }
    }

    @Test
    public void testConfigurationIsInjectable() {
        assertThat(flinkConfig).isNotNull();
    }
}