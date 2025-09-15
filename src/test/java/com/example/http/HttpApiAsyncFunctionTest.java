package com.example.http;

import com.example.avro.LogsheetValue;
import com.example.avro.ManufacturingData;
import com.example.config.FlinkConfig;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.shaded.guava31.com.google.common.net.HttpHeaders;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.client.WireMock;
import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusTest;
import org.apache.flink.streaming.api.functions.async.ResultFuture;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.AfterEach;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static com.github.tomakehurst.wiremock.client.WireMock.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Tests for HttpApiAsyncFunction using WireMock for HTTP mocking.
 */
@QuarkusTest
@QuarkusTestResource(WireMockTestResource.class)
public class HttpApiAsyncFunctionTest {
    
    private static final Logger log = LoggerFactory.getLogger(HttpApiAsyncFunctionTest.class);

    private WireMockServer wireMockServer;
    private HttpApiAsyncFunction asyncFunction;
    private FlinkConfig mockConfig;
    private ObjectMapper objectMapper;

    @Test
    void testSuccessfulHttpRequest() throws Exception {
        // Given: WireMock stub for successful response
        ApiResponse expectedResponse = new ApiResponse(true, 42);
        String responseJson = objectMapper.writeValueAsString(expectedResponse);
        
        stubFor(post(urlEqualTo("/api/process"))
            .willReturn(aResponse()
                .withStatus(200)
                .withHeader(HttpHeaders.CONTENT_TYPE, "application/json")
                .withBody(responseJson)
                .withFixedDelay(100))); // 100ms delay
        
        // Create test manufacturing data
        ManufacturingData testData = createTestData("TEST-001");
        
        // Initialize the async function
        asyncFunction.open(new org.apache.flink.configuration.Configuration());
        
        // When: Make async request
        CompletableFuture<List<EnrichedManufacturingData>> resultFuture = new CompletableFuture<>();
        ResultFuture<EnrichedManufacturingData> mockResultFuture = new TestResultFuture(resultFuture);
        
        asyncFunction.asyncInvoke(testData, mockResultFuture);
        
        // Then: Verify successful response
        await().atMost(5, TimeUnit.SECONDS)
            .until(() -> resultFuture.isDone() && !resultFuture.isCompletedExceptionally());
        
        List<EnrichedManufacturingData> results = resultFuture.get();
        assertThat(results).hasSize(1);
        
        EnrichedManufacturingData result = results.get(0);
        assertThat(result.isProcessingSuccess()).isTrue();
        assertThat(result.getOriginalData().getProcessOrderId()).isEqualTo("TEST-001");
        assertThat(result.getApiResponse().isSuccess()).isTrue();
        assertThat(result.getApiResponse().getProcessedValue()).isEqualTo(42);
        assertThat(result.getErrorMessage()).isNull();
        
        // Verify HTTP request was made
        verify(postRequestedFor(urlEqualTo("/api/process"))
            .withHeader(HttpHeaders.CONTENT_TYPE, containing("application/json"))
            .withHeader(HttpHeaders.AUTHORIZATION, matching("Basic .*")));
    }

    @Test
    void testHttpRequestWithRetry() throws Exception {
        // Given: WireMock stub that fails once, then succeeds
        ApiResponse expectedResponse = new ApiResponse(true, 123);
        String responseJson = objectMapper.writeValueAsString(expectedResponse);
        
        stubFor(post(urlEqualTo("/api/process"))
            .inScenario("Retry Test")
            .whenScenarioStateIs("Started")
            .willReturn(aResponse()
                .withStatus(500)
                .withFixedDelay(100))
            .willSetStateTo("First Failure"));
            
        stubFor(post(urlEqualTo("/api/process"))
            .inScenario("Retry Test")
            .whenScenarioStateIs("First Failure")
            .willReturn(aResponse()
                .withStatus(200)
                .withHeader(HttpHeaders.CONTENT_TYPE, "application/json")
                .withBody(responseJson)
                .withFixedDelay(100)));
        
        ManufacturingData testData = createTestData("RETRY-001");
        
        asyncFunction.open(new org.apache.flink.configuration.Configuration());
        
        // When: Make async request (should retry and eventually succeed)
        CompletableFuture<List<EnrichedManufacturingData>> resultFuture = new CompletableFuture<>();
        ResultFuture<EnrichedManufacturingData> mockResultFuture = new TestResultFuture(resultFuture);
        
        asyncFunction.asyncInvoke(testData, mockResultFuture);
        
        // Then: Should succeed after retries
        await().atMost(5, TimeUnit.SECONDS)
            .until(() -> resultFuture.isDone());
        
        List<EnrichedManufacturingData> results = resultFuture.get();
        assertThat(results).hasSize(1);
        
        EnrichedManufacturingData result = results.get(0);
        assertThat(result.isProcessingSuccess()).isTrue();
        assertThat(result.getApiResponse().getProcessedValue()).isEqualTo(123);
        
        // Verify 2 HTTP requests were made (1 failure + 1 success)
        verify(exactly(2), postRequestedFor(urlEqualTo("/api/process")));
    }

    @Test
    void testHttpRequestFailureAfterMaxRetries() throws Exception {
        // Given: WireMock stub that always returns 500
        stubFor(post(urlEqualTo("/api/process"))
            .willReturn(aResponse()
                .withStatus(500)
                .withBody("Internal Server Error")
                .withFixedDelay(100)));
        
        ManufacturingData testData = createTestData("FAIL-001");
        
        asyncFunction.open(new org.apache.flink.configuration.Configuration());
        
        // When: Make async request (should fail after max retries)
        CompletableFuture<List<EnrichedManufacturingData>> resultFuture = new CompletableFuture<>();
        ResultFuture<EnrichedManufacturingData> mockResultFuture = new TestResultFuture(resultFuture);
        
        asyncFunction.asyncInvoke(testData, mockResultFuture);
        
        // Then: Should fail after max retries
        await().atMost(5, TimeUnit.SECONDS)
            .until(() -> resultFuture.isDone());
        
        List<EnrichedManufacturingData> results = resultFuture.get();
        assertThat(results).hasSize(1);
        
        EnrichedManufacturingData result = results.get(0);
        assertThat(result.isProcessingSuccess()).isFalse();
        assertThat(result.getApiResponse()).isNull();
        assertThat(result.getErrorMessage()).contains("HTTP request failed after 2 attempts");
        
        // Verify 2 HTTP requests were made (initial + 1 retry)
        verify(exactly(2), postRequestedFor(urlEqualTo("/api/process")));
    }

    @Test
    void testHttpRequestTimeout() throws Exception {
        // Given: WireMock stub with long delay to simulate timeout
        stubFor(post(urlEqualTo("/api/process"))
            .willReturn(aResponse()
                .withStatus(200)
                .withFixedDelay(5000))); // 5 second delay (longer than 2s timeout)
        
        ManufacturingData testData = createTestData("TIMEOUT-001");
        
        asyncFunction.open(new org.apache.flink.configuration.Configuration());
        
        // When: Make async request (should timeout)
        CompletableFuture<List<EnrichedManufacturingData>> resultFuture = new CompletableFuture<>();
        ResultFuture<EnrichedManufacturingData> mockResultFuture = new TestResultFuture(resultFuture);
        
        asyncFunction.asyncInvoke(testData, mockResultFuture);
        
        // Then: Should fail due to timeout (wait longer for retries to complete)
        await().atMost(10, TimeUnit.SECONDS)
            .until(() -> resultFuture.isDone());
        
        List<EnrichedManufacturingData> results = resultFuture.get();
        assertThat(results).hasSize(1);
        
        EnrichedManufacturingData result = results.get(0);
        assertThat(result.isProcessingSuccess()).isFalse();
        assertThat(result.getApiResponse()).isNull();
        assertThat(result.getErrorMessage()).contains("timed out");
        
        // At least one HTTP request should have been made
        verify(moreThan(0), postRequestedFor(urlEqualTo("/api/process")));
    }

    /**
     * Helper method to create test ManufacturingData with proper field structure.
     */
    private ManufacturingData createTestData(String processOrderId) {
        ManufacturingData data = new ManufacturingData();
        data.setProcessOrderId(processOrderId);
        data.setLineName("Test Line");
        data.setEquipmentName("Test Equipment");
        data.setTriggerTimeUtc(Instant.now());
        data.setMaterialId("MATERIAL-123");
        data.setLotCode("LOT-456");
        data.setBatchNumber(1);
        data.setBatchWeight(100.5);
        
        // Create some sample logsheet values
        LogsheetValue tempValue = new LogsheetValue();
        tempValue.setId("TEMP");
        tempValue.setValue("25.5");
        
        LogsheetValue pressureValue = new LogsheetValue();
        pressureValue.setId("PRESSURE");
        pressureValue.setValue("101.3");
        
        data.setLogsheetValues(List.of(tempValue, pressureValue));
        
        return data;
    }

    @BeforeEach
    void setUp() {
        // Start WireMock server on a random port
        wireMockServer = new WireMockServer(0);
        wireMockServer.start();
        WireMock.configureFor("localhost", wireMockServer.port());

        objectMapper = new ObjectMapper();

        // Create mock config pointing to WireMock server
        mockConfig = new FlinkConfig() {
            @Override
            public String bootstrapServers() { return "localhost:9092"; }

            @Override
            public String schemaRegistryUrl() { return "http://localhost:8081"; }

            @Override
            public String sourceTopic() { return "source"; }

            @Override
            public String sinkTopic() { return "sink"; }

            @Override
            public String successTopic() { return "success"; }

            @Override
            public String dlqTopic() { return "dlq"; }

            @Override
            public String historianTopic() {
                return "historian-topic";
            }

            @Override
            public String dmoTopic() {
                return "dmo-topic";
            }

            @Override
            public SchemaRegistryConfig schemaRegistry() {
                return null;
            }

            @Override
            public String consumerGroup() { return "test-group"; }

            @Override
            public Integer parallelism() { return 2; }

            @Override
            public HttpApiConfig httpApi() {
                return new HttpApiConfig() {
                    @Override
                    public String url() {
                        return "http://localhost:" + wireMockServer.port() + "/api/process";
                    }

                    @Override
                    public Integer timeoutSeconds() { return 2; }

                    @Override
                    public Integer maxRetries() { return 1; }

                    @Override
                    public String authUsername() { return "testuser"; }

                    @Override
                    public String authPassword() { return "testpass"; }

                    @Override
                    public Integer parallelism() { return 2; }

                    @Override
                    public Integer capacity() { return 10; }
                };
            }
        };

        asyncFunction = new HttpApiAsyncFunction(mockConfig);
    }

    @AfterEach
    void tearDown() {
        if (wireMockServer != null && wireMockServer.isRunning()) {
            wireMockServer.stop();
        }

        try {
            if (asyncFunction != null) {
                asyncFunction.close();
            }
        } catch (Exception e) {
            log.warn("Error closing async function", e);
        }
    }

    /**
     * Test implementation of ResultFuture for unit testing.
     */
    private static class TestResultFuture implements ResultFuture<EnrichedManufacturingData> {
        private final CompletableFuture<List<EnrichedManufacturingData>> future;
        
        public TestResultFuture(CompletableFuture<List<EnrichedManufacturingData>> future) {
            this.future = future;
        }
        
        @Override
        public void complete(java.util.Collection<EnrichedManufacturingData> result) {
            List<EnrichedManufacturingData> list = new java.util.ArrayList<>(result);
            future.complete(list);
        }
        
        @Override
        public void completeExceptionally(Throwable error) {
            future.completeExceptionally(error);
        }
    }
}