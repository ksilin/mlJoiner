package com.example.http;

import com.example.avro.ManufacturingData;
import com.example.config.FlinkConfig;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.async.ResultFuture;
import org.apache.flink.streaming.api.functions.async.RichAsyncFunction;
import org.apache.flink.shaded.guava31.com.google.common.net.HttpHeaders;
import okhttp3.*;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Collections;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * Base class for HTTP API async functions providing common functionality like:
 * - HTTP client configuration and management
 * - Authentication header handling
 * - Retry logic with exponential backoff
 * - Error handling and timeout management
 */
@Slf4j
public abstract class BaseHttpApiAsyncFunction<T> extends RichAsyncFunction<ManufacturingData, T> {
    
    protected transient OkHttpClient httpClient;
    protected FlinkConfig.HttpApiConfig apiConfig;
    protected String basicAuthHeader;
    
    public BaseHttpApiAsyncFunction(FlinkConfig config) {
        this.apiConfig = config.httpApi();
    }
    
    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        
        this.httpClient = new OkHttpClient.Builder()
                .connectTimeout(apiConfig.timeoutSeconds(), TimeUnit.SECONDS)
                .readTimeout(apiConfig.timeoutSeconds(), TimeUnit.SECONDS)
                .writeTimeout(apiConfig.timeoutSeconds(), TimeUnit.SECONDS)
                .connectionPool(new ConnectionPool(apiConfig.parallelism() * 2, 5, TimeUnit.MINUTES))
                .retryOnConnectionFailure(false) // we handle retries manually
                .build();
        
        // Prepare basic auth header
        String encodedCredentials = makeBasicHeader(apiConfig.authUsername(), apiConfig.authPassword());
        this.basicAuthHeader = "Basic " + encodedCredentials;

        log.info("BaseHttpApiAsyncFunction initialized with URL: {}, timeout: {}s, retries: {}",
                 apiConfig.url(), apiConfig.timeoutSeconds(), apiConfig.maxRetries());
    }

    private static String makeBasicHeader(String username, String pw) {
        String credentials = username + ":" + pw;
        String encodedCredentials = Base64.getEncoder().encodeToString(
            credentials.getBytes(StandardCharsets.UTF_8)
        );
        return encodedCredentials;
    }

    @Override
    public void close() throws Exception {
        if (httpClient != null) {
            httpClient.dispatcher().executorService().shutdown();
            httpClient.connectionPool().evictAll();
        }
        super.close();
    }
    
    @Override
    public void asyncInvoke(ManufacturingData input, ResultFuture<T> resultFuture) {
        makeHttpRequestWithRetry(input, resultFuture, 0);
    }
    
    protected void makeHttpRequestWithRetry(ManufacturingData input, ResultFuture<T> resultFuture, int attemptNumber) {
        try {
            // Convert input to request body - implemented by subclasses
            RequestBody body = createRequestBody(input);
            
            // Build HTTP request
            Request request = new Request.Builder()
                    .url(apiConfig.url())
                    .post(body)
                    .addHeader(HttpHeaders.CONTENT_TYPE, getContentType())
                    .addHeader(HttpHeaders.AUTHORIZATION, basicAuthHeader)
                    .build();
            
            log.debug("Making HTTP request attempt {} for record: processOrderId={}", 
                      attemptNumber + 1, input.getProcessOrderId());
            
            // Execute async HTTP request
            httpClient.newCall(request).enqueue(new Callback() {
                @Override
                public void onFailure(Call call, IOException e) {
                    handleRequestFailure(input, resultFuture, attemptNumber, e);
                }
                
                @Override
                public void onResponse(Call call, Response response) throws IOException {
                    handleResponse(input, resultFuture, attemptNumber, response);
                }
            });
            
        } catch (Exception e) {
            handleRequestFailure(input, resultFuture, attemptNumber, e);
        }
    }
    
    protected void handleResponse(ManufacturingData input, ResultFuture<T> resultFuture, 
                                 int attemptNumber, Response response) {
        try (ResponseBody responseBody = response.body()) {
            if (response.isSuccessful()) {
                // Success - parse response using subclass implementation
                String responseBodyString = responseBody.string();
                T result = parseSuccessResponse(input, responseBodyString);
                
                log.debug("HTTP request successful for processOrderId={}", input.getProcessOrderId());
                resultFuture.complete(Collections.singletonList(result));
                
            } else {
                String errorMessage = String.format("HTTP error %d: %s",
                        response.code(), response.message());
                handleRequestFailure(input, resultFuture, attemptNumber, new RuntimeException(errorMessage));
            }
            
        } catch (Exception e) {
            handleRequestFailure(input, resultFuture, attemptNumber, e);
        } finally {
            response.close();
        }
    }
    
    protected void handleRequestFailure(ManufacturingData input, ResultFuture<T> resultFuture, 
                                      int attemptNumber, Throwable throwable) {
        
        log.warn("HTTP request attempt {} failed for processOrderId={}: {}", 
                 attemptNumber + 1, input.getProcessOrderId(), throwable.getMessage());
        
        if (attemptNumber < apiConfig.maxRetries()) {
            // Retry with exponential backoff
            int delayMs = (int) Math.pow(2, attemptNumber) * 1000; // start with 1s and double

            log.debug("Retrying HTTP request for processOrderId={} in {}ms", 
                     input.getProcessOrderId(), delayMs);
            
            CompletableFuture.delayedExecutor(delayMs, TimeUnit.MILLISECONDS)
                    .execute(() -> makeHttpRequestWithRetry(input, resultFuture, attemptNumber + 1));
        } else {
            // All retries exhausted - return failure result
            log.error("All retry attempts exhausted for processOrderId={}, final error: {}", 
                     input.getProcessOrderId(), throwable.getMessage());
            
            String errorMessage = String.format("HTTP request failed after %d attempts: %s", 
                    attemptNumber + 1, throwable.getMessage());
            
            T result = createErrorResult(input, errorMessage);
            resultFuture.complete(Collections.singletonList(result));
        }
    }
    
    @Override
    public void timeout(ManufacturingData input, ResultFuture<T> resultFuture) {
        log.error("Async function timeout for processOrderId={}", input.getProcessOrderId());
        
        String errorMessage = "Async function timeout after " + apiConfig.timeoutSeconds() + " seconds";
        T result = createErrorResult(input, errorMessage);
        resultFuture.complete(Collections.singletonList(result));
    }
    
    // Abstract methods to be implemented by subclasses
    
    /**
     * Create the HTTP request body from the input data.
     * JSON implementation will serialize to JSON, Protobuf will serialize to binary.
     */
    protected abstract RequestBody createRequestBody(ManufacturingData input) throws Exception;
    
    /**
     * Get the Content-Type header value for the request.
     * JSON: "application/json", Protobuf: "application/x-protobuf"
     */
    protected abstract String getContentType();
    
    /**
     * Parse a successful HTTP response body into the result type.
     */
    protected abstract T parseSuccessResponse(ManufacturingData input, String responseBody) throws Exception;
    
    /**
     * Create an error result when the HTTP request fails or times out.
     */
    protected abstract T createErrorResult(ManufacturingData input, String errorMessage);
}