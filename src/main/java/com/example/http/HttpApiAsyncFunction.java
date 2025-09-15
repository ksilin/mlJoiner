package com.example.http;

import com.example.avro.ManufacturingData;
import com.example.config.FlinkConfig;
import com.example.http.dto.ManufacturingDataDTO;
import com.example.http.dto.ManufacturingDataMapper;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.enterprise.context.ApplicationScoped;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.configuration.Configuration;
import okhttp3.*;

/**
 * JSON-based HTTP API async function for enriching manufacturing data.
 * Uses Jackson for JSON serialization/deserialization.
 */
@Slf4j
@ApplicationScoped
public class HttpApiAsyncFunction extends BaseHttpApiAsyncFunction<EnrichedManufacturingData> {
    
    private transient ObjectMapper objectMapper;
    private transient ManufacturingDataMapper dtoMapper;
    
    public HttpApiAsyncFunction(FlinkConfig config) {
        super(config);
    }
    
    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        
        this.objectMapper = new ObjectMapper();
        this.objectMapper.registerModule(new com.fasterxml.jackson.datatype.jsr310.JavaTimeModule());
        this.dtoMapper = ManufacturingDataMapper.INSTANCE;
        
        log.info("HttpApiAsyncFunction (JSON) initialized");
    }
    
    @Override
    protected RequestBody createRequestBody(ManufacturingData input) throws Exception {
        // Convert Avro object to DTO and serialize to JSON
        ManufacturingDataDTO dto = dtoMapper.toDto(input);
        String jsonPayload = objectMapper.writeValueAsString(dto);
        
        return RequestBody.create(jsonPayload, okhttp3.MediaType.get("application/json"));
    }
    
    @Override
    protected String getContentType() {
        return "application/json";
    }
    
    @Override
    protected EnrichedManufacturingData parseSuccessResponse(ManufacturingData input, String responseBody) throws Exception {
        ApiResponse apiResponse = objectMapper.readValue(responseBody, ApiResponse.class);
        
        log.debug("HTTP request successful for processOrderId={}, response: {}", 
                 input.getProcessOrderId(), apiResponse);
        
        return new EnrichedManufacturingData(input, apiResponse);
    }
    
    @Override
    protected EnrichedManufacturingData createErrorResult(ManufacturingData input, String errorMessage) {
        return new EnrichedManufacturingData(input, errorMessage);
    }
}