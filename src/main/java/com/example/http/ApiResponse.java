package com.example.http;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Response model for HTTP API calls.
 * 
 * This represents the JSON response from the external API.
 * Example response: {"success": true, "processedValue": 42}
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public class ApiResponse {
    
    @JsonProperty("success")
    private boolean success;
    
    @JsonProperty("processedValue")
    private Integer processedValue;
    
    // Default constructor for Jackson
    public ApiResponse() {}
    
    public ApiResponse(boolean success, Integer processedValue) {
        this.success = success;
        this.processedValue = processedValue;
    }
    
    public boolean isSuccess() {
        return success;
    }
    
    public void setSuccess(boolean success) {
        this.success = success;
    }
    
    public Integer getProcessedValue() {
        return processedValue;
    }
    
    public void setProcessedValue(Integer processedValue) {
        this.processedValue = processedValue;
    }
    
    @Override
    public String toString() {
        return "ApiResponse{" +
                "success=" + success +
                ", processedValue=" + processedValue +
                '}';
    }
}