package com.example.http;

import com.example.avro.ManufacturingData;

/**
 * POJO. Contains both the original record and the result of the API call.
 */
public class EnrichedManufacturingData {
    
    private final ManufacturingData originalData;
    private final ApiResponse apiResponse;
    private final boolean processingSuccess;
    private final String errorMessage;
    
    // successful processing
    public EnrichedManufacturingData(ManufacturingData originalData, ApiResponse apiResponse) {
        this.originalData = originalData;
        this.apiResponse = apiResponse;
        this.processingSuccess = true;
        this.errorMessage = null;
    }
    
    // failed processing
    public EnrichedManufacturingData(ManufacturingData originalData, String errorMessage) {
        this.originalData = originalData;
        this.apiResponse = null;
        this.processingSuccess = false;
        this.errorMessage = errorMessage;
    }
    
    public ManufacturingData getOriginalData() {
        return originalData;
    }
    
    public ApiResponse getApiResponse() {
        return apiResponse;
    }
    
    public boolean isProcessingSuccess() {
        return processingSuccess;
    }
    
    public String getErrorMessage() {
        return errorMessage;
    }
    
    @Override
    public String toString() {
        return "EnrichedManufacturingData{" +
                "originalData=" + originalData +
                ", apiResponse=" + apiResponse +
                ", processingSuccess=" + processingSuccess +
                ", errorMessage='" + errorMessage + '\'' +
                '}';
    }
}