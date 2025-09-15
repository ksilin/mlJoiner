package com.example.data;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;

/**
 * DTO representing historian time-series sensor data.
 * Based on CSV schema: TagName,DateTime,Value
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class HistorianData {
    
    @JsonProperty("tagName")
    private String tagName;
    
    @JsonProperty("dateTime")
    @JsonFormat(shape = JsonFormat.Shape.STRING, pattern = "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'", timezone = "UTC")
    private Instant dateTime;
    
    @JsonProperty("value")
    private Double value;
    
    /**
     * Extract batch number from specific historian tags
     * @return batch number if this is a batch-related tag, null otherwise
     */
    public Integer extractBatchNumber() {
        if (tagName != null && tagName.contains("BatchNumber")) {
            return value != null ? value.intValue() : null;
        }
        return null;
    }
    
    /**
     * Check if this is a temperature-related tag
     */
    public boolean isTemperatureTag() {
        return tagName != null && (tagName.startsWith("ROA02.T") || tagName.contains("Temp"));
    }
    
    /**
     * Check if this is a flow-related tag
     */
    public boolean isFlowTag() {
        return tagName != null && tagName.contains(".F");
    }
}