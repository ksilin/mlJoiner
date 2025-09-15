package com.example.data;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;

/**
 * DTO representing DMO (Data Management Operations) production data.
 * Based on CSV schema: datetime,po,batchnumber,po_batch,material,humidity,ctn,PlantId
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class DmoData {
    
    @JsonProperty("datetime")
    @JsonFormat(shape = JsonFormat.Shape.STRING, pattern = "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'", timezone = "UTC")
    private Instant datetime;
    
    @JsonProperty("po")
    private String processOrder;
    
    @JsonProperty("batchnumber")
    private Integer batchNumber;
    
    @JsonProperty("po_batch")
    private String processOrderBatch;
    
    @JsonProperty("material")
    private String materialId;
    
    @JsonProperty("humidity")
    private Double humidity;
    
    @JsonProperty("ctn")
    private Double ctn; // Content or concentration value
    
    @JsonProperty("PlantId")
    private String plantId;
    
    /**
     * Generate compound key for joining with manufacturing data
     */
    public String getJoinKey() {
        return processOrder + "-" + batchNumber;
    }
    
    /**
     * Check if this DMO data is for a specific process order
     */
    public boolean isForProcessOrder(String targetProcessOrder) {
        return processOrder != null && processOrder.equals(targetProcessOrder);
    }
    
    /**
     * Check if humidity is within acceptable range (example business logic)
     */
    public boolean isHumidityAcceptable() {
        return humidity != null && humidity >= 2.0 && humidity <= 3.5;
    }
}