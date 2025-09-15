package com.example.http.dto;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;
import java.util.List;

/**
 * DTO for ManufacturingData used in HTTP API calls.
 * This class provides clean JSON serialization without Avro schema references.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class ManufacturingDataDTO {
    
    @JsonProperty("processOrderId")
    private String processOrderId;
    
    @JsonProperty("lineName")
    private String lineName;
    
    @JsonProperty("equipmentName")
    private String equipmentName;
    
    @JsonProperty("triggerTimeUtc")
    @JsonFormat(shape = JsonFormat.Shape.STRING, pattern = "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'", timezone = "UTC")
    private Instant triggerTimeUtc;
    
    @JsonProperty("materialId")
    private String materialId;
    
    @JsonProperty("lotCode")
    private String lotCode;
    
    @JsonProperty("batchNumber")
    private Integer batchNumber;
    
    @JsonProperty("batchWeight")
    private Double batchWeight;
    
    @JsonProperty("logsheetValues")
    private List<LogsheetValueDTO> logsheetValues;
}