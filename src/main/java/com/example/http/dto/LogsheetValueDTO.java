package com.example.http.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * DTO for LogsheetValue used in HTTP API calls.
 * This class provides clean JSON serialization without Avro schema references.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class LogsheetValueDTO {
    
    @JsonProperty("id")
    private String id;
    
    @JsonProperty("value")
    private String value;
}