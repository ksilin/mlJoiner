package com.example.avro;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;

/**
 * Represents MIN/MAX/AVG transformations calculated from aggregated historian data.
 * 
 * Contains statistical calculations for a specific machine and batch number.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class HistorianTransformations {
    
    /**
     * Machine identifier (extracted from tag names)
     */
    private String machineId;
    
    /**
     * Batch number for this transformation
     */
    private Integer batchNumber;
    
    /**
     * Timestamp range start for the transformations
     */
    private Instant startDateTime;
    
    /**
     * Timestamp range end for the transformations  
     */
    private Instant endDateTime;
    
    /**
     * Minimum value across all aggregated records
     */
    private Double minValue;
    
    /**
     * Maximum value across all aggregated records
     */
    private Double maxValue;
    
    /**
     * Average value across all aggregated records
     */
    private Double avgValue;
    
    /**
     * Number of aggregated records used for calculations
     */
    private Integer recordCount;
    
    /**
     * Generate unique key for grouping transformations
     */
    public String getTransformationKey() {
        return machineId + "-" + batchNumber;
    }
}