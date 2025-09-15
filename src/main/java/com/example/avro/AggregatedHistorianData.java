package com.example.avro;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;
import java.util.Map;

/**
 * Represents aggregated historian data grouped by DateTime.
 * 
 * Contains all tag values that share the same timestamp,
 * ready for further transformation processing.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class AggregatedHistorianData {
    
    /**
     * The timestamp that all records were aggregated by
     */
    private Instant dateTime;
    
    /**
     * Map of tag name to value for all tags with this timestamp
     */
    private Map<String, Double> tagValues;
    
    /**
     * Number of records that were aggregated
     */
    private int recordCount;
    
    /**
     * Extract machine ID from batch number tags.
     * Assumes machine ID is the leading part before '_' of tags ending with 'BatchNumber'
     */
    public String extractMachineId() {
        return tagValues.keySet().stream()
            .filter(tagName -> tagName.contains("BatchNumber"))
            .map(this::getMachineIdFromTag)
            .findFirst()
            .orElse("UNKNOWN");
    }
    
    /**
     * Extract batch number from batch number tags.
     * Returns the value of the tag ending with 'BatchNumber'
     */
    public Integer extractBatchNumber() {
        return tagValues.entrySet().stream()
            .filter(entry -> entry.getKey().contains("BatchNumber"))
            .map(entry -> entry.getValue().intValue())
            .findFirst()
            .orElse(0);
    }
    
    /**
     * Get machine ID from tag name (e.g., "ROA02_Inv_PHB.BatchNumber" -> "ROA02")
     */
    private String getMachineIdFromTag(String tagName) {
        // Look for common pattern like MACHINE_NAME_Inv_PHB.BatchNumber
        if (tagName.contains("_Inv_PHB.BatchNumber")) {
            return tagName.substring(0, tagName.indexOf("_Inv_PHB.BatchNumber"));
        }
        // Fallback to original logic for other patterns
        if (tagName.contains("_")) {
            return tagName.substring(0, tagName.indexOf("_"));
        }
        if (tagName.contains(".")) {
            return tagName.substring(0, tagName.indexOf("."));
        }
        return tagName;
    }
}