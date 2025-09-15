package com.example.config;

import java.util.List;

/**
 * Configuration channel for controlling historian aggregation calculations.
 * 
 * This interface provides aggregation control for MIN/MAX/AVG calculations.
 * Currently empty as requested - will be populated with actual config logic later.
 */
public interface AggregationConfigChannel {
    
    /**
     * Get list of aggregation types that should be calculated.
     * PLACEHOLDER - returns MIN/MAX/AVG for now.
     */
    default List<String> getAggregationTypes() {
        return List.of("MIN", "MAX", "AVG"); // Default aggregations for now as requested
    }
    
    /**
     * Check if a specific aggregation should be calculated for a machine+batch.
     * PLACEHOLDER - returns true for all aggregations for now.
     */
    default boolean shouldCalculateAggregation(String machineId, Integer batchNumber, String aggregationType) {
        return true; // Calculate all aggregations for now as requested
    }
}