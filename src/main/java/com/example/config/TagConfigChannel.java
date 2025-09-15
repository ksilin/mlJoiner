package com.example.config;

import java.util.List;

/**
 * Configuration channel for controlling which historian tags should be collected and aggregated.
 * 
 * This interface provides tag selection control for the historian aggregation process.
 * Currently empty as requested - will be populated with actual config logic later.
 */
public interface TagConfigChannel {
    
    /**
     * Get list of tags that should be collected for a specific machine.
     * PLACEHOLDER - returns empty list for now.
     */
    default List<String> getTagsForMachine(String machineId) {
        return List.of(); // Empty for now as requested
    }
    
    /**
     * Check if a specific tag should be included in aggregation.
     * PLACEHOLDER - returns true for all tags for now.
     */
    default boolean shouldIncludeTag(String tagName) {
        return true; // Include all tags for now as requested
    }
}