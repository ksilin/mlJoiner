package com.example.processor;

import com.example.avro.ManufacturingData;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.common.functions.MapFunction;

import jakarta.enterprise.context.ApplicationScoped;
import java.io.Serializable;

/**
 * Business logic processor for manufacturing data.*
 */
@Slf4j
@ApplicationScoped
public class ManufacturingDataProcessor implements Serializable {
    
    /**
     * Processes a single manufacturing data record.
     * 
     * Currently performs validation and enrichment logging.
     * In a real ML joiner application, this would:
     * - Join with ML model predictions
     * - Enrich with additional data sources  
     * - Apply business rules and transformations
     * 
     * @param data the manufacturing data to process
     * @return the processed manufacturing data
     * @throws ProcessingException if processing fails
     */
    public ManufacturingData process(ManufacturingData data) throws ProcessingException {
        if (data == null) {
            throw new ProcessingException("Manufacturing data cannot be null");
        }
        
        validateManufacturingData(data);
        logProcessingInfo(data);
        
        // TODO - real implementation
        // 1. Join with ML model outputs
        // 2. Apply business logic transformations
        // 3. Enrich with additional context
        
        return data;
    }
    
    /**
     * Validates that the manufacturing data contains required fields.
     * 
     * @param data the data to validate
     * @throws ProcessingException if validation fails
     */
    public void validateManufacturingData(ManufacturingData data) throws ProcessingException {
        if (data.getProcessOrderId() == null || data.getProcessOrderId().trim().isEmpty()) {
            throw new ProcessingException("Process Order ID is required");
        }
        
        if (data.getLineName() == null || data.getLineName().trim().isEmpty()) {
            throw new ProcessingException("Line Name is required");
        }
        
        if (data.getMaterialId() == null || data.getMaterialId().trim().isEmpty()) {
            throw new ProcessingException("Material ID is required");
        }
        
        if (data.getTriggerTimeUtc() == null) {
            throw new ProcessingException("Trigger Time UTC cannot be null");
        }
        
        if (data.getLogsheetValues() == null) {
            throw new ProcessingException("Logsheet values cannot be null");
        }
    }
    
    /**
     * Logs processing information for monitoring and debugging.
     * 
     * @param data the data being processed
     */
    public void logProcessingInfo(ManufacturingData data) {
        log.info("Processing manufacturing data: processOrderId={}, lineName={}, materialId={}, logsheetValues={}", 
            data.getProcessOrderId(), 
            data.getLineName(), 
            data.getMaterialId(),
            data.getLogsheetValues().size());
    }
    
    /**
     * Creates a Flink MapFunction that applies this processor's business logic.
     * 
     * @return a MapFunction suitable for use in Flink DataStream transformations
     */
    public MapFunction<ManufacturingData, ManufacturingData> asMapFunction() {
        return new ProcessingMapFunction(this);
    }
    
    /**
     * Flink MapFunction wrapper that applies the business logic processor.
     */
    public static class ProcessingMapFunction implements MapFunction<ManufacturingData, ManufacturingData> {
        private final ManufacturingDataProcessor processor;
        
        public ProcessingMapFunction(ManufacturingDataProcessor processor) {
            this.processor = processor;
        }
        
        @Override
        public ManufacturingData map(ManufacturingData data) throws Exception {
            return processor.process(data);
        }
    }
    
    /**
     * Exception thrown when manufacturing data processing fails.
     */
    public static class ProcessingException extends Exception {
        public ProcessingException(String message) {
            super(message);
        }
        
        public ProcessingException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}