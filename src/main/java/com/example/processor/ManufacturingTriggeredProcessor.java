package com.example.processor;

import com.example.avro.HistorianTransformations;
import com.example.avro.ManufacturingData;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.co.CoProcessFunction;
import org.apache.flink.util.Collector;

/**
 * Manufacturing data acts as trigger to retrieve historian aggregations and send to REST API.
 * 
 * Architecture:
 * - Manufacturing data (main stream) triggers the process
 * - Historian transformations (side stream) are stored in state
 * - When Manufacturing data arrives, retrieve matching historian data and prepare for REST API
 * 
 * Key: processOrderId
 * Input1: ManufacturingData (trigger)
 * Input2: HistorianTransformations (stored in state)
 * Output: ManufacturingData (with historian context for REST API)
 */
@Slf4j
public class ManufacturingTriggeredProcessor extends CoProcessFunction<ManufacturingData, HistorianTransformations, ManufacturingData> {

    // State to store historian transformations by machine+batch key
    private MapState<String, HistorianTransformations> historianTransformationsState;
    
    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        
        MapStateDescriptor<String, HistorianTransformations> transformationStateDescriptor = 
            new MapStateDescriptor<String, HistorianTransformations>(
                "historian-transformations-state",
                TypeInformation.of(String.class),
                TypeInformation.of(HistorianTransformations.class)
            );
        historianTransformationsState = getRuntimeContext().getMapState(transformationStateDescriptor);
        
        log.info("ManufacturingTriggeredProcessor initialized for Manufacturing trigger with historian retrieval");
    }

    @Override
    public void processElement1(ManufacturingData manufacturingData,
                               CoProcessFunction<ManufacturingData, HistorianTransformations, ManufacturingData>.Context ctx,
                               Collector<ManufacturingData> out) throws Exception {
        
        String processOrderId = manufacturingData.getProcessOrderId().toString();
        Integer batchNumber = manufacturingData.getBatchNumber();
        String machineId = extractMachineIdFromManufacturing(manufacturingData);
        String historianKey = machineId + "-" + batchNumber;
        
        log.info("Manufacturing trigger for processOrder {} batch {} (historian key: {})", 
                processOrderId, batchNumber, historianKey);
        
        // Retrieve matching historian transformations from state
        HistorianTransformations historianData = historianTransformationsState.get(historianKey);
        
        if (historianData != null) {
            log.info("Manufacturing data triggered with historian aggregations: MIN={}, MAX={}, AVG={}", 
                    historianData.getMinValue(), historianData.getMaxValue(), historianData.getAvgValue());
            
            // Simply pass through the manufacturing data - the HttpApiAsyncFunction will enrich it
            out.collect(manufacturingData);
            
        } else {
            log.warn("No historian data found for machine {} batch {} - sending Manufacturing data without historian context", 
                    machineId, batchNumber);
            
            // Still pass through the manufacturing data - the HttpApiAsyncFunction will handle it
            out.collect(manufacturingData);
        }
    }

    @Override
    public void processElement2(HistorianTransformations historianTransformations,
                               CoProcessFunction<ManufacturingData, HistorianTransformations, ManufacturingData>.Context ctx,
                               Collector<ManufacturingData> out) throws Exception {
        
        String key = historianTransformations.getTransformationKey(); // machineId-batchNumber
        historianTransformationsState.put(key, historianTransformations);
        
        log.debug("Stored historian transformations for key: {} (MIN={}, MAX={}, AVG={})", 
                 key, historianTransformations.getMinValue(), 
                 historianTransformations.getMaxValue(), historianTransformations.getAvgValue());
    }
    
    /**
     * Extract machine ID from Manufacturing data.
     * MINIMAL implementation - uses a placeholder logic.
     */
    private String extractMachineIdFromManufacturing(ManufacturingData manufacturingData) {
        // Extract machine ID from process order to match historian transformation key format
        String processOrder = manufacturingData.getProcessOrderId().toString();
        
        // Handle patterns like "ROA02_001" -> "ROA02", "LINE03_001" -> "LINE03", "MACHINE01_Order" -> "MACHINE01"
        if (processOrder.contains("_")) {
            String beforeUnderscore = processOrder.substring(0, processOrder.indexOf("_"));
            // For test patterns like "ROA02", "LINE03", "MACHINE01" - return as-is
            return beforeUnderscore;
        }
        
        // For patterns without underscore, take first reasonable length
        if (processOrder.length() > 5) {
            return processOrder.substring(0, 6); // "MACHINE01" style
        } else if (processOrder.length() > 3) {
            return processOrder.substring(0, processOrder.length()); // Return full short strings
        }
        return "DEFAULT_MACHINE";
    }
}