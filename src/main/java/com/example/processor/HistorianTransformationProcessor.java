package com.example.processor;

import com.example.avro.AggregatedHistorianData;
import com.example.avro.HistorianTransformations;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.time.Instant;
import java.util.ArrayList;
import java.util.DoubleSummaryStatistics;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Calculates MIN/MAX/AVG transformations on aggregated historian data.
 * 
 * Groups aggregated data by machine ID + batch number and calculates
 * statistical transformations across all tag values.
 * 
 * Key: machineId-batchNumber  
 * Input: AggregatedHistorianData
 * Output: HistorianTransformations
 */
@Slf4j
public class HistorianTransformationProcessor extends KeyedProcessFunction<String, AggregatedHistorianData, HistorianTransformations> {

    // State to store aggregated data for current machine+batch group
    private ListState<AggregatedHistorianData> aggregatedDataState;
    
    // State to track processing metadata
    private ValueState<Boolean> hasEmittedTransformation;
    
    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        
        ListStateDescriptor<AggregatedHistorianData> dataStateDescriptor = new ListStateDescriptor<>(
            "aggregated-data-state",
            TypeInformation.of(AggregatedHistorianData.class)
        );
        aggregatedDataState = getRuntimeContext().getListState(dataStateDescriptor);
        
        ValueStateDescriptor<Boolean> emittedStateDescriptor = new ValueStateDescriptor<>(
            "has-emitted", Boolean.class
        );
        hasEmittedTransformation = getRuntimeContext().getState(emittedStateDescriptor);
        
        log.info("HistorianTransformationProcessor initialized for MIN/MAX/AVG calculations");
    }

    @Override
    public void processElement(AggregatedHistorianData aggregatedData,
                             KeyedProcessFunction<String, AggregatedHistorianData, HistorianTransformations>.Context ctx,
                             Collector<HistorianTransformations> out) throws Exception {
        
        String machineId = aggregatedData.extractMachineId();
        Integer batchNumber = aggregatedData.extractBatchNumber();
        
        log.debug("Processing aggregated data for machine {} batch {}", machineId, batchNumber);
        
        // Store the aggregated data
        aggregatedDataState.add(aggregatedData);
        
        // Set a timer to emit final transformation after accumulating all data
        // Use event time + 1ms to ensure it fires after processing
        long timerTime = aggregatedData.getDateTime().toEpochMilli() + 1;
        ctx.timerService().registerProcessingTimeTimer(timerTime);
        
        log.debug("Registered timer for machine {} batch {} at {}", 
                 machineId, batchNumber, timerTime);
    }
    
    @Override
    public void onTimer(long timestamp, 
                       KeyedProcessFunction<String, AggregatedHistorianData, HistorianTransformations>.OnTimerContext ctx,
                       Collector<HistorianTransformations> out) throws Exception {
        
        // Only emit if we haven't emitted yet
        Boolean hasEmitted = hasEmittedTransformation.value();
        if (hasEmitted == null || !hasEmitted) {
            // Get the first aggregated data to extract machineId and batchNumber
            List<AggregatedHistorianData> dataList = new ArrayList<>();
            aggregatedDataState.get().forEach(dataList::add);
            
            if (!dataList.isEmpty()) {
                AggregatedHistorianData firstData = dataList.get(0);
                String machineId = firstData.extractMachineId();
                Integer batchNumber = firstData.extractBatchNumber();
                
                log.debug("Timer triggered - emitting final transformation for machine {} batch {}", 
                         machineId, batchNumber);
                
                emitTransformation(machineId, batchNumber, out);
                hasEmittedTransformation.update(true);
            }
        }
    }
    
    /**
     * Calculate and emit separate MIN/MAX/AVG transformations for EACH tag type.
     * This provides meaningful statistics per sensor type (temperature, pressure, flow, etc.)
     */
    private void emitTransformation(String machineId, Integer batchNumber, 
                                   Collector<HistorianTransformations> out) throws Exception {
        
        Instant minTimestamp = null;
        Instant maxTimestamp = null;
        
        // Collect all values grouped by tag type
        Map<String, List<Double>> valuesByTagType = new HashMap<>();
        
        for (AggregatedHistorianData data : aggregatedDataState.get()) {
            for (Map.Entry<String, Double> entry : data.getTagValues().entrySet()) {
                String tagName = entry.getKey();
                
                // Skip BatchNumber tags from statistical calculations
                if (!tagName.contains("BatchNumber")) {
                    // Extract tag type (e.g., "temperature", "pressure", "flow")
                    String tagType = extractTagType(tagName);
                    
                    valuesByTagType.computeIfAbsent(tagType, k -> new ArrayList<>()).add(entry.getValue());
                }
            }
            
            // Track time range
            if (minTimestamp == null || data.getDateTime().isBefore(minTimestamp)) {
                minTimestamp = data.getDateTime();
            }
            if (maxTimestamp == null || data.getDateTime().isAfter(maxTimestamp)) {
                maxTimestamp = data.getDateTime();
            }
        }
        
        // Emit separate HistorianTransformations record for each tag type
        if (!valuesByTagType.isEmpty()) {
            for (Map.Entry<String, List<Double>> tagEntry : valuesByTagType.entrySet()) {
                String tagType = tagEntry.getKey();
                List<Double> values = tagEntry.getValue();
                
                // Calculate statistics for this tag type
                DoubleSummaryStatistics stats = values.stream().mapToDouble(Double::doubleValue).summaryStatistics();
                
                HistorianTransformations transformations = new HistorianTransformations(
                    machineId + "-" + tagType, // Include tag type in machine ID for uniqueness
                    batchNumber,
                    minTimestamp != null ? minTimestamp : Instant.now(),
                    maxTimestamp != null ? maxTimestamp : Instant.now(),
                    stats.getMin(),
                    stats.getMax(),
                    stats.getAverage(),
                    (int) stats.getCount()
                );
                
                log.info("Emitting {} transformations for machine {} batch {}: MIN={}, MAX={}, AVG={} (count={})", 
                        tagType, machineId, batchNumber, stats.getMin(), stats.getMax(), stats.getAverage(), stats.getCount());
                
                out.collect(transformations);
            }
        } else {
            // Handle empty case - emit with default values for unknown tag type
            HistorianTransformations transformations = new HistorianTransformations(
                machineId,
                batchNumber,
                minTimestamp != null ? minTimestamp : Instant.now(),
                maxTimestamp != null ? maxTimestamp : Instant.now(),
                0.0, // min
                0.0, // max  
                0.0, // avg
                0 // record count
            );
            
            log.info("Emitting empty transformations for machine {} batch {} (no tag data found)", 
                    machineId, batchNumber);
            
            out.collect(transformations);
        }
    }
    
    /**
     * Extract tag type from tag name for grouping statistics.
     * Examples: "ROA02_Inv_PHB.Temperature" -> "Temperature"
     *           "LINE03_Flow_Sensor" -> "Flow"
     */
    private String extractTagType(String tagName) {
        // Look for common patterns
        String lowerTagName = tagName.toLowerCase();
        
        if (lowerTagName.contains("temperature") || lowerTagName.contains("temp")) {
            return "Temperature";
        } else if (lowerTagName.contains("pressure")) {
            return "Pressure";
        } else if (lowerTagName.contains("flow")) {
            return "Flow";
        } else if (lowerTagName.contains("humidity")) {
            return "Humidity";
        } else if (lowerTagName.contains("level")) {
            return "Level";
        } else {
            // For unknown patterns, use the tag name as-is (or last part after delimiter)
            if (tagName.contains(".")) {
                return tagName.substring(tagName.lastIndexOf(".") + 1);
            } else if (tagName.contains("_")) {
                return tagName.substring(tagName.lastIndexOf("_") + 1);
            } else {
                return tagName;
            }
        }
    }
}