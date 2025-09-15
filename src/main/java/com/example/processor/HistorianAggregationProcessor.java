package com.example.processor;

import com.example.avro.AggregatedHistorianData;
import com.example.avro.HistorianData;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

/**
 * Aggregates historian data by DateTime (strictly equal timestamps).
 * 
 * Groups historian records by timestamp and triggers aggregation 
 * when a new timestamp is encountered (MINIMAL approach).
 * 
 * Key: DateTime string
 * Input: HistorianData
 * Output: AggregatedHistorianData
 */
@Slf4j
public class HistorianAggregationProcessor extends KeyedProcessFunction<String, HistorianData, AggregatedHistorianData> {

    // State to store tag values for current timestamp
    private MapState<String, Double> currentTimestampTags;
    
    // State to track the current timestamp being processed
    private org.apache.flink.api.common.state.ValueState<String> currentTimestamp;
    
    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        
        MapStateDescriptor<String, Double> tagStateDescriptor = new MapStateDescriptor<>(
            "current-timestamp-tags",
            String.class,
            Double.class
        );
        currentTimestampTags = getRuntimeContext().getMapState(tagStateDescriptor);
        
        org.apache.flink.api.common.state.ValueStateDescriptor<String> timestampStateDescriptor = 
            new org.apache.flink.api.common.state.ValueStateDescriptor<>("current-timestamp", String.class);
        currentTimestamp = getRuntimeContext().getState(timestampStateDescriptor);
        
        log.info("HistorianAggregationProcessor initialized for DateTime-based grouping");
    }

    @Override
    public void processElement(HistorianData historianData,
                             KeyedProcessFunction<String, HistorianData, AggregatedHistorianData>.Context ctx,
                             Collector<AggregatedHistorianData> out) throws Exception {
        
        String incomingTimestamp = historianData.getDateTime().toString();
        String currentTs = currentTimestamp.value();
        
        // If this is a new timestamp and we have accumulated data, emit aggregation
        if (currentTs != null && !currentTs.equals(incomingTimestamp)) {
            emitAggregation(currentTs, out);
            // Clear state for new timestamp group
            currentTimestampTags.clear();
        }
        
        // Update current timestamp
        currentTimestamp.update(incomingTimestamp);
        
        // Add current record to aggregation
        currentTimestampTags.put(historianData.getTagName(), historianData.getValue());
        
        // Set a timer to flush the current group if no more records come
        // Use timestamp + 1ms to ensure it fires after this timestamp
        long timerTime = historianData.getDateTime().toEpochMilli() + 1;
        ctx.timerService().registerProcessingTimeTimer(timerTime);
        
        log.debug("Added tag {} with value {} for timestamp {}", 
                 historianData.getTagName(), historianData.getValue(), incomingTimestamp);
    }
    
    @Override
    public void onTimer(long timestamp, 
                       KeyedProcessFunction<String, HistorianData, AggregatedHistorianData>.OnTimerContext ctx,
                       Collector<AggregatedHistorianData> out) throws Exception {
        
        // Emit any remaining aggregation when timer fires
        String currentTs = currentTimestamp.value();
        if (currentTs != null) {
            emitAggregation(currentTs, out);
            currentTimestampTags.clear();
            currentTimestamp.clear();
        }
    }

    /**
     * Emit aggregated data for the completed timestamp group
     */
    private void emitAggregation(String timestamp, Collector<AggregatedHistorianData> out) throws Exception {
        Map<String, Double> tagValues = new HashMap<>();
        
        // Collect all tag values for this timestamp
        for (Map.Entry<String, Double> entry : currentTimestampTags.entries()) {
            tagValues.put(entry.getKey(), entry.getValue());
        }
        
        if (!tagValues.isEmpty()) {
            AggregatedHistorianData aggregated = new AggregatedHistorianData(
                Instant.parse(timestamp),
                tagValues,
                tagValues.size()
            );
            
            log.info("Emitting aggregation for timestamp {} with {} tags", timestamp, tagValues.size());
            out.collect(aggregated);
        }
    }
}