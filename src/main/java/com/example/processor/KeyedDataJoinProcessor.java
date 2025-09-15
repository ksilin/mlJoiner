package com.example.processor;

import com.example.avro.DmoData;
import com.example.avro.HistorianData;
import com.example.avro.ManufacturingData;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.co.CoProcessFunction;
import org.apache.flink.util.Collector;

import java.time.Instant;

/**
 * join Manufacturing Data with Historian and DMO data
 * 
 * - All streams are keyed by the same key (processOrderId)
 * - Manufacturing data drives the pipeline
 */
@Slf4j
public class KeyedDataJoinProcessor extends CoProcessFunction<ManufacturingData, Object, ManufacturingData> {

    // Keyed state for storing historian data per key
    private ListState<HistorianData> historianState;
    
    // Keyed state for storing DMO data per key  
    private ListState<DmoData> dmoState;
    
    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        
        ListStateDescriptor<HistorianData> historianDescriptor = new ListStateDescriptor<>(
            "historian-keyed-state", 
            TypeInformation.of(HistorianData.class)
        );
        historianState = getRuntimeContext().getListState(historianDescriptor);
        
        ListStateDescriptor<DmoData> dmoDescriptor = new ListStateDescriptor<>(
            "dmo-keyed-state",
            TypeInformation.of(DmoData.class)
        );
        dmoState = getRuntimeContext().getListState(dmoDescriptor);
        
        log.info("KeyedDataJoinProcessor initialized with keyed state stores");
    }

    @Override
    public void processElement1(ManufacturingData manufacturingData, 
                               CoProcessFunction<ManufacturingData, Object, ManufacturingData>.Context ctx, 
                               Collector<ManufacturingData> out) throws Exception {
        
        String processOrderId = manufacturingData.getProcessOrderId().toString();
        Integer batchNumber = manufacturingData.getBatchNumber();
        
        log.debug("Processing manufacturing data for key: {}, batch: {}", processOrderId, batchNumber);
        
        // Get all historian data for this key
        int historianCount = 0;
        for (HistorianData historianData : historianState.get()) {
            if (isRelevantHistorianData(historianData, batchNumber)) {
                historianCount++;
            }
        }
        
        // Get all DMO data for this key
        int dmoCount = 0;
        for (DmoData dmoData : dmoState.get()) {
            if (isRelevantDmoData(dmoData, processOrderId, batchNumber)) {
                dmoCount++;
            }
        }
        
        log.info("Join context for manufacturing data {}-{}: {} relevant historian records, {} relevant DMO records", 
                processOrderId, batchNumber, historianCount, dmoCount);
        
        // Always emit the manufacturing data (it drives the pipeline)
        // The joined data context is logged for debugging/monitoring
        out.collect(manufacturingData);
    }

    @Override
    public void processElement2(Object sideData, 
                               CoProcessFunction<ManufacturingData, Object, ManufacturingData>.Context ctx, 
                               Collector<ManufacturingData> out) throws Exception {
        
        if (sideData instanceof HistorianData) {
            HistorianData historianData = (HistorianData) sideData;
            historianState.add(historianData);
            log.debug("Stored historian data -> {}", historianData.getValue());
            
        } else if (sideData instanceof DmoData) {
            DmoData dmoData = (DmoData) sideData;
            dmoState.add(dmoData);
            log.debug("Stored DMO data -> humidity={}, ctn={}", dmoData.getHumidity(), dmoData.getCtn());
            
        } else {
            log.warn("Unknown side data type: {}", sideData.getClass().getSimpleName());
        }
    }
    
    /**
     * Check if historian data is relevant for the current manufacturing batch
     */
    private boolean isRelevantHistorianData(HistorianData historianData, Integer targetBatchNumber) {
        // Check if it's a batch-number related tag
        if (historianData.getTagName().contains("BatchNumber")) {
            Integer histBatchNumber = Double.valueOf(historianData.getValue()).intValue();
            return histBatchNumber.equals(targetBatchNumber);
        }
        
        // Include all other sensor data as potentially relevant
        return true;
    }
    
    /**
     * Check if DMO data matches the manufacturing data criteria
     */
    private boolean isRelevantDmoData(DmoData dmoData, String targetProcessOrder, Integer targetBatchNumber) {
        return targetProcessOrder.equals(dmoData.getProcessOrder().toString()) && 
               targetBatchNumber.equals(dmoData.getBatchNumber());
    }
}