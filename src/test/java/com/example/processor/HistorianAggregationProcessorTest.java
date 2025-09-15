package com.example.processor;

import com.example.avro.AggregatedHistorianData;
import com.example.avro.HistorianData;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.ProcessFunctionTestHarnesses;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class HistorianAggregationProcessorTest {

    private KeyedOneInputStreamOperatorTestHarness<String, HistorianData, AggregatedHistorianData> testHarness;
    private HistorianAggregationProcessor processor;

    @BeforeEach
    void setUp() throws Exception {
        processor = new HistorianAggregationProcessor();
        testHarness = ProcessFunctionTestHarnesses.forKeyedProcessFunction(
            processor,
            (HistorianData data) -> data.getDateTime().toString(),
            TypeInformation.of(String.class)
        );
        testHarness.open();
    }

    @Test
    @DisplayName("Should aggregate historian data by DateTime and emit on timestamp change")
    void shouldAggregateDataByDateTime() throws Exception {
        // Given - First batch with same timestamp
        Instant timestamp1 = Instant.parse("2024-01-01T10:00:00Z");
        HistorianData data1 = createHistorianData(timestamp1, "ROA02_Inv_PHB.BatchNumber", 42.0);
        HistorianData data2 = createHistorianData(timestamp1, "ROA02_Inv_PHB.Temperature", 85.5);
        HistorianData data3 = createHistorianData(timestamp1, "ROA02_Inv_PHB.Pressure", 2.1);

        // When - Process first batch
        testHarness.processElement(data1, timestamp1.toEpochMilli());
        testHarness.processElement(data2, timestamp1.toEpochMilli());
        testHarness.processElement(data3, timestamp1.toEpochMilli());

        // No output yet - waiting for timestamp change
        // TODO - this might change if an additional trigger is used, e.g. we have received all relevant tags
        assertThat(testHarness.extractOutputValues()).isEmpty();

        // Given - Second batch with different timestamp (triggers aggregation of first batch)
        Instant timestamp2 = Instant.parse("2024-01-01T10:01:00Z");
        HistorianData data4 = createHistorianData(timestamp2, "ROA02_Inv_PHB.BatchNumber", 43.0);

        // When - Process second batch (triggers first batch aggregation)
        testHarness.processElement(data4, timestamp2.toEpochMilli());
        
        // Advance processing time to trigger timer for final aggregation
        testHarness.setProcessingTime(timestamp2.toEpochMilli() + 10);

        // Then - Should have aggregated both timestamps
        var outputs = testHarness.extractOutputValues();
        assertThat(outputs).hasSize(2);

        // First aggregation (timestamp1)
        AggregatedHistorianData aggregated1 = outputs.get(0);
        assertThat(aggregated1.getDateTime()).isEqualTo(timestamp1);
        assertThat(aggregated1.getRecordCount()).isEqualTo(3);

        Map<String, Double> tagValues1 = aggregated1.getTagValues();
        assertThat(tagValues1).hasSize(3);
        assertThat(tagValues1.get("ROA02_Inv_PHB.BatchNumber")).isEqualTo(42.0);
        assertThat(tagValues1.get("ROA02_Inv_PHB.Temperature")).isEqualTo(85.5);
        assertThat(tagValues1.get("ROA02_Inv_PHB.Pressure")).isEqualTo(2.1);
        
        // Second aggregation (timestamp2)
        AggregatedHistorianData aggregated2 = outputs.get(1);
        assertThat(aggregated2.getDateTime()).isEqualTo(timestamp2);
        assertThat(aggregated2.getRecordCount()).isEqualTo(1);
        assertThat(aggregated2.getTagValues().get("ROA02_Inv_PHB.BatchNumber")).isEqualTo(43.0);
    }

    @Test
    @DisplayName("Should extract machine ID correctly from BatchNumber tags")
    void shouldExtractMachineIdFromBatchNumberTag() throws Exception {
        // Given
        Instant timestamp1 = Instant.parse("2024-01-01T10:00:00Z");
        HistorianData data1 = createHistorianData(timestamp1, "ROA02_Inv_PHB.BatchNumber", 100.0);
        HistorianData data2 = createHistorianData(timestamp1, "LINE03_Mixer.BatchNumber", 200.0);

        // When
        testHarness.processElement(data1, timestamp1.toEpochMilli());
        testHarness.processElement(data2, timestamp1.toEpochMilli());

        // Trigger aggregation
        Instant timestamp2 = Instant.parse("2024-01-01T10:01:00Z");
        HistorianData trigger = createHistorianData(timestamp2, "trigger", 1.0);
        testHarness.processElement(trigger, timestamp2.toEpochMilli());
        
        // Advance processing time to trigger timer for final aggregation
        testHarness.setProcessingTime(timestamp2.toEpochMilli() + 10);

        // Then
        var outputs = testHarness.extractOutputValues();
        assertThat(outputs).hasSize(2);

        AggregatedHistorianData aggregated = outputs.get(0);
        String machineId = aggregated.extractMachineId();
        // Should find the first BatchNumber tag and extract machine ID
        assertThat(machineId).isIn("ROA02", "LINE03"); // Either is valid since we have two BatchNumber tags
    }

    @Test
    @DisplayName("Should extract batch number correctly from BatchNumber tag values")
    void shouldExtractBatchNumberFromTagValue() throws Exception {
        // Given
        Instant timestamp1 = Instant.parse("2024-01-01T10:00:00Z");
        HistorianData data1 = createHistorianData(timestamp1, "ROA02_Inv_PHB.BatchNumber", 12345.0);
        HistorianData data2 = createHistorianData(timestamp1, "ROA02_Inv_PHB.Temperature", 85.0);

        // When
        testHarness.processElement(data1, timestamp1.toEpochMilli());
        testHarness.processElement(data2, timestamp1.toEpochMilli());

        // Trigger aggregation
        Instant timestamp2 = Instant.parse("2024-01-01T10:01:00Z");
        HistorianData trigger = createHistorianData(timestamp2, "trigger", 1.0);
        testHarness.processElement(trigger, timestamp2.toEpochMilli());
        
        // Advance processing time to trigger timer for final aggregation
        testHarness.setProcessingTime(timestamp2.toEpochMilli() + 10);

        // Then
        var outputs = testHarness.extractOutputValues();
        assertThat(outputs).hasSize(2);

        AggregatedHistorianData aggregated = outputs.get(0);
        Integer batchNumber = aggregated.extractBatchNumber();
        assertThat(batchNumber).isEqualTo(12345);
    }

    @Test
    @DisplayName("Should handle single record aggregation")
    void shouldHandleSingleRecordAggregation() throws Exception {
        // Given
        Instant timestamp1 = Instant.parse("2024-01-01T10:00:00Z");
        HistorianData singleData = createHistorianData(timestamp1, "ROA02_Inv_PHB.Temperature", 75.0);

        // When
        testHarness.processElement(singleData, timestamp1.toEpochMilli());

        // Trigger aggregation
        Instant timestamp2 = Instant.parse("2024-01-01T10:01:00Z");
        HistorianData trigger = createHistorianData(timestamp2, "trigger", 1.0);
        testHarness.processElement(trigger, timestamp2.toEpochMilli());
        
        // Advance processing time to trigger timer for final aggregation
        testHarness.setProcessingTime(timestamp2.toEpochMilli() + 10);

        // Then
        var outputs = testHarness.extractOutputValues();
        assertThat(outputs).hasSize(2);

        AggregatedHistorianData aggregated = outputs.get(0);
        assertThat(aggregated.getRecordCount()).isEqualTo(1);
        assertThat(aggregated.getTagValues()).hasSize(1);
        assertThat(aggregated.getTagValues().get("ROA02_Inv_PHB.Temperature")).isEqualTo(75.0);
    }

    @Test
    @DisplayName("Should handle empty aggregation gracefully")
    void shouldHandleEmptyAggregation() throws Exception {
        // Given - No data processed
        
        // When - Process a single element to trigger any pending aggregations
        Instant timestamp = Instant.parse("2024-01-01T10:00:00Z");
        HistorianData data = createHistorianData(timestamp, "test", 1.0);
        testHarness.processElement(data, timestamp.toEpochMilli());

        // Then - Should have one record with the single element
        var outputs = testHarness.extractOutputValues();
        // No output until timestamp changes, so this is expected
        assertThat(outputs).isEmpty();
    }

    @Test
    @DisplayName("Should maintain separate aggregations for different timestamps")
    void shouldMaintainSeparateAggregations() throws Exception {
        // Given - Data for timestamp 1
        Instant timestamp1 = Instant.parse("2024-01-01T10:00:00Z");
        testHarness.processElement(createHistorianData(timestamp1, "tag1", 10.0), timestamp1.toEpochMilli());
        testHarness.processElement(createHistorianData(timestamp1, "tag2", 20.0), timestamp1.toEpochMilli());

        // Data for timestamp 2 (triggers timestamp1 aggregation)
        Instant timestamp2 = Instant.parse("2024-01-01T10:01:00Z");
        testHarness.processElement(createHistorianData(timestamp2, "tag3", 30.0), timestamp2.toEpochMilli());

        // Data for timestamp 3 (triggers timestamp2 aggregation)
        Instant timestamp3 = Instant.parse("2024-01-01T10:02:00Z");
        testHarness.processElement(createHistorianData(timestamp3, "tag4", 40.0), timestamp3.toEpochMilli());
        
        // Advance processing time to trigger timer for final aggregation
        testHarness.setProcessingTime(timestamp3.toEpochMilli() + 10);

        // Then - Should have three aggregations
        var outputs = testHarness.extractOutputValues();
        assertThat(outputs).hasSize(3);

        // First aggregation (timestamp1)
        AggregatedHistorianData agg1 = outputs.get(0);
        assertThat(agg1.getDateTime()).isEqualTo(timestamp1);
        assertThat(agg1.getRecordCount()).isEqualTo(2);

        // Second aggregation (timestamp2)
        AggregatedHistorianData agg2 = outputs.get(1);
        assertThat(agg2.getDateTime()).isEqualTo(timestamp2);
        assertThat(agg2.getRecordCount()).isEqualTo(1);
        
        // Third aggregation (timestamp3)
        AggregatedHistorianData agg3 = outputs.get(2);
        assertThat(agg3.getDateTime()).isEqualTo(timestamp3);
        assertThat(agg3.getRecordCount()).isEqualTo(1);
    }

    // Helper method to create test historian data
    private HistorianData createHistorianData(Instant dateTime, String tagName, Double value) {
        HistorianData data = new HistorianData();
        data.setDateTime(dateTime);
        data.setTagName(tagName);
        data.setValue(value);
        return data;
    }
}