package com.example.processor;

import com.example.avro.AggregatedHistorianData;
import com.example.avro.HistorianTransformations;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.ProcessFunctionTestHarnesses;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for HistorianTransformationProcessor using Flink test harness.
 */
class HistorianTransformationProcessorTest {

    private KeyedOneInputStreamOperatorTestHarness<String, AggregatedHistorianData, HistorianTransformations> testHarness;
    private HistorianTransformationProcessor processor;

    @BeforeEach
    void setUp() throws Exception {
        processor = new HistorianTransformationProcessor();
        testHarness = ProcessFunctionTestHarnesses.forKeyedProcessFunction(
            processor,
            (AggregatedHistorianData data) -> data.extractMachineId() + "-" + data.extractBatchNumber(),
            TypeInformation.of(String.class)
        );
        testHarness.open();
    }

    @Test
    @DisplayName("Should calculate MIN/MAX/AVG transformations for single machine-batch group")
    void shouldCalculateTransformationsForSingleGroup() throws Exception {
        // Given - Three aggregated records for same machine+batch
        String machineId = "ROA02";
        Integer batchNumber = 12345;

        // TODO - use real tags
        AggregatedHistorianData agg1 = createAggregatedData(
            Instant.parse("2024-01-01T10:00:00Z"), machineId, batchNumber, 
            Map.of("temperature", 85.0, "pressure", 2.1)
        );
        AggregatedHistorianData agg2 = createAggregatedData(
            Instant.parse("2024-01-01T10:01:00Z"), machineId, batchNumber,
            Map.of("temperature", 90.0, "pressure", 2.3)
        );
        AggregatedHistorianData agg3 = createAggregatedData(
            Instant.parse("2024-01-01T10:02:00Z"), machineId, batchNumber,
            Map.of("temperature", 87.0, "pressure", 2.0)
        );

        // When - Process all aggregated records
        testHarness.processElement(agg1, agg1.getDateTime().toEpochMilli());
        testHarness.processElement(agg2, agg2.getDateTime().toEpochMilli());
        testHarness.processElement(agg3, agg3.getDateTime().toEpochMilli());

        // Advance processing time to trigger timers
        testHarness.setProcessingTime(Instant.parse("2024-01-01T10:05:00Z").toEpochMilli());

        // Then - Should have separate transformation results for each tag type
        var outputs = testHarness.extractOutputValues();
        assertThat(outputs).hasSize(2); // One for Temperature, one for Pressure

        // Find Temperature and Pressure transformations
        HistorianTransformations tempTransformation = outputs.stream()
            .filter(t -> t.getMachineId().contains("Temperature"))
            .findFirst()
            .orElseThrow(() -> new AssertionError("Temperature transformation not found"));
        
        HistorianTransformations pressureTransformation = outputs.stream()
            .filter(t -> t.getMachineId().contains("Pressure"))
            .findFirst()
            .orElseThrow(() -> new AssertionError("Pressure transformation not found"));
        
        // Check temperature transformation
        assertThat(tempTransformation.getMachineId()).isEqualTo("ROA02-Temperature");
        assertThat(tempTransformation.getBatchNumber()).isEqualTo(batchNumber);
        assertThat(tempTransformation.getStartDateTime()).isEqualTo(Instant.parse("2024-01-01T10:00:00Z"));
        assertThat(tempTransformation.getEndDateTime()).isEqualTo(Instant.parse("2024-01-01T10:02:00Z"));
        
        // Temperature values: [85.0, 90.0, 87.0] -> min=85.0, max=90.0, avg=87.33
        assertThat(tempTransformation.getMinValue()).isEqualTo(85.0);
        assertThat(tempTransformation.getMaxValue()).isEqualTo(90.0);
        assertThat(tempTransformation.getAvgValue()).isBetween(87.0, 88.0); // (85+90+87)/3 = 87.33
        assertThat(tempTransformation.getRecordCount()).isEqualTo(3);
        
        // Check pressure transformation
        assertThat(pressureTransformation.getMachineId()).isEqualTo("ROA02-Pressure");
        assertThat(pressureTransformation.getBatchNumber()).isEqualTo(batchNumber);
        
        // Pressure values: [2.1, 2.3, 2.0] -> min=2.0, max=2.3, avg=2.13
        assertThat(pressureTransformation.getMinValue()).isEqualTo(2.0);
        assertThat(pressureTransformation.getMaxValue()).isEqualTo(2.3);
        assertThat(pressureTransformation.getAvgValue()).isBetween(2.1, 2.2); // (2.1+2.3+2.0)/3 = 2.13
        assertThat(pressureTransformation.getRecordCount()).isEqualTo(3);
    }

    @Test
    @DisplayName("Should handle single aggregation record correctly")
    void shouldHandleSingleAggregationRecord() throws Exception {
        // Given - Single aggregated record
        AggregatedHistorianData agg = createAggregatedData(
            Instant.parse("2024-01-01T10:00:00Z"), "LINE03", 67890,
            Map.of("temperature", 75.0, "pressure", 1.8, "flow", 3.2)
        );

        // When
        testHarness.processElement(agg, agg.getDateTime().toEpochMilli());
        testHarness.setProcessingTime(Instant.parse("2024-01-01T10:05:00Z").toEpochMilli());

        // Then - Should have separate transformations for each tag type
        var outputs = testHarness.extractOutputValues();
        assertThat(outputs).hasSize(3); // Temperature, Pressure, Flow

        // Find each transformation by tag type
        HistorianTransformations tempTransformation = outputs.stream()
            .filter(t -> t.getMachineId().contains("Temperature"))
            .findFirst()
            .orElseThrow(() -> new AssertionError("Temperature transformation not found"));
        
        HistorianTransformations pressureTransformation = outputs.stream()
            .filter(t -> t.getMachineId().contains("Pressure"))
            .findFirst()
            .orElseThrow(() -> new AssertionError("Pressure transformation not found"));
            
        HistorianTransformations flowTransformation = outputs.stream()
            .filter(t -> t.getMachineId().contains("Flow"))
            .findFirst()
            .orElseThrow(() -> new AssertionError("Flow transformation not found"));
        
        // Check temperature transformation
        assertThat(tempTransformation.getMachineId()).isEqualTo("LINE03-Temperature");
        assertThat(tempTransformation.getBatchNumber()).isEqualTo(67890);
        assertThat(tempTransformation.getStartDateTime()).isEqualTo(tempTransformation.getEndDateTime());
        assertThat(tempTransformation.getMinValue()).isEqualTo(75.0);
        assertThat(tempTransformation.getMaxValue()).isEqualTo(75.0);
        assertThat(tempTransformation.getAvgValue()).isEqualTo(75.0);
        assertThat(tempTransformation.getRecordCount()).isEqualTo(1);
        
        // Check pressure transformation
        assertThat(pressureTransformation.getMachineId()).isEqualTo("LINE03-Pressure");
        assertThat(pressureTransformation.getMinValue()).isEqualTo(1.8);
        assertThat(pressureTransformation.getMaxValue()).isEqualTo(1.8);
        assertThat(pressureTransformation.getAvgValue()).isEqualTo(1.8);
        
        // Check flow transformation  
        assertThat(flowTransformation.getMachineId()).isEqualTo("LINE03-Flow");
        assertThat(flowTransformation.getMinValue()).isEqualTo(3.2);
        assertThat(flowTransformation.getMaxValue()).isEqualTo(3.2);
        assertThat(flowTransformation.getAvgValue()).isEqualTo(3.2);
    }

    @Test
    @DisplayName("Should handle multiple different machine-batch groups separately")
    void shouldHandleMultipleGroupsSeparately() throws Exception {
        // Given - Records for two different machine-batch combinations
        AggregatedHistorianData agg1Group1 = createAggregatedData(
            Instant.parse("2024-01-01T10:00:00Z"), "ROA02", 100,
            Map.of("value", 10.0)
        );
        AggregatedHistorianData agg2Group1 = createAggregatedData(
            Instant.parse("2024-01-01T10:01:00Z"), "ROA02", 100,
            Map.of("value", 20.0)
        );
        
        AggregatedHistorianData agg1Group2 = createAggregatedData(
            Instant.parse("2024-01-01T10:00:00Z"), "LINE03", 200,
            Map.of("value", 30.0)
        );
        AggregatedHistorianData agg2Group2 = createAggregatedData(
            Instant.parse("2024-01-01T10:01:00Z"), "LINE03", 200,
            Map.of("value", 40.0)
        );

        // When
        testHarness.processElement(agg1Group1, agg1Group1.getDateTime().toEpochMilli());
        testHarness.processElement(agg2Group1, agg2Group1.getDateTime().toEpochMilli());
        testHarness.processElement(agg1Group2, agg1Group2.getDateTime().toEpochMilli());
        testHarness.processElement(agg2Group2, agg2Group2.getDateTime().toEpochMilli());
        
        testHarness.setProcessingTime(Instant.parse("2024-01-01T10:05:00Z").toEpochMilli());

        // Then - Should have two transformation results
        var outputs = testHarness.extractOutputValues();
        assertThat(outputs).hasSize(2);

        // Find results by machine ID with tag type suffix
        HistorianTransformations group1Result = outputs.stream()
            .filter(t -> t.getMachineId().equals("ROA02-value"))
            .findFirst().orElse(null);
        HistorianTransformations group2Result = outputs.stream()
            .filter(t -> t.getMachineId().equals("LINE03-value"))
            .findFirst().orElse(null);

        assertThat(group1Result).isNotNull();
        assertThat(group1Result.getBatchNumber()).isEqualTo(100);
        assertThat(group1Result.getMinValue()).isEqualTo(10.0);
        assertThat(group1Result.getMaxValue()).isEqualTo(20.0);
        assertThat(group1Result.getAvgValue()).isEqualTo(15.0);

        assertThat(group2Result).isNotNull();
        assertThat(group2Result.getBatchNumber()).isEqualTo(200);
        assertThat(group2Result.getMinValue()).isEqualTo(30.0);
        assertThat(group2Result.getMaxValue()).isEqualTo(40.0);
        assertThat(group2Result.getAvgValue()).isEqualTo(35.0);
    }

    @Test
    @DisplayName("Should handle empty tag values gracefully")
    void shouldHandleEmptyTagValues() throws Exception {
        // Given - Aggregated data with empty tag values
        AggregatedHistorianData agg = createAggregatedData(
            Instant.parse("2024-01-01T10:00:00Z"), "MACHINE01", 123,
            Map.of() // Empty map
        );

        // When
        testHarness.processElement(agg, agg.getDateTime().toEpochMilli());
        testHarness.setProcessingTime(Instant.parse("2024-01-01T10:05:00Z").toEpochMilli());

        // Then - Should still produce a result but with no statistical values
        var outputs = testHarness.extractOutputValues();
        assertThat(outputs).hasSize(1);

        HistorianTransformations transformation = outputs.get(0);
        assertThat(transformation.getMachineId()).isEqualTo("MACHINE01");
        assertThat(transformation.getBatchNumber()).isEqualTo(123);
        assertThat(transformation.getRecordCount()).isEqualTo(0);
        
        // Min/Max/Avg should handle empty case gracefully
        // The actual implementation should define behavior for empty data
    }

    @Test
    @DisplayName("Should correctly format transformation key")
    void shouldCorrectlyFormatTransformationKey() throws Exception {
        // Given
        AggregatedHistorianData agg = createAggregatedData(
            Instant.parse("2024-01-01T10:00:00Z"), "TEST_MACHINE", 99999,
            Map.of("sensor1", 42.0)
        );

        // When
        testHarness.processElement(agg, agg.getDateTime().toEpochMilli());
        testHarness.setProcessingTime(Instant.parse("2024-01-01T10:05:00Z").toEpochMilli());

        // Then
        var outputs = testHarness.extractOutputValues();
        assertThat(outputs).hasSize(1);

        HistorianTransformations transformation = outputs.get(0);
        assertThat(transformation.getTransformationKey()).isEqualTo("TEST_MACHINE-sensor1-99999");
    }

    // Helper method to create test aggregated historian data
    private AggregatedHistorianData createAggregatedData(Instant timestamp, String machineId, Integer batchNumber, Map<String, Double> tagValues) {
        // Create tag values that include BatchNumber tag for machine ID extraction
        Map<String, Double> allTagValues = new HashMap<>(tagValues);
        allTagValues.put(machineId + "_Inv_PHB.BatchNumber", (double) batchNumber);
        
        AggregatedHistorianData data = new AggregatedHistorianData(
            timestamp,
            allTagValues,
            allTagValues.size()
        );
        return data;
    }
}