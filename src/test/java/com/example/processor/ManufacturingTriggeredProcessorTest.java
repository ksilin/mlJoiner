package com.example.processor;

import com.example.avro.LogsheetValue;
import com.example.avro.ManufacturingData;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;

import java.time.Instant;
import java.util.Arrays;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for ManufacturingTriggeredProcessor focusing on machine ID extraction logic.
 * Simplified tests that focus on the business logic without Flink test harness complexity.
 */
class ManufacturingTriggeredProcessorTest {

    private ManufacturingTriggeredProcessor processor;

    @BeforeEach
    void setUp() {
        processor = new ManufacturingTriggeredProcessor();
    }

    @Test
    @DisplayName("Should extract machine ID correctly from manufacturing data")
    void shouldExtractMachineIdFromManufacturingData() throws Exception {
        // This test verifies the machine ID extraction logic which is the core business logic
        
        // Given - Manufacturing data with various process order patterns
        ManufacturingData data1 = createManufacturingData("ROA02_ProductionOrder_001", 100);
        ManufacturingData data2 = createManufacturingData("LINE03_Special_Order_002", 200);
        ManufacturingData data3 = createManufacturingData("MACHINE01_Order", 300);
        
        // Test the extraction logic via reflection to access private method
        // In a real test environment, you might make this method package-private for testing
        java.lang.reflect.Method extractMethod = ManufacturingTriggeredProcessor.class
            .getDeclaredMethod("extractMachineIdFromManufacturing", ManufacturingData.class);
        extractMethod.setAccessible(true);
        
        // When - Extract machine IDs
        String machineId1 = (String) extractMethod.invoke(processor, data1);
        String machineId2 = (String) extractMethod.invoke(processor, data2);
        String machineId3 = (String) extractMethod.invoke(processor, data3);
        
        // Then - Should extract correct machine IDs
        assertThat(machineId1).isEqualTo("ROA02");
        assertThat(machineId2).isEqualTo("LINE03");
        assertThat(machineId3).isEqualTo("MACHINE01");
    }
    
    @Test
    @DisplayName("Should handle process order edge cases correctly")
    void shouldHandleProcessOrderEdgeCases() throws Exception {
        // Given - Edge case manufacturing data
        ManufacturingData shortData = createManufacturingData("AB_Short", 100);
        ManufacturingData noUnderscoreData = createManufacturingData("SIMPLE", 200);
        ManufacturingData veryShortData = createManufacturingData("XY", 300);
        
        // Test the extraction logic via reflection
        java.lang.reflect.Method extractMethod = ManufacturingTriggeredProcessor.class
            .getDeclaredMethod("extractMachineIdFromManufacturing", ManufacturingData.class);
        extractMethod.setAccessible(true);
        
        // When - Extract machine IDs
        String machineId1 = (String) extractMethod.invoke(processor, shortData);
        String machineId2 = (String) extractMethod.invoke(processor, noUnderscoreData);
        String machineId3 = (String) extractMethod.invoke(processor, veryShortData);
        
        // Then - Should handle edge cases gracefully
        assertThat(machineId1).isEqualTo("AB");
        assertThat(machineId2).isEqualTo("SIMPLE");
        assertThat(machineId3).isEqualTo("DEFAULT_MACHINE");
    }

    // Helper method to create test manufacturing data
    private ManufacturingData createManufacturingData(String processOrderId, Integer batchNumber) {
        ManufacturingData data = new ManufacturingData();
        data.setProcessOrderId(processOrderId);
        data.setLineName("TestLine");
        data.setEquipmentName("TestEquipment");
        data.setTriggerTimeUtc(Instant.now());
        data.setMaterialId("TestMaterial");
        data.setLotCode("TestLot");
        data.setBatchNumber(batchNumber);
        data.setBatchWeight(100.0);
        data.setLogsheetValues(Arrays.asList(
            createLogsheetValue("param1", "value1"),
            createLogsheetValue("param2", "value2")
        ));
        return data;
    }

    // Helper method to create logsheet values
    private LogsheetValue createLogsheetValue(String id, String value) {
        LogsheetValue logsheetValue = new LogsheetValue();
        logsheetValue.setId(id);
        logsheetValue.setValue(value);
        return logsheetValue;
    }
}