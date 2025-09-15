package com.example.processor;

import com.example.avro.LogsheetValue;
import com.example.avro.ManufacturingData;
import com.example.processor.ManufacturingDataProcessor.ProcessingException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;

import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Unit tests for ManufacturingDataProcessor business logic.
 */
class ManufacturingDataProcessorTest {

    private ManufacturingDataProcessor processor;
    private ManufacturingData validData;

    @BeforeEach
    void setUp() {
        processor = new ManufacturingDataProcessor();
        validData = createValidManufacturingData();
    }

    @Test
    @DisplayName("Should successfully process valid manufacturing data")
    void shouldProcessValidData() throws ProcessingException {
        // When
        ManufacturingData result = processor.process(validData);

        // Then
        assertThat(result).isNotNull();
        assertThat(result.getProcessOrderId()).isEqualTo("PO-12345");
        assertThat(result.getLineName()).isEqualTo("Line-A");
        assertThat(result.getMaterialId()).isEqualTo("MAT-001");
        assertThat(result.getLogsheetValues()).hasSize(2);
    }

    @Test
    @DisplayName("Should throw exception when manufacturing data is null")
    void shouldThrowExceptionForNullData() {
        assertThatThrownBy(() -> processor.process(null))
            .isInstanceOf(ProcessingException.class)
            .hasMessage("Manufacturing data cannot be null");
    }

    @Test
    @DisplayName("Should throw exception when process order ID is null")
    void shouldThrowExceptionForNullProcessOrderId() {
        // Given
        ManufacturingData data = createValidManufacturingData();
        data.setProcessOrderId(null);

        // When/Then
        assertThatThrownBy(() -> processor.process(data))
            .isInstanceOf(ProcessingException.class)
            .hasMessage("Process Order ID is required");
    }

    @Test
    @DisplayName("Should throw exception when process order ID is empty")
    void shouldThrowExceptionForEmptyProcessOrderId() {
        // Given
        ManufacturingData data = createValidManufacturingData();
        data.setProcessOrderId("   ");

        // When/Then
        assertThatThrownBy(() -> processor.process(data))
            .isInstanceOf(ProcessingException.class)
            .hasMessage("Process Order ID is required");
    }

    @Test
    @DisplayName("Should throw exception when line name is null")
    void shouldThrowExceptionForNullLineName() {
        // Given
        ManufacturingData data = createValidManufacturingData();
        data.setLineName(null);

        // When/Then
        assertThatThrownBy(() -> processor.process(data))
            .isInstanceOf(ProcessingException.class)
            .hasMessage("Line Name is required");
    }

    @Test
    @DisplayName("Should throw exception when material ID is null")
    void shouldThrowExceptionForNullMaterialId() {
        // Given
        ManufacturingData data = createValidManufacturingData();
        data.setMaterialId(null);

        // When/Then
        assertThatThrownBy(() -> processor.process(data))
            .isInstanceOf(ProcessingException.class)
            .hasMessage("Material ID is required");
    }

    @Test
    @DisplayName("Should throw exception when trigger time is null")
    void shouldThrowExceptionForNullTriggerTime() {
        // Given - Create data manually without calling setTriggerTimeUtc(null) which throws NPE
        ManufacturingData data = new ManufacturingData();
        data.setProcessOrderId("PO-12345");
        data.setLineName("Line-A");
        data.setEquipmentName("Equipment-1");
        // Don't set triggerTimeUtc - it will be null by default
        data.setMaterialId("MAT-001");
        data.setLotCode("LOT-ABC123");
        data.setBatchNumber(42);
        data.setBatchWeight(123.45);
        data.setLogsheetValues(Arrays.asList());

        // When/Then
        assertThatThrownBy(() -> processor.process(data))
            .isInstanceOf(ProcessingException.class)
            .hasMessage("Trigger Time UTC cannot be null");
    }

    @Test
    @DisplayName("Should throw exception when logsheet values are null")
    void shouldThrowExceptionForNullLogsheetValues() {
        // Given
        ManufacturingData data = createValidManufacturingData();
        data.setLogsheetValues(null);

        // When/Then
        assertThatThrownBy(() -> processor.process(data))
            .isInstanceOf(ProcessingException.class)
            .hasMessage("Logsheet values cannot be null");
    }

    @Test
    @DisplayName("Should successfully validate completely valid data")
    void shouldValidateValidData() throws ProcessingException {
        // Should not throw any exception
        processor.validateManufacturingData(validData);
    }

    @Test
    @DisplayName("Should accept empty logsheet values list")
    void shouldAcceptEmptyLogsheetValues() throws ProcessingException {
        // Given
        ManufacturingData data = createValidManufacturingData();
        data.setLogsheetValues(Collections.emptyList());

        // When/Then - should not throw exception
        ManufacturingData result = processor.process(data);
        assertThat(result.getLogsheetValues()).isEmpty();
    }

    @Test
    @DisplayName("Should create Flink MapFunction that applies processor logic")
    void shouldCreateMapFunction() throws Exception {
        // Given
        var mapFunction = processor.asMapFunction();

        // When
        ManufacturingData result = mapFunction.map(validData);

        // Then
        assertThat(result).isNotNull();
        assertThat(result.getProcessOrderId()).isEqualTo("PO-12345");
        assertThat(result.getLineName()).isEqualTo("Line-A");
    }

    @Test
    @DisplayName("Should handle MapFunction exceptions properly")
    void shouldHandleMapFunctionExceptions() {
        // Given
        var mapFunction = processor.asMapFunction();
        ManufacturingData invalidData = createValidManufacturingData();
        invalidData.setProcessOrderId(null);

        // When/Then
        assertThatThrownBy(() -> mapFunction.map(invalidData))
            .isInstanceOf(ProcessingException.class)
            .hasMessage("Process Order ID is required");
    }

    @Test
    @DisplayName("Should process data with various logsheet value sizes")
    void shouldProcessDataWithVariousLogsheetSizes() throws ProcessingException {
        // Test with no logsheet values
        ManufacturingData dataNoValues = createValidManufacturingData();
        dataNoValues.setLogsheetValues(Collections.emptyList());
        
        ManufacturingData result1 = processor.process(dataNoValues);
        assertThat(result1.getLogsheetValues()).isEmpty();

        // Test with many logsheet values
        ManufacturingData dataManyValues = createValidManufacturingData();
        List<LogsheetValue> manyValues = Arrays.asList(
            createLogsheetValue("param1", "value1"),
            createLogsheetValue("param2", "value2"),
            createLogsheetValue("param3", "value3"),
            createLogsheetValue("param4", "value4"),
            createLogsheetValue("param5", "value5")
        );
        dataManyValues.setLogsheetValues(manyValues);
        
        ManufacturingData result2 = processor.process(dataManyValues);
        assertThat(result2.getLogsheetValues()).hasSize(5);
    }

    // Helper methods for creating test data

    private ManufacturingData createValidManufacturingData() {
        ManufacturingData data = new ManufacturingData();
        data.setProcessOrderId("PO-12345");
        data.setLineName("Line-A");
        data.setEquipmentName("Equipment-1");
        data.setTriggerTimeUtc(Instant.now());
        data.setMaterialId("MAT-001");
        data.setLotCode("LOT-ABC123");
        data.setBatchNumber(42);
        data.setBatchWeight(123.45);
        
        List<LogsheetValue> logsheetValues = Arrays.asList(
            createLogsheetValue("temperature", "85.2"),
            createLogsheetValue("pressure", "2.1")
        );
        data.setLogsheetValues(logsheetValues);
        
        return data;
    }

    private LogsheetValue createLogsheetValue(String id, String value) {
        LogsheetValue logsheetValue = new LogsheetValue();
        logsheetValue.setId(id);
        logsheetValue.setValue(value);
        return logsheetValue;
    }
}