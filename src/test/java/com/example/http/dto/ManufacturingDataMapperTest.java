package com.example.http.dto;

import com.example.avro.LogsheetValue;
import com.example.avro.ManufacturingData;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests conversion between Avro objects and DTOs, and JSON serialization.
 */
class ManufacturingDataMapperTest {

    private ManufacturingDataMapper mapper;
    private ObjectMapper objectMapper;

    @BeforeEach
    void setUp() {
        mapper = ManufacturingDataMapper.INSTANCE;
        objectMapper = new ObjectMapper();
        objectMapper.registerModule(new JavaTimeModule());
    }

    @Test
    void testAvroToDto_shouldConvertAllFields() {
        // Given
        Instant triggerTime = Instant.parse("2024-01-15T10:30:00.000Z");
        
        LogsheetValue logsheetValue1 = new LogsheetValue("temp_01", "25.5");
        LogsheetValue logsheetValue2 = new LogsheetValue("pressure_01", "101.3");
        List<LogsheetValue> logsheetValues = Arrays.asList(logsheetValue1, logsheetValue2);
        
        ManufacturingData avroData = new ManufacturingData(
            "PO-12345",
            "Line-A",
            "Reactor-01",
            triggerTime,
            "MAT-789",
            "LOT-2024-001",
            1,
            100.5,
            logsheetValues
        );

        // When
        ManufacturingDataDTO dto = mapper.toDto(avroData);

        // Then
        assertThat(dto).isNotNull();
        assertThat(dto.getProcessOrderId()).isEqualTo("PO-12345");
        assertThat(dto.getLineName()).isEqualTo("Line-A");
        assertThat(dto.getEquipmentName()).isEqualTo("Reactor-01");
        assertThat(dto.getTriggerTimeUtc()).isEqualTo(triggerTime);
        assertThat(dto.getMaterialId()).isEqualTo("MAT-789");
        assertThat(dto.getLotCode()).isEqualTo("LOT-2024-001");
        assertThat(dto.getBatchNumber()).isEqualTo(1);
        assertThat(dto.getBatchWeight()).isEqualTo(100.5);
        
        assertThat(dto.getLogsheetValues()).hasSize(2);
        assertThat(dto.getLogsheetValues().get(0).getId()).isEqualTo("temp_01");
        assertThat(dto.getLogsheetValues().get(0).getValue()).isEqualTo("25.5");
        assertThat(dto.getLogsheetValues().get(1).getId()).isEqualTo("pressure_01");
        assertThat(dto.getLogsheetValues().get(1).getValue()).isEqualTo("101.3");
    }

    @Test
    void testDtoToAvro_shouldConvertAllFields() {
        // Given
        Instant triggerTime = Instant.parse("2024-01-15T10:30:00.000Z");
        
        LogsheetValueDTO logsheetValueDto1 = new LogsheetValueDTO("temp_01", "25.5");
        LogsheetValueDTO logsheetValueDto2 = new LogsheetValueDTO("pressure_01", "101.3");
        List<LogsheetValueDTO> logsheetValueDtos = Arrays.asList(logsheetValueDto1, logsheetValueDto2);
        
        ManufacturingDataDTO dto = new ManufacturingDataDTO(
            "PO-12345",
            "Line-A",
            "Reactor-01",
            triggerTime,
            "MAT-789",
            "LOT-2024-001",
            1,
            100.5,
            logsheetValueDtos
        );

        // When
        ManufacturingData avroData = mapper.toAvro(dto);

        // Then
        assertThat(avroData).isNotNull();
        assertThat(avroData.getProcessOrderId()).isEqualTo("PO-12345");
        assertThat(avroData.getLineName()).isEqualTo("Line-A");
        assertThat(avroData.getEquipmentName()).isEqualTo("Reactor-01");
        assertThat(avroData.getTriggerTimeUtc()).isEqualTo(triggerTime);
        assertThat(avroData.getMaterialId()).isEqualTo("MAT-789");
        assertThat(avroData.getLotCode()).isEqualTo("LOT-2024-001");
        assertThat(avroData.getBatchNumber()).isEqualTo(1);
        assertThat(avroData.getBatchWeight()).isEqualTo(100.5);
        
        assertThat(avroData.getLogsheetValues()).hasSize(2);
        assertThat(avroData.getLogsheetValues().get(0).getId()).isEqualTo("temp_01");
        assertThat(avroData.getLogsheetValues().get(0).getValue()).isEqualTo("25.5");
        assertThat(avroData.getLogsheetValues().get(1).getId()).isEqualTo("pressure_01");
        assertThat(avroData.getLogsheetValues().get(1).getValue()).isEqualTo("101.3");
    }

    @Test
    void testDtoJsonSerialization_shouldSerializeWithoutAvroSchemaReferences() throws Exception {
        // Given
        Instant triggerTime = Instant.parse("2024-01-15T10:30:00.000Z");
        
        LogsheetValueDTO logsheetValueDto = new LogsheetValueDTO("temp_01", "25.5");
        List<LogsheetValueDTO> logsheetValueDtos = Arrays.asList(logsheetValueDto);
        
        ManufacturingDataDTO dto = new ManufacturingDataDTO(
            "PO-12345",
            "Line-A",
            "Reactor-01",
            triggerTime,
            "MAT-789",
            "LOT-2024-001",
            1,
            100.5,
            logsheetValueDtos
        );

        // When
        String json = objectMapper.writeValueAsString(dto);

        // Then
        assertThat(json).isNotNull();
        assertThat(json).doesNotContain("SCHEMA$");
        assertThat(json).doesNotContain("schema");
        assertThat(json).contains("\"processOrderId\":\"PO-12345\"");
        assertThat(json).contains("\"lineName\":\"Line-A\"");
        assertThat(json).contains("\"equipmentName\":\"Reactor-01\"");
        assertThat(json).contains("\"materialId\":\"MAT-789\"");
        assertThat(json).contains("\"lotCode\":\"LOT-2024-001\"");
        assertThat(json).contains("\"batchNumber\":1");
        assertThat(json).contains("\"batchWeight\":100.5");
        assertThat(json).contains("\"logsheetValues\"");
        assertThat(json).contains("\"id\":\"temp_01\"");
        assertThat(json).contains("\"value\":\"25.5\"");
        
        // Verify timestamp format
        assertThat(json).contains("\"triggerTimeUtc\":\"2024-01-15T10:30:00.000Z\"");
    }

    @Test
    void testDtoJsonDeserialization_shouldDeserializeCorrectly() throws Exception {
        // Given
        String json = """
            {
                "processOrderId": "PO-12345",
                "lineName": "Line-A",
                "equipmentName": "Reactor-01",
                "triggerTimeUtc": "2024-01-15T10:30:00.000Z",
                "materialId": "MAT-789",
                "lotCode": "LOT-2024-001",
                "batchNumber": 1,
                "batchWeight": 100.5,
                "logsheetValues": [
                    {
                        "id": "temp_01",
                        "value": "25.5"
                    }
                ]
            }
            """;

        // When
        ManufacturingDataDTO dto = objectMapper.readValue(json, ManufacturingDataDTO.class);

        // Then
        assertThat(dto).isNotNull();
        assertThat(dto.getProcessOrderId()).isEqualTo("PO-12345");
        assertThat(dto.getLineName()).isEqualTo("Line-A");
        assertThat(dto.getEquipmentName()).isEqualTo("Reactor-01");
        assertThat(dto.getTriggerTimeUtc()).isEqualTo(Instant.parse("2024-01-15T10:30:00.000Z"));
        assertThat(dto.getMaterialId()).isEqualTo("MAT-789");
        assertThat(dto.getLotCode()).isEqualTo("LOT-2024-001");
        assertThat(dto.getBatchNumber()).isEqualTo(1);
        assertThat(dto.getBatchWeight()).isEqualTo(100.5);
        
        assertThat(dto.getLogsheetValues()).hasSize(1);
        assertThat(dto.getLogsheetValues().get(0).getId()).isEqualTo("temp_01");
        assertThat(dto.getLogsheetValues().get(0).getValue()).isEqualTo("25.5");
    }

    @Test
    void testRoundTripConversion_shouldPreserveAllData() {
        // Given
        Instant triggerTime = Instant.parse("2024-01-15T10:30:00.000Z");
        
        LogsheetValue logsheetValue = new LogsheetValue("temp_01", "25.5");
        List<LogsheetValue> logsheetValues = Arrays.asList(logsheetValue);
        
        ManufacturingData originalAvroData = new ManufacturingData(
            "PO-12345",
            "Line-A",
            "Reactor-01",
            triggerTime,
            "MAT-789",
            "LOT-2024-001",
            1,
            100.5,
            logsheetValues
        );

        // When - Convert Avro -> DTO -> Avro
        ManufacturingDataDTO dto = mapper.toDto(originalAvroData);
        ManufacturingData roundTripAvroData = mapper.toAvro(dto);

        // Then
        assertThat(roundTripAvroData.getProcessOrderId()).isEqualTo(originalAvroData.getProcessOrderId());
        assertThat(roundTripAvroData.getLineName()).isEqualTo(originalAvroData.getLineName());
        assertThat(roundTripAvroData.getEquipmentName()).isEqualTo(originalAvroData.getEquipmentName());
        assertThat(roundTripAvroData.getTriggerTimeUtc()).isEqualTo(originalAvroData.getTriggerTimeUtc());
        assertThat(roundTripAvroData.getMaterialId()).isEqualTo(originalAvroData.getMaterialId());
        assertThat(roundTripAvroData.getLotCode()).isEqualTo(originalAvroData.getLotCode());
        assertThat(roundTripAvroData.getBatchNumber()).isEqualTo(originalAvroData.getBatchNumber());
        assertThat(roundTripAvroData.getBatchWeight()).isEqualTo(originalAvroData.getBatchWeight());
        
        assertThat(roundTripAvroData.getLogsheetValues()).hasSize(1);
        assertThat(roundTripAvroData.getLogsheetValues().get(0).getId())
            .isEqualTo(originalAvroData.getLogsheetValues().get(0).getId());
        assertThat(roundTripAvroData.getLogsheetValues().get(0).getValue())
            .isEqualTo(originalAvroData.getLogsheetValues().get(0).getValue());
    }
}