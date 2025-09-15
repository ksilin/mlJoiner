package com.example.http.dto;

import com.example.avro.LogsheetValue;
import com.example.avro.ManufacturingData;
import org.mapstruct.Mapper;
import org.mapstruct.Mapping;
import org.mapstruct.factory.Mappers;

import java.util.List;

/**
 * MapStruct mapper for converting between Avro objects and DTOs.
 */
@Mapper(componentModel = "cdi") // Quarkus uses CDI
public interface ManufacturingDataMapper {
    
    ManufacturingDataMapper INSTANCE = Mappers.getMapper(ManufacturingDataMapper.class);
    
    @Mapping(source = "processOrderId", target = "processOrderId")
    @Mapping(source = "lineName", target = "lineName")
    @Mapping(source = "equipmentName", target = "equipmentName")
    @Mapping(source = "triggerTimeUtc", target = "triggerTimeUtc")
    @Mapping(source = "materialId", target = "materialId")
    @Mapping(source = "lotCode", target = "lotCode")
    @Mapping(source = "batchNumber", target = "batchNumber")
    @Mapping(source = "batchWeight", target = "batchWeight")
    @Mapping(source = "logsheetValues", target = "logsheetValues")
    ManufacturingDataDTO toDto(ManufacturingData manufacturingData);
    
    @Mapping(source = "processOrderId", target = "processOrderId")
    @Mapping(source = "lineName", target = "lineName")
    @Mapping(source = "equipmentName", target = "equipmentName")
    @Mapping(source = "triggerTimeUtc", target = "triggerTimeUtc")
    @Mapping(source = "materialId", target = "materialId")
    @Mapping(source = "lotCode", target = "lotCode")
    @Mapping(source = "batchNumber", target = "batchNumber")
    @Mapping(source = "batchWeight", target = "batchWeight")
    @Mapping(source = "logsheetValues", target = "logsheetValues")
    ManufacturingData toAvro(ManufacturingDataDTO dto);
    
    @Mapping(source = "id", target = "id")
    @Mapping(source = "value", target = "value")
    LogsheetValueDTO toDto(LogsheetValue logsheetValue);
    
    @Mapping(source = "id", target = "id")
    @Mapping(source = "value", target = "value")
    LogsheetValue toAvro(LogsheetValueDTO dto);
    
    List<LogsheetValueDTO> toDtoList(List<LogsheetValue> logsheetValues);
    
    List<LogsheetValue> toAvroList(List<LogsheetValueDTO> dtos);
}