package com.example.http;

import com.example.avro.ManufacturingData;
import com.example.config.FlinkConfig;
import com.example.proto.ApiResponseMessage;
import com.example.proto.ManufacturingDataMessage;
import com.example.proto.LogsheetValue;
import jakarta.enterprise.context.ApplicationScoped;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.configuration.Configuration;
import okhttp3.*;

/**
 * Protobuf-based HTTP API async function for enriching manufacturing data.
 * Uses binary protobuf serialization for efficient network transport.
 */
@Slf4j
@ApplicationScoped
public class HttpApiProtobufAsyncFunction extends BaseHttpApiAsyncFunction<EnrichedManufacturingData> {
    
    public HttpApiProtobufAsyncFunction(FlinkConfig config) {
        super(config);
    }
    
    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        
        log.info("HttpApiProtobufAsyncFunction (Protobuf) initialized");
    }
    
    @Override
    protected RequestBody createRequestBody(ManufacturingData input) throws Exception {
        // Convert Avro object to genuine protobuf message and serialize to binary
        ManufacturingDataMessage.Builder messageBuilder = ManufacturingDataMessage.newBuilder()
            .setProcessOrderId(input.getProcessOrderId().toString())
            .setLineName(input.getLineName().toString())
            .setEquipmentName(input.getEquipmentName().toString())
            .setTriggerTimeUtc(input.getTriggerTimeUtc().toEpochMilli())
            .setMaterialId(input.getMaterialId().toString())
            .setLotCode(input.getLotCode().toString())
            .setBatchNumber(input.getBatchNumber())
            .setBatchWeight(input.getBatchWeight());
            
        // Convert Avro LogsheetValue objects to protobuf LogsheetValue objects
        for (com.example.avro.LogsheetValue avroLogsheetValue : input.getLogsheetValues()) {
            LogsheetValue protoLogsheetValue = LogsheetValue.newBuilder()
                .setId(avroLogsheetValue.getId().toString())
                .setValue(avroLogsheetValue.getValue().toString())
                .build();
            messageBuilder.addLogsheetValues(protoLogsheetValue);
        }
        
        ManufacturingDataMessage protoMessage = messageBuilder.build();
        
        byte[] protobufData = protoMessage.toByteArray();
        
        return RequestBody.create(protobufData, okhttp3.MediaType.get("application/x-protobuf"));
    }
    
    @Override
    protected String getContentType() {
        return "application/x-protobuf";
    }
    
    @Override
    protected EnrichedManufacturingData parseSuccessResponse(ManufacturingData input, String responseBody) throws Exception {
        // Parse genuine protobuf binary response
        byte[] responseBytes = responseBody.getBytes("ISO-8859-1"); // Preserve binary data
        ApiResponseMessage apiResponse = ApiResponseMessage.parseFrom(responseBytes);
        
        log.debug("HTTP request successful for processOrderId={}, response: success={}, processedValue={}", 
                 input.getProcessOrderId(), apiResponse.getSuccess(), apiResponse.getProcessedValue());
        
        // Convert protobuf response to our standard format
        ApiResponse standardResponse = new ApiResponse(
            apiResponse.getSuccess(),
            apiResponse.getProcessedValue()
        );
        
        return new EnrichedManufacturingData(input, standardResponse);
    }
    
    @Override
    protected EnrichedManufacturingData createErrorResult(ManufacturingData input, String errorMessage) {
        return new EnrichedManufacturingData(input, errorMessage);
    }
}