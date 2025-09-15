package com.example.pipeline;

import com.example.avro.ManufacturingData;
import com.example.avro.HistorianData;
import com.example.avro.DmoData;
import com.example.avro.AggregatedHistorianData;
import com.example.avro.HistorianTransformations;
import com.example.config.FlinkConfig;
import com.example.processor.ManufacturingDataProcessor;
import com.example.processor.HistorianAggregationProcessor;
import com.example.processor.HistorianTransformationProcessor;
import com.example.processor.ManufacturingTriggeredProcessor;
import com.example.http.HttpApiAsyncFunction;
import com.example.http.EnrichedManufacturingData;
import com.example.kafka.KafkaSinkFactory;
import com.example.kafka.MultiSourceKafkaFactory;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.AsyncDataStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import java.time.Duration;
import java.util.concurrent.TimeUnit;

/**
 * constructing and executing the manufacturing data processing pipeline
 */
@ApplicationScoped
public class ManufacturingDataPipeline {
    
    private final FlinkConfig config;
    private final ManufacturingDataProcessor processor;
    private final KafkaSinkFactory sinkFactory;
    
    @Inject
    public ManufacturingDataPipeline(
            FlinkConfig config,
            ManufacturingDataProcessor processor,
            KafkaSinkFactory sinkFactory) {
        this.config = config;
        this.processor = processor;
        this.sinkFactory = sinkFactory;
    }
    
    /**
     * Pipeline configuration parameters.
     */
    public static class PipelineConfig {
        private final int parallelism;
        private final Duration outOfOrdernessWindow;
        private final long checkpointInterval;
        
        public PipelineConfig(int parallelism, Duration outOfOrdernessWindow, long checkpointInterval) {
            this.parallelism = parallelism;
            this.outOfOrdernessWindow = outOfOrdernessWindow;
            this.checkpointInterval = checkpointInterval;
        }
        
        public int getParallelism() { return parallelism; }
        public Duration getOutOfOrdernessWindow() { return outOfOrdernessWindow; }
        public long getCheckpointInterval() { return checkpointInterval; }
        
        public static PipelineConfig defaults() {
            return new PipelineConfig(2, Duration.ofSeconds(10), 10_000L);
        }
        
        public static PipelineConfig from(FlinkConfig config) {
            return new PipelineConfig(
                config.parallelism(),
                Duration.ofSeconds(10), // TODO - make configurable
                10_000L // TODO - make configurable
            );
        }
    }
    
    /**
     * creating data sources.
     */
    @FunctionalInterface
    public interface SourceFactory {
        DataStreamSource<ManufacturingData> createSource(StreamExecutionEnvironment env, WatermarkStrategy<ManufacturingData> watermarkStrategy);
    }
    
    /**
     * applying sinks to processed streams.
     */
    @FunctionalInterface
    public interface SinkFactory {
        void applySink(DataStream<ManufacturingData> stream);
    }
    
    
    /**
     * Creates a production pipeline with multi-source data joining, HTTP API integration and topic routing.
     * 
     * This pipeline:
     * 1. Joins Manufacturing, Historian, and DMO data sources
     * 2. Processes joined data with business logic
     * 3. Makes async HTTP API calls (Manufacturing data only)
     * 4. Routes successful responses to success topic
     * 5. Routes failed responses to DLQ topic
     */
    public DataStream<EnrichedManufacturingData> createHttpApiPipeline(
            StreamExecutionEnvironment env,
            MultiSourceKafkaFactory sourceFactory) {
        
        PipelineConfig pipelineConfig = PipelineConfig.from(config);
        
        // Configure environment
        env.enableCheckpointing(pipelineConfig.getCheckpointInterval());
        
        // Create Manufacturing Data source (trigger stream - keyed by processOrderId)
        DataStreamSource<ManufacturingData> manufacturingStream = env
            .fromSource(
                sourceFactory.createManufacturingDataSource(),
                WatermarkStrategy.forBoundedOutOfOrderness(pipelineConfig.getOutOfOrdernessWindow()),
                "Manufacturing Data Source"
            )
            .setParallelism(pipelineConfig.getParallelism());
        
        // Create Historian Data source (unkeyed stream)
        DataStreamSource<HistorianData> historianStream = env
            .fromSource(
                sourceFactory.createHistorianDataSource(),
                WatermarkStrategy.noWatermarks(),
                "Historian Data Source"
            )
            .setParallelism(pipelineConfig.getParallelism());
        
        // Create DMO Data source (keyed stream) 
        DataStreamSource<DmoData> dmoStream = env
            .fromSource(
                sourceFactory.createDmoDataSource(),
                WatermarkStrategy.noWatermarks(),
                "DMO Data Source"
            )
            .setParallelism(pipelineConfig.getParallelism());
        
        // Key all streams by processOrderId
        DataStream<ManufacturingData> keyedManufacturingStream = manufacturingStream
            .keyBy(data -> data.getProcessOrderId().toString());
            
        DataStream<DmoData> keyedDmoStream = dmoStream
            .keyBy(data -> data.getProcessOrder().toString());
            
        // === PIPELINE ===
        
        // Stage 1: Initial Historian Aggregation - all records for a common TS to a record
        DataStream<AggregatedHistorianData> aggregatedHistorianStream = historianStream
                // Q - can we parallelize here at all?
                // Yes, but we will need to rekey later, once we have all the data fields
            .keyBy(data -> data.getDateTime().toString())
            .process(new HistorianAggregationProcessor())
            .name("Historian DateTime Aggregation")
            .setParallelism(pipelineConfig.getParallelism());
        
        // Stage 2: Historian Evaluation/Transformations (independent processing)  
        DataStream<HistorianTransformations> transformedHistorianStream = aggregatedHistorianStream
            .keyBy(data -> data.extractMachineId() + "-" + data.extractBatchNumber())
            .process(new HistorianTransformationProcessor())
            .name("Stage 2: Historian MIN/MAX/AVG Transformations")
            .setParallelism(pipelineConfig.getParallelism());
        
        // Stage 3: Manufacturing Trigger + Join + REST API
        // Key both streams by a compatible key for joining
        DataStream<ManufacturingData> processedManufacturingStream = keyedManufacturingStream
            .map(processor.asMapFunction())
            .name("Manufacturing Data Processor");
        
        DataStream<HistorianTransformations> keyedHistorianTransformations = transformedHistorianStream
            .keyBy(data -> extractProcessOrderFromHistorian(data));
            
        // Manufacturing trigger retrieves historian aggregations
        DataStream<ManufacturingData> triggeredStream = processedManufacturingStream
            .connect(keyedHistorianTransformations)
            .process(new ManufacturingTriggeredProcessor())
            .name("Manufacturing Trigger with Historian Retrieval")
            .setParallelism(pipelineConfig.getParallelism());
        
        // HTTP API Integration with Historian Data Payload
        // The triggeredStream contains Manufacturing data that has been triggered by historian aggregations
        HttpApiAsyncFunction httpApiFunction = new HttpApiAsyncFunction(config);
        int timeout = (config.httpApi().timeoutSeconds() * (config.httpApi().maxRetries() + 1)) + 1;

        // Apply async HttpApi calls to triggered data (Manufacturing data enriched with historian context)
        SingleOutputStreamOperator<EnrichedManufacturingData> enrichedStream = AsyncDataStream.unorderedWait(
                triggeredStream,
                httpApiFunction,
                timeout,
                TimeUnit.SECONDS,
                config.httpApi().capacity()
        );
        enrichedStream.name("HTTP API with Historian Data")
                     .setParallelism(config.httpApi().parallelism());
        
        // Route successful and failed responses to different topics
        routeEnrichedData(enrichedStream);
        
        return enrichedStream;
    }
    
    /**
     * Routes enriched data to success or DLQ topics based on processing result.
     */
    private void routeEnrichedData(DataStream<EnrichedManufacturingData> enrichedStream) {
        // Filter successful responses and route to success topic
        DataStream<EnrichedManufacturingData> successStream = enrichedStream
            .filter(EnrichedManufacturingData::isProcessingSuccess)
            .name("Filter Successful Records");
        
        successStream
            .sinkTo(sinkFactory.createSuccessTopicSink())
            .name("Success Topic Sink")
            .setParallelism(2);
        
        // Filter failed responses and route to DLQ topic  
        DataStream<EnrichedManufacturingData> failedStream = enrichedStream
            .filter(data -> !data.isProcessingSuccess())
            .name("Filter Failed Records");
        
        failedStream
            .sinkTo(sinkFactory.createDlqTopicSink())
            .name("DLQ Topic Sink")
            .setParallelism(2);
        
        // Add debug logging
        successStream.print("SUCCESS").setParallelism(1);
        failedStream.print("FAILED").setParallelism(1);
    }
    
    /**
     * Extract process order key from historian transformations for keying.
     * uses machine ID as process order for joining.
     */
    private String extractProcessOrderFromHistorian(HistorianTransformations historianTransformations) {
        // For now, use machine ID as the key for joining with manufacturing data
        // In real implementation, this might use lookup tables or additional correlation logic
        return historianTransformations.getMachineId();
    }
}