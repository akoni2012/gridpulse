package com.gridpulse.smoke;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
/** Infrastructure probe only: messages isolated by invocation ID. */
public class KafkaSmokeJob {
    public static void main(String[] args) throws Exception {
        if (args.length != 1 || !args[0].matches("[a-f0-9]{32}"))
            throw new IllegalArgumentException("Expected 32-character hex smoke run ID");
        String id = args[0];
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.enableCheckpointing(5000);
        KafkaSource<String> source = KafkaSource.<String>builder()
            .setBootstrapServers("kafka:29092").setTopics("gridpulse.smoke.in.v1")
            .setGroupId("m1-smoke-" + id)
            .setStartingOffsets(OffsetsInitializer.earliest())
            .setProperty("isolation.level", "read_committed")
            .setValueOnlyDeserializer(new SimpleStringSchema()).build();
        KafkaSink<String> sink = KafkaSink.<String>builder()
            .setBootstrapServers("kafka:29092")
            .setRecordSerializer(KafkaRecordSerializationSchema.<String>builder()
                .setTopic("gridpulse.smoke.out.v1")
                .setValueSerializationSchema(new SimpleStringSchema()).build())
            .setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
            .setTransactionalIdPrefix("m1-" + id + "-")
            .setProperty("transaction.timeout.ms", "600000").build();
        env.fromSource(source, WatermarkStrategy.noWatermarks(), "smoke-kafka-source")
            .uid("smoke-source").filter(s -> s.startsWith(id + ":"))
            .uid("smoke-filter").sinkTo(sink).uid("smoke-sink");
        env.execute("m1-kafka-" + id);
    }
}
