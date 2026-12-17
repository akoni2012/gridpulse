package com.gridpulse.m3;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.state.*;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.util.*;
import org.apache.flink.kafka.shaded.org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.flink.kafka.shaded.org.apache.kafka.clients.producer.ProducerRecord;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Instant;
import static com.gridpulse.m3.Records.*;

public class VerticalSliceJob {
    static final OutputTag<Out> REJECTED=new OutputTag<Out>("rejected"){};
    static final StateTtlConfig TTL=StateTtlConfig.newBuilder(Time.hours(24))
        .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
        .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired).build();
    public static class Deserializer implements KafkaRecordDeserializationSchema<Wire>{
        @Override public void deserialize(ConsumerRecord<byte[],byte[]> r,Collector<Wire> c){
            c.collect(new Wire(r.topic(),r.partition(),r.offset(),r.timestamp(),r.key(),r.value()));
        }
        @Override public TypeInformation<Wire> getProducedType(){return TypeInformation.of(Wire.class);}
    }
    public static class Serializer implements KafkaRecordSerializationSchema<Out>{
        @Override public ProducerRecord<byte[],byte[]> serialize(Out o,KafkaSinkContext ctx,Long ts){
            return new ProducerRecord<>(o.topic,o.key.getBytes(StandardCharsets.UTF_8),o.payload.getBytes(StandardCharsets.UTF_8));
        }
    }
    public static class Validate extends ProcessFunction<Wire,Accepted>{
        private final String snapshot;
        private transient Validation v;
        public Validate(String snapshot){this.snapshot=snapshot;}
        @Override public void open(Configuration p)throws Exception{v=new Validation(snapshot);}
        @Override public void processElement(Wire w,Context ctx,Collector<Accepted> out)throws Exception{
            if(!v.belongs(w)){getRuntimeContext().getMetricGroup().counter("other_run").inc();return;}
            try{out.collect(v.validate(w));}
            catch(Validation.Rejected e){ctx.output(REJECTED,v.dlq(w,e.getMessage()));getRuntimeContext().getMetricGroup().counter("validation_rejected").inc();}
        }
    }
    public static class IdDedup extends KeyedProcessFunction<String,Accepted,Accepted>{
        private final String snapshot;
        private transient Validation v;
        private transient ValueState<String> seen;
        public IdDedup(String snapshot){this.snapshot=snapshot;}
        @Override public void open(Configuration p)throws Exception{
            v=new Validation(snapshot);
            ValueStateDescriptor<String> d=new ValueStateDescriptor<>("immutable-fingerprint",String.class);d.enableTimeToLive(TTL);seen=getRuntimeContext().getState(d);
        }
        @Override public void processElement(Accepted e,Context ctx,Collector<Accepted> out)throws Exception{
            String old=seen.value();
            if(old==null){seen.update(e.fingerprint);out.collect(e);}
            else if(old.equals(e.fingerprint)){getRuntimeContext().getMetricGroup().counter("identical_duplicates").inc();}
            else{ctx.output(REJECTED,v.dlq(e.wire,"CONFLICTING_EVENT_ID"));getRuntimeContext().getMetricGroup().counter("id_conflicts").inc();}
        }
    }
    /** All readings, device events and clock ticks for a meter route to the same keyed operator.
      * Clock is an explicit state update, NOT a watermark. Never discard readings based on clock alone. */
    public static class AssetState extends KeyedProcessFunction<String,Accepted,Out>{
        private final String snapshot;
        private transient Validation v;
        private transient MapState<String,Long> revisions;
        private transient ValueState<Long> clock;
        public AssetState(String snapshot){this.snapshot=snapshot;}
        @Override public void open(Configuration p)throws Exception{
            v=new Validation(snapshot);
            MapStateDescriptor<String,Long> d=new MapStateDescriptor<>("max-identity-revision",String.class,Long.class);d.enableTimeToLive(TTL);
            revisions=getRuntimeContext().getMapState(d);
            ValueStateDescriptor<Long> c=new ValueStateDescriptor<>("meter-clock-millis",Long.class);c.enableTimeToLive(TTL);clock=getRuntimeContext().getState(c);
        }
        @Override public void processElement(Accepted e,Context ctx,Collector<Out> out)throws Exception{
            if(e.type.equals("CLOCK_TICK")){
                long t=Instant.parse(e.eventTime).toEpochMilli();Long last=clock.value();
                if(last!=null && t<last){ctx.output(REJECTED,v.dlq(e.wire,"CLOCK_REGRESSION"));return;}
                if(last!=null && t==last)return;
                clock.update(t);
                getRuntimeContext().getMetricGroup().counter("clock_progress").inc();
            }else{
                Long old=revisions.get(e.identity);
                if(old!=null && e.revision<=old){
                    ctx.output(REJECTED,v.dlq(e.wire,e.revision==old?"CONFLICTING_IDENTITY_REVISION":"STALE_REVISION"));return;
                }
                revisions.put(e.identity,e.revision);
                // Timestamp may precede a seen clock tick. M4 owns lateness/correction policy.
                Long t=clock.value();
                if(t!=null && Instant.parse(e.eventTime).toEpochMilli()<t)getRuntimeContext().getMetricGroup().counter("behind_clock_accepted").inc();
            }
            out.collect(new Out(e.topic,e.assetKey(),e.payload));
        }
    }
    public static void main(String[] args)throws Exception{
        if(args.length!=3)throw new IllegalArgumentException("Usage: snapshot.json internal-kafka-bootstrap deployment-id");
        String snap=Files.readString(Path.of(args[0]));
        new Validation(snap); // eager validation in client, before submission
        String run=Validation.JSON.readTree(snap).path("run_id").asText(), deployment=args[2];
        if(!deployment.matches("[a-z0-9-]{1,40}"))throw new IllegalArgumentException("Invalid deployment ID");
        String id="m3-j01-"+run+"-"+deployment;
        var env=StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.enableCheckpointing(5000,CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setCheckpointTimeout(120000);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(1000);
        env.getCheckpointConfig().setMaxConcurrentCheckpoints(1);
        KafkaSource<Wire> src=KafkaSource.<Wire>builder().setBootstrapServers(args[1])
            .setTopics(METER,FEEDER,EVENT,CLOCK).setGroupId(id)
            .setStartingOffsets(OffsetsInitializer.earliest()).setProperty("isolation.level","read_committed")
            .setDeserializer(new Deserializer()).build();
        SingleOutputStreamOperator<Accepted> valid=env.fromSource(src,WatermarkStrategy.noWatermarks(),"raw Kafka records").uid("m3-raw-source")
            .process(new Validate(snap)).name("contract + topology validation").uid("m3-validate");
        SingleOutputStreamOperator<Accepted> dedup=valid.keyBy(Accepted::eventKey).process(new IdDedup(snap)).name("immutable event ID dedup").uid("m3-id-dedup");
        SingleOutputStreamOperator<Out> curated=dedup.keyBy(Accepted::assetKey).process(new AssetState(snap)).name("semantic revision + explicit clock routing").uid("m3-asset-state");
        var outputs=curated.union(valid.getSideOutput(REJECTED),dedup.getSideOutput(REJECTED),curated.getSideOutput(REJECTED));
        KafkaSink<Out> sink=KafkaSink.<Out>builder().setBootstrapServers(args[1]).setRecordSerializer(new Serializer())
            .setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE).setTransactionalIdPrefix(id+"-")
            .setProperty("transaction.timeout.ms","600000").build();
        outputs.sinkTo(sink).name("transactional validated + quarantine + clock").uid("m3-kafka-sink");
        env.execute(id);
    }
}
