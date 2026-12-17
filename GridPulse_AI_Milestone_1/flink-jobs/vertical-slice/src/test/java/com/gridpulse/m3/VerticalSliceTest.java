package com.gridpulse.m3;
import org.junit.jupiter.api.Test;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;
import static com.gridpulse.m3.Records.*;

public class VerticalSliceTest {
    String resource(String name)throws Exception{
        try(var in=getClass().getResourceAsStream("/"+name)){return new String(in.readAllBytes(),StandardCharsets.UTF_8);}
    }
    String snap()throws Exception{return resource("reference-snapshot.json");}
    ObjectNode meter()throws Exception{return (ObjectNode)Validation.JSON.readTree(resource("meter.json"));}
    Wire wire(String topic,ObjectNode r,String asset,long offset){
        return new Wire(topic,0,offset,1765879200000L,(r.path("run_id").asText()+"|"+asset).getBytes(StandardCharsets.UTF_8),r.toString().getBytes(StandardCharsets.UTF_8));
    }
    Accepted reading(Validation v,int revision,String id,double kwh,long offset)throws Exception{
        ObjectNode r=meter();r.put("revision",revision);r.put("event_id",id);r.put("import_kwh",kwh);
        return v.validate(wire(METER,r,r.path("meter_id").asText(),offset));
    }
    Accepted tick(Validation v,String meter,String t,long offset)throws Exception{
        ObjectNode r=Validation.JSON.createObjectNode();
        r.put("run_id",meter().path("run_id").asText());r.put("event_id",hash(meter+t));r.put("schema_version",1);
        r.put("event_type","CLOCK_TICK");r.put("revision",1);r.put("event_time",t);r.put("ingestion_time",t);
        r.put("simulated_time",t);r.put("target_id",meter);r.put("target_type","METER");
        return v.validate(wire(CLOCK,r,meter,offset));
    }
    @Test void validatesAndEnriches()throws Exception{
        Validation v=new Validation(snap());var r=meter();String id=r.path("event_id").asText();
        var a=v.validate(wire(METER,r,"MTR-00001",0));
        var j=Validation.JSON.readTree(a.payload);
        assertEquals(VMETER,a.topic);assertEquals(id,j.path("source_event_id").asText());assertNotEquals(id,j.path("event_id").asText());
        assertEquals("FDR-001",j.path("feeder_id").asText());assertEquals("TR-001",j.path("transformer_id").asText());assertEquals(8.7,j.path("import_kwh").asDouble());
    }
    @Test void rejectsBadInputsWithLosslessQuarantine()throws Exception{
        var v=new Validation(snap());var r=meter();
        Wire w=wire(METER,r,"MTR-00002",2);
        assertEquals("KEY_MISMATCH",assertThrows(Validation.Rejected.class,()->v.validate(w)).getMessage());
        r.put("meter_id","NO-SUCH-METER");
        assertEquals("UNKNOWN_OR_INACTIVE_ASSET",assertThrows(Validation.Rejected.class,()->v.validate(wire(METER,r,"NO-SUCH-METER",3))).getMessage());
        var bad=meter();bad.put("import_kwh",-1);
        assertEquals("SCHEMA_INVALID",assertThrows(Validation.Rejected.class,()->v.validate(wire(METER,bad,"MTR-00001",4))).getMessage());
        var misaligned=meter();misaligned.put("interval_end","2026-12-16T10:20:00Z");
        assertEquals("MISALIGNED_INTERVAL",assertThrows(Validation.Rejected.class,()->v.validate(wire(METER,misaligned,"MTR-00001",5))).getMessage());
        w.value=new byte[]{(byte)0xff,(byte)0xfe,0x21};
        assertEquals("JSON_PARSE_ERROR",assertThrows(Validation.Rejected.class,()->v.validate(w)).getMessage());
        var dlq=Validation.JSON.readTree(v.dlq(w,"JSON_PARSE_ERROR").payload);
        assertArrayEquals(w.value,java.util.Base64.getDecoder().decode(dlq.path("raw_payload").asText()));
        assertEquals(w.offset,dlq.path("source_offset").asLong());
    }
    @Test void rejectsMalformedReference()throws Exception{
        ObjectNode s=(ObjectNode)Validation.JSON.readTree(snap());s.put("topology_count",12345);
        assertThrows(Validation.Rejected.class,()->new Validation(s.toString()));
    }
    private KeyedOneInputStreamOperatorTestHarness<String,Accepted,Accepted> ids(String s)throws Exception{
        return new KeyedOneInputStreamOperatorTestHarness<>(new KeyedProcessOperator<>(new VerticalSliceJob.IdDedup(s)),Accepted::eventKey,Types.STRING);
    }
    private KeyedOneInputStreamOperatorTestHarness<String,Accepted,Out> assets(String s)throws Exception{
        return new KeyedOneInputStreamOperatorTestHarness<>(new KeyedProcessOperator<>(new VerticalSliceJob.AssetState(s)),Accepted::assetKey,Types.STRING);
    }
    @Test void exactDuplicateConflictAndRestoredDedup()throws Exception{
        String s=snap();Validation v=new Validation(s);Accepted a=reading(v,1,"stable-id",8.7,1);
        OperatorSubtaskState checkpoint;
        try(var h=ids(s)){
            h.open();
            h.processElement(new StreamRecord<>(a));
            h.processElement(new StreamRecord<>(reading(v,1,"stable-id",8.7,2)));
            h.processElement(new StreamRecord<>(reading(v,1,"stable-id",88,3)));
            assertEquals(1,h.extractOutputValues().size());
            assertEquals("CONFLICTING_EVENT_ID",Validation.JSON.readTree(h.getSideOutput(VerticalSliceJob.REJECTED).peek().getValue().payload).path("reason").asText());
            checkpoint=h.snapshot(1,1);
        }
        try(var h=ids(s)){
            h.initializeState(checkpoint);h.open();
            h.processElement(new StreamRecord<>(reading(v,1,"stable-id",8.7,4)));
            assertEquals(0,h.extractOutputValues().size());
            h.processElement(new StreamRecord<>(reading(v,2,"revision-two",9.2,5)));
            assertEquals(1,h.extractOutputValues().size());
        }
    }
    @Test void clockQuietKeyLateCorrectionAndRestoredRevision()throws Exception{
        String s=snap();Validation v=new Validation(s);
        OperatorSubtaskState ck;
        try(var h=assets(s)){
            h.open();
            h.processElement(new StreamRecord<>(reading(v,1,"r1",8.7,1)));
            h.processElement(new StreamRecord<>(tick(v,"MTR-00001","2026-12-16T10:39:00Z",2)));
            h.processElement(new StreamRecord<>(tick(v,"MTR-00002","2026-12-16T10:35:00Z",3)));
            h.setProcessingTime(2000); // no wall time generated progress
            assertEquals(3,h.extractOutputValues().size());
            h.processElement(new StreamRecord<>(reading(v,2,"r2",9.2,4)));
            h.processElement(new StreamRecord<>(reading(v,2,"r2-conflict",91,5)));
            h.processElement(new StreamRecord<>(tick(v,"MTR-00002","2026-12-16T11:00:00Z",6)));
            assertEquals(5,h.extractOutputValues().size());
            assertEquals("CONFLICTING_IDENTITY_REVISION",Validation.JSON.readTree(h.getSideOutput(VerticalSliceJob.REJECTED).peek().getValue().payload).path("reason").asText());
            ck=h.snapshot(2,2);
        }
        try(var h=assets(s)){
            h.initializeState(ck);h.open();
            h.processElement(new StreamRecord<>(reading(v,1,"stale",1,7)));
            h.processElement(new StreamRecord<>(tick(v,"MTR-00002","2026-12-16T10:59:00Z",8)));
            assertEquals(0,h.extractOutputValues().size());
            var reasons=h.getSideOutput(VerticalSliceJob.REJECTED).stream().map(x->{
                try{return Validation.JSON.readTree(x.getValue().payload).path("reason").asText();}
                catch(Exception e){throw new IllegalStateException(e);}
            }).toList();
            assertEquals(List.of("STALE_REVISION","CLOCK_REGRESSION"),reasons);
        }
    }
}
