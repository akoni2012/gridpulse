package com.gridpulse.m3;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.networknt.schema.*;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.charset.*;
import java.time.*;
import java.util.*;
import static com.gridpulse.m3.Records.*;

/** Strict contract and business validation. Reference state is immutable for a selected run. */
public final class Validation {
    public static final ObjectMapper JSON=new ObjectMapper()
        .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
        .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    public static class Rejected extends Exception {
        public Rejected(String code){super(code);}
    }
    private final String run;
    private final Instant start;
    private final Map<String,JsonNode> topology=new HashMap<>();
    private final Map<String,JsonSchema> schemas=new HashMap<>();
    private static final Map<String,String> INPUT=Map.of(METER,"meter_reading",FEEDER,"feeder_reading",EVENT,"meter_event",CLOCK,"clock_tick");
    private static final Map<String,String> TYPE=Map.of(METER,"METER_READING",FEEDER,"FEEDER_READING",EVENT,"METER_EVENT",CLOCK,"CLOCK_TICK");
    public Validation(String snapshot) throws Exception {
        JsonNode snap=JSON.readTree(snapshot);
        run=snap.path("run_id").asText();start=Instant.parse(snap.path("live_start").asText());
        check(validRun(run),"BAD_REFERENCE_RUN");
        check(snap.path("status").asText().equals("PASS"),"REFERENCE_NOT_VERIFIED");
        JsonSchemaFactory factory=JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V202012);
        for(String name:List.of("meter_reading","feeder_reading","meter_event","clock_tick","validated_meter_reading","validated_meter_event","deadletter","asset_topology")) {
            try(InputStream s=Validation.class.getResourceAsStream("/schemas/"+name+"_v1.schema.json")){
                if(s==null)throw new IllegalStateException("Missing schema "+name);
                schemas.put(name,factory.getSchema(s));
            }
        }
        for(JsonNode a:snap.path("topology")){
            schema("asset_topology",a);
            check(a.path("run_id").asText().equals(run),"BAD_REFERENCE_RUN");
            check(topology.put(a.path("asset_id").asText(),a)==null,"DUPLICATE_REFERENCE");
        }
        check(topology.size()==snap.path("topology_count").asInt() && !topology.isEmpty(),"INCOMPLETE_REFERENCE");
        for(JsonNode a:topology.values()){
            if(a.path("asset_type").asText().equals("METER")) {
                check(activeType(a.path("feeder_id").asText(),"FEEDER") && activeType(a.path("transformer_id").asText(),"TRANSFORMER") &&
                    activeType(a.path("city_id").asText(),"CITY") && Set.of("RESIDENTIAL","COMMERCIAL","INDUSTRIAL").contains(a.path("customer_type").asText()),"BAD_METER_REFERENCE");
            }
        }
    }
    private boolean activeType(String id,String type) {
        JsonNode a=topology.get(id);
        return a!=null && a.path("active").asBoolean() && a.path("asset_type").asText().equals(type);
    }
    public static String utf8(byte[] b) throws CharacterCodingException {
        if(b==null)return null;
        return StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT).onUnmappableCharacter(CodingErrorAction.REPORT).decode(ByteBuffer.wrap(b)).toString();
    }
    public static boolean validRun(String id) {
        try{return UUID.fromString(id).toString().equals(id);}catch(Exception e){return false;}
    }
    private static void check(boolean condition,String code) throws Rejected {if(!condition)throw new Rejected(code);}
    private void schema(String name,JsonNode r) throws Rejected {
        check(r!=null && r.isObject() && schemas.get(name).validate(r).isEmpty(),"SCHEMA_INVALID");
        Iterator<JsonNode> it=r.elements();
        while(it.hasNext()){JsonNode v=it.next();if(v.isNumber())check(Double.isFinite(v.asDouble()),"NONFINITE_NUMBER");}
    }
    private static Instant time(JsonNode r,String field)throws Rejected{
        try{String s=r.path(field).asText();check(s.endsWith("Z"),"INVALID_TIMESTAMP");return Instant.parse(s);}
        catch(DateTimeException ex){throw new Rejected("INVALID_TIMESTAMP");}
    }
    private static String string(JsonNode r,String name){return r.path(name).asText();}
    private static String safeKey(Wire w){try{return utf8(w.key);}catch(CharacterCodingException e){return null;}}
    /** Only attribute messages to this run if payload or key identifies it. Keyless/unattributable junk is separately archived. */
    public boolean belongs(Wire w) {
        String key=safeKey(w);
        if(key!=null && key.startsWith(run+"|"))return true;
        try{JsonNode j=JSON.readTree(utf8(w.value));return j!=null && run.equals(j.path("run_id").asText());}
        catch(Exception e){return false;}
    }
    public Accepted validate(Wire w) throws Rejected {
        check(INPUT.containsKey(w.topic),"WRONG_TOPIC");
        ObjectNode r;
        try{
            JsonNode j=JSON.readTree(utf8(w.value));
            check(j!=null && j.isObject(),"JSON_PARSE_ERROR");
            r=(ObjectNode)j;
        }catch(Rejected e){throw e;}catch(Exception e){throw new Rejected("JSON_PARSE_ERROR");}
        schema(INPUT.get(w.topic),r);
        check(run.equals(string(r,"run_id")),"RUN_MISMATCH");
        check(TYPE.get(w.topic).equals(string(r,"event_type")),"WRONG_EVENT_TYPE");
        check(r.path("revision").canConvertToLong() && r.path("revision").asLong()>=1,"INVALID_REVISION");
        Instant eventTime=time(r,"event_time");time(r,"ingestion_time");
        check(!eventTime.isBefore(start),"BEFORE_RUN_START");
        String id=string(r,"event_id");
        check(!id.contains("|") && id.length()<=256,"INVALID_EVENT_ID");
        String asset,identity,outTopic,kind=TYPE.get(w.topic);
        if(w.topic.equals(CLOCK)){
            asset=string(r,"target_id");
            check(string(r,"target_type").equals("METER"),"UNSUPPORTED_CLOCK_TARGET");
            check(activeType(asset,"METER"),"UNKNOWN_OR_INACTIVE_ASSET");
            check(time(r,"simulated_time").equals(eventTime) && eventTime.getEpochSecond()%60==0 && eventTime.getNano()==0,"INVALID_CLOCK");
            identity="CLOCK|"+eventTime;
            outTopic=VCLOCK;
        } else {
            asset=string(r,w.topic.equals(FEEDER)?"feeder_id":"meter_id");
            check(activeType(asset,w.topic.equals(FEEDER)?"FEEDER":"METER"),"UNKNOWN_OR_INACTIVE_ASSET");
            JsonNode a=topology.get(asset);
            if(w.topic.equals(METER)||w.topic.equals(FEEDER)){
                Instant begin=time(r,"interval_start");
                Instant end=time(r,"interval_end");
                check(begin.getEpochSecond()%1800==0 && begin.getNano()==0 && end.equals(begin.plusSeconds(1800)) && eventTime.equals(end),"MISALIGNED_INTERVAL");
                check(!begin.isBefore(start),"BEFORE_RUN_START");
                check(!string(r,"quality_status").equals("INVALID"),"INVALID_QUALITY");
                identity=kind+"|"+begin+"|"+end;
            } else {
                check(r.path("sequence_number").canConvertToLong(),"INVALID_SEQUENCE");
                identity=kind+"|"+eventTime+"|"+string(r,"event_kind")+"|"+r.path("sequence_number").asLong();
            }
            if(w.topic.equals(FEEDER)){
                check(r.path("topology_version").asLong()==a.path("topology_version").asLong(),"TOPOLOGY_VERSION_MISMATCH");
                outTopic=VFEEDER; // The M0 feeder schema is unchanged.
            } else {
                if(r.has("gateway_id"))check(r.path("gateway_id").equals(a.path("gateway_id")),"GATEWAY_MISMATCH");
                for(String field:List.of("city_id","feeder_id","transformer_id","topology_version","customer_type"))r.set(field,a.get(field));
                r.put("source_event_id",id);
                r.put("event_id",hash(run+"|validated|"+kind+"|"+id));
                r.put("event_type","VALIDATED_"+kind);
                outTopic=w.topic.equals(METER)?VMETER:VEVENT;
                schema(w.topic.equals(METER)?"validated_meter_reading":"validated_meter_event",r);
            }
        }
        check((run+"|"+asset).equals(safeKey(w)),"KEY_MISMATCH");
        Accepted e=new Accepted();e.wire=w;e.run=run;e.asset=asset;e.identity=identity;e.sourceId=id;
        e.revision=r.path("revision").asLong();e.fingerprint=hash(w.value);e.topic=outTopic;e.type=kind;
        e.eventTime=eventTime.toString();e.payload=r.toString();return e;
    }
    public Out dlq(Wire w,String reason) {
        // Base64 is always lossless, including invalid UTF-8; null tombstones have empty raw bytes.
        String id=hash(run+"|dlq|"+w.topic+"|"+w.partition+"|"+w.offset);
        String ts=Instant.ofEpochMilli(Math.max(0,w.timestamp)).toString();
        ObjectNode r=JSON.createObjectNode();
        r.put("run_id",run);r.put("event_id",id);r.put("schema_version",1);r.put("event_time",ts);
        r.put("ingestion_time",ts);r.put("revision",1);r.put("event_type","DEADLETTER");
        r.put("source_topic",w.topic);r.put("source_partition",w.partition);r.put("source_offset",w.offset);
        r.put("raw_payload",Base64.getEncoder().encodeToString(w.value==null?new byte[0]:w.value));
        r.put("payload_encoding","BASE64");r.put("reason",reason);
        return new Out(DLQ,run+"|"+id,r.toString());
    }
}
