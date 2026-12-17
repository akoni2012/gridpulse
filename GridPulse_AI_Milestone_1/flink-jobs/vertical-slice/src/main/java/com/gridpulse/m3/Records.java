package com.gridpulse.m3;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;

/** Flink POJOs: state and wire messages deliberately avoid external JSON serializers. */
public final class Records {
    private Records() {}
    public static final String PREFIX="energy.";
    public static final String METER=PREFIX+"meter.readings.raw.v1", FEEDER=PREFIX+"feeder.readings.raw.v1",
            EVENT=PREFIX+"meter.events.raw.v1", CLOCK=PREFIX+"clock.v1",
            VMETER=PREFIX+"meter.readings.validated.v1", VFEEDER=PREFIX+"feeder.readings.validated.v1",
            VEVENT=PREFIX+"meter.events.validated.v1", VCLOCK=PREFIX+"clock.validated.v1", DLQ=PREFIX+"deadletter.v1";
    public static class Wire implements Serializable {
        public String topic;
        public int partition;
        public long offset, timestamp;
        public byte[] key, value;
        public Wire() {}
        public Wire(String topic,int partition,long offset,long timestamp,byte[] key,byte[] value) {
            this.topic=topic;this.partition=partition;this.offset=offset;this.timestamp=timestamp;this.key=key;this.value=value;
        }
    }
    public static class Accepted implements Serializable {
        public Wire wire;
        public String run, sourceId, asset, identity, fingerprint, topic, payload, type, eventTime;
        public long revision;
        public Accepted() {}
        public String eventKey(){return run+"|"+sourceId;}
        public String assetKey(){return run+"|"+asset;}
    }
    public static class Out implements Serializable {
        public String topic,key,payload;
        public Out(){}
        public Out(String topic,String key,String payload){this.topic=topic;this.key=key;this.payload=payload;}
    }
    public static String hash(byte[] b) {
        try{return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(b));}
        catch(Exception ex){throw new IllegalStateException(ex);}
    }
    public static String hash(String s){return hash(s.getBytes(StandardCharsets.UTF_8));}
}
