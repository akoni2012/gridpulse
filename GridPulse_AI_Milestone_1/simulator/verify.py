from __future__ import annotations
from collections import Counter, defaultdict
from itertools import islice
from .common import *
from .topology import Network

def load_run(path):
    path=Path(path).resolve();m=read_json(path/"manifest.json")
    n=Network(read_lines(path/"reference/topology.jsonl"))
    require(n.counts()==m["topology_counts"],"Topology counts do not match manifest")
    return path,m,n
def verify_generated(path,full_schema=False):
    p,m,n=load_run(path);validator=Validator()
    for filename,digest in m["sha256"].items():
        require(sha256(p/filename)==digest,"Checksum mismatch: "+filename)
    for a in n.assets:validator.validate(a)
    profile_count=0
    for r in read_lines(p/"reference/profiles.jsonl.gz"):
        if full_schema or profile_count<32 or profile_count%10000==0:validator.validate(r)
        require(r["run_id"]==m["run_id"] and r["asset_id"] in n.by_id and r["effective_at"]==m["live_start"],"Invalid profile identity")
        profile_count+=1
    require(profile_count==m["profile_count"],"Profile count mismatch")
    meter_it=iter(read_lines(p/"history/meter_readings.jsonl.gz"));feeder_it=iter(read_lines(p/"history/feeder_readings.jsonl.gz"))
    transformer_it=iter(read_lines(p/"history/transformer_readings.jsonl.gz"))
    counts=Counter();first=utc(m["history_start"]);run=m["history_run_id"]
    for step in range(m["history_days"]*48):
        t=first+step*INTERVAL;end=iso(t+INTERVAL)
        meter_rows=list(islice(meter_it,len(n.meters)));feeder_rows=list(islice(feeder_it,len(n.feeders)));tr_rows=list(islice(transformer_it,len(n.transformers)))
        require(len(meter_rows)==len(n.meters) and len(feeder_rows)==len(n.feeders) and len(tr_rows)==len(n.transformers),"Incomplete historical interval")
        actual={}
        for r in meter_rows:
            if full_schema or counts["METER_READING"]<10 or counts["METER_READING"]%10000==0:validator.validate(r)
            require(r["run_id"]==run and r["interval_start"]==iso(t) and r["interval_end"]==end and r["event_time"]==end and r["sequence_number"]==step+1 and r["quality_status"]=="ACTUAL" and r["meter_id"] not in actual,"Invalid/duplicate historical reading")
            actual[r["meter_id"]]=r["import_kwh"]-r["export_kwh"];counts["METER_READING"]+=1
        require(set(actual)==set(a["asset_id"] for a in n.meters),"Historical meter population mismatch")
        for r in feeder_rows:
            if full_schema or step==0:validator.validate(r)
            exp=sum(actual[i] for i in n.feeder_meters[r["feeder_id"]])
            require(r["run_id"]==run and r["interval_start"]==iso(t) and r["event_time"]==end and abs(r["supplied_import_kwh"]*.94-exp)<1e-5,"Historical feeder balance mismatch")
            counts["FEEDER_READING"]+=1
        require({r["feeder_id"] for r in feeder_rows}==set(n.feeder_meters),"Feeder coverage mismatch")
        for r in tr_rows:
            if full_schema or step==0:validator.validate(r)
            require(r["run_id"]==run and r["event_time"]==end and r["transformer_id"] in n.transformer_meters,"Invalid transformer record")
            counts["TRANSFORMER_READING"]+=1
        require({r["transformer_id"] for r in tr_rows}==set(n.transformer_meters),"Transformer coverage mismatch")
    for it in (meter_it,feeder_it,transformer_it):require(next(it,None) is None,"Unexpected extra historical row")
    expected=m["history_counts"]
    require(all(counts[k]==v for k,v in expected.items()),"History count mismatch")
    result={"status":"PASS","test":"T01","run_id":m["run_id"],"topology":n.counts(),"history":expected,"profiles":profile_count,
            "checksums":"PASS","all_intervals_reconciled":True,"schema_validation":"all" if full_schema else "sampled history/profile + all topology"}
    atomic_json(p/"T01.json",result)
    print("PASS T01",packed(result))
    return result

def verify_kafka(path,bootstrap=None,timeout_seconds=300):
    """Read-only snapshot of assigned Kafka partitions; does not commit consumer offsets."""
    import time
    from dotenv import load_dotenv
    from confluent_kafka import Consumer,TopicPartition,KafkaError
    load_dotenv(ROOT/".env")
    p,m,n=load_run(path);summary=read_json(p/"run-summary.json")
    require(summary["mode"]=="kafka" and summary["status"]=="COMPLETE","Complete actual Kafka run required")
    bootstrap=bootstrap or os.getenv("KAFKA_BOOTSTRAP_SERVERS") or f"localhost:{os.getenv('KAFKA_HOST_PORT','9092')}"
    c=Consumer({"bootstrap.servers":bootstrap,"group.id":"m2-audit-"+uuid.uuid4().hex,"enable.auto.commit":False,
                "isolation.level":"read_committed","enable.partition.eof":True,"auto.offset.reset":"earliest"})
    validator=Validator();counts=Counter();seen={};ref_ids=defaultdict(set);dupes=0
    try:
        md=c.list_topics(timeout=10);parts=[];high={}
        for topic in summary["counts"]:
            require(topic in md.topics and md.topics[topic].error is None,"Missing topic "+topic)
            for k in md.topics[topic].partitions:
                tp=TopicPartition(topic,k);low,end=c.get_watermark_offsets(tp,timeout=10)
                if low<end:parts.append(TopicPartition(topic,k,low));high[topic,k]=end
        c.assign(parts);done=set();deadline=time.monotonic()+timeout_seconds
        while len(done)<len(high) and time.monotonic()<deadline:
            msg=c.poll(.5)
            if not msg:continue
            partition=(msg.topic(),msg.partition())
            if msg.error():
                if msg.error().code()==KafkaError._PARTITION_EOF:
                    if msg.offset()>=high.get(partition,0):done.add(partition)
                    continue
                raise RuntimeError(str(msg.error()))
            if msg.offset()>=high[partition]:done.add(partition);continue
            if msg.offset()+1>=high[partition]:done.add(partition)
            try:r=json.loads(msg.value())
            except (TypeError,ValueError):continue
            if not isinstance(r,dict) or r.get("run_id")!=m["run_id"]:continue
            validator.validate(r)
            require(TOPICS[r["event_type"]][0]==msg.topic() and msg.key()==key_of(r).encode(),"Wrong topic/key")
            # Each read-only audit keeps fingerprint state; intended for the bounded 1k demo, not full history.
            eid=r["event_id"];fingerprint=hashlib.sha256(msg.value()).digest()
            if eid in seen:
                require(seen[eid]==fingerprint,"Conflicting payload with same event ID")
                dupes+=1
            else:seen[eid]=fingerprint
            counts[msg.topic()]+=1
            if r["event_type"] in ("ASSET_TOPOLOGY","CONSUMPTION_PROFILE"):ref_ids[msg.topic()].add(eid)
        require(len(done)==len(high),"Kafka snapshot audit timed out; extend --timeout or use a smaller run")
        for topic,expected in summary["counts"].items():
            if topic in ("energy.asset.topology.v1","energy.consumption.profiles.v1"):
                require(len(ref_ids[topic])==expected,f"Reference unique count mismatch {topic}: {len(ref_ids[topic])} vs {expected}")
            else:require(counts[topic]==expected,f"Record count mismatch {topic}: {counts[topic]} vs {expected}")
        result={"test":"T02","status":"PASS","run_id":m["run_id"],"counts":dict(counts),"identical_duplicate_events":dupes,"all_run_records_schema_valid":True,"keys_verified":True}
        atomic_json(p/"T02-kafka.json",result);print("PASS T02",packed(result))
    finally:c.close()
