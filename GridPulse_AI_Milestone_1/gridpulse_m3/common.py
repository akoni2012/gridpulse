from __future__ import annotations
import csv, hashlib, io, json, os, re, subprocess, time, uuid
from datetime import datetime, timezone
from pathlib import Path
from urllib.request import Request, urlopen
from dotenv import load_dotenv

ROOT=Path(__file__).resolve().parents[1]
load_dotenv(ROOT/".env")
RAW=("energy.meter.readings.raw.v1","energy.feeder.readings.raw.v1","energy.meter.events.raw.v1","energy.transformer.readings.raw.v1","energy.clock.v1","energy.asset.topology.v1","energy.consumption.profiles.v1")
METER,FEEDER,EVENT,TRANSFORMER,CLOCK,TOPOLOGY,PROFILES=RAW
CURATED=("energy.meter.readings.validated.v1","energy.feeder.readings.validated.v1","energy.meter.events.validated.v1","energy.clock.validated.v1")
VMETER,VFEEDER,VEVENT,VCLOCK=CURATED
DLQ="energy.deadletter.v1"
HOST_KAFKA=os.getenv("KAFKA_BOOTSTRAP_SERVERS") or "localhost:"+os.getenv("KAFKA_HOST_PORT","9092")
INTERNAL_KAFKA=os.getenv("M3_KAFKA_INTERNAL","kafka:29092")
FLINK="http://localhost:"+os.getenv("FLINK_HOST_PORT","8082")
def require(ok,msg):
    if not ok:raise RuntimeError(msg)
def packed(o):return json.dumps(o,sort_keys=True,separators=(",",":"),allow_nan=False)
def sha(o):return hashlib.sha256(o).hexdigest()
def read(path):return json.loads(Path(path).read_text())
def write(path,obj):
    p=Path(path);p.parent.mkdir(parents=True,exist_ok=True)
    tmp=p.with_name(p.name+"."+uuid.uuid4().hex+".tmp");tmp.write_text(json.dumps(obj,indent=2,allow_nan=False)+"\n");tmp.replace(p)
def now():return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00","Z")
def run_id(path):
    m=read(Path(path)/"manifest.json");r=m["run_id"]
    require(str(uuid.UUID(r))==r,"Invalid run ID")
    return r
def kafka_consumer(group,bootstrap=HOST_KAFKA,**kwargs):
    from confluent_kafka import Consumer
    return Consumer({"bootstrap.servers":bootstrap,"group.id":group,"enable.auto.commit":False,
        "enable.auto.offset.store":False,"auto.offset.reset":"earliest","isolation.level":"read_committed",
        "enable.partition.eof":True,**kwargs})
def scan(topics,timeout=300,bootstrap=HOST_KAFKA):
    """Finite read-committed offset snapshot; no commit or subscribed group mutation.
    Includes compacted gaps and partition EOF. Requires retained records."""
    from confluent_kafka import TopicPartition,KafkaError
    c=kafka_consumer("m3-snapshot-"+uuid.uuid4().hex,bootstrap);parts=[];ends={};done=set()
    try:
        md=c.list_topics(timeout=15)
        for topic in topics:
            require(topic in md.topics and md.topics[topic].error is None,"Missing topic "+topic)
            for part in md.topics[topic].partitions:
                tp=TopicPartition(topic,part);low,end=c.get_watermark_offsets(tp,timeout=10)
                if low<end:parts.append(TopicPartition(topic,part,low));ends[topic,part]=end
        if not parts:return
        c.assign(parts);deadline=time.monotonic()+timeout
        while len(done)<len(ends):
            require(time.monotonic()<deadline,"Kafka snapshot timed out")
            msg=c.poll(.5)
            if msg is None:continue
            key=(msg.topic(),msg.partition())
            if key not in ends or key in done:continue
            if msg.error():
                if msg.error().code()==KafkaError._PARTITION_EOF:
                    if msg.offset()>=ends[key]:done.add(key)
                    continue
                raise RuntimeError(str(msg.error()))
            if msg.offset()>=ends[key]:done.add(key);continue
            if msg.offset()+1>=ends[key]:done.add(key)
            yield msg
    finally:c.close()
def belongs(msg,run):
    if msg.key() and msg.key().startswith((run+"|").encode()):return True
    try:return json.loads(msg.value()).get("run_id")==run
    except (ValueError,TypeError,AttributeError):return False
def until(fn,description,timeout=180,interval=2):
    deadline=time.monotonic()+timeout;last=None
    while time.monotonic()<deadline:
        try:
            result=fn()
            if result:return result
        except (RuntimeError,OSError,ValueError,KeyError) as e:last=type(e).__name__
        time.sleep(interval)
    raise RuntimeError(f"Timed out: {description}; last error={last}")
def http(path):
    with urlopen(FLINK+path,timeout=10) as r:return json.load(r)
def dc(*args,timeout=180,check=True):
    r=subprocess.run(["docker","compose",*args],cwd=ROOT,text=True,capture_output=True,timeout=timeout)
    if check and r.returncode:
        # Avoid accidentally logging secret-bearing SQL or environment.
        raise RuntimeError(f"docker compose {args[0]} failed ({r.returncode}); see local service logs")
    return r
def jobs():return http("/jobs/overview")["jobs"]
def active(name):
    return next((j for j in jobs() if j["name"]==name and j["state"] not in {"CANCELED","FAILED","FINISHED"}),None)
def running(jid):return http("/jobs/"+jid)["state"]=="RUNNING"
def checkpoints(jid):return http("/jobs/"+jid+"/checkpoints")
def checkpoint(jid):
    x=checkpoints(jid).get("latest",{}).get("completed")
    return x if x and x.get("external_path") else None
def trino(sql):
    p=dc("exec","-T","trino","trino","--server","http://localhost:8080","--user","gridpulse","--output-format","CSV","--execute",sql,timeout=90)
    return list(csv.reader(io.StringIO(p.stdout)))
