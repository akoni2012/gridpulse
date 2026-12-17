"""Deterministic end-to-end fixtures for T03/T04/T05/T14/T17 and initial T26.
Use only a fresh M2 run (100 meters, two history days recommended). No simulator live run."""
from collections import Counter
import base64
from datetime import timedelta
from .common import *
from simulator.common import envelope, iso, utc, key_of, packed as m2packed
from simulator.series import meter_reading,feeder_reading

def payload(row):return m2packed(row).encode()
def case(name,topic,row,key=None):
    if isinstance(row,bytes):body=row;expected=None
    else:body=payload(row);expected=row["event_id"]
    return {"name":name,"topic":topic,"key":key if key else (key_of(row) if not isinstance(row,bytes) else None),"payload_b64":base64.b64encode(body).decode(),"source_id":expected}
def cases(path):
    p=Path(path);m=read(p/"manifest.json");r=m["run_id"];start=utc(m["live_start"])
    t=start+timedelta(minutes=30);stamp=iso(t)
    meter="MTR-00001";quiet="MTR-00002";other="MTR-00003"
    original=meter_reading(r,meter,start,8.7,1,stamp)
    correction=meter_reading(r,meter,start,9.2,1,stamp,revision=2)
    event={**envelope(r,"METER_EVENT","fixture-loss",t,stamp),"meter_id":meter,"event_kind":"POWER_LOSS","sequence_number":2,"gateway_id":"GW-001","voltage_v":0}
    feeder=feeder_reading(r,"FDR-001",start,42,.06,stamp)
    def tick(mid,minute):
        a=start+timedelta(minutes=minute)
        return {**envelope(r,"CLOCK_TICK",mid,a,iso(a)),"simulated_time":iso(a),"target_type":"METER","target_id":mid}
    unknown=meter_reading(r,"MTR-NONEXISTENT",start,1,1,stamp)
    malformed=b'\xff\xfeinvalid-json'
    wrong_key=meter_reading(r,other,start,1,1,stamp)
    logical={**original,"event_id":sha((r+"logical-conflict").encode()),"import_kwh":7.0}
    schema_bad={**meter_reading(r,other,start,1.1,1,stamp),"event_id":sha((r+"bad-schema").encode()),"import_kwh":-1}
    mismatch={**meter_reading(r,other,start,1,1,stamp),"event_id":sha((r+"bad-interval").encode()),"interval_end":iso(start+timedelta(minutes=20))}
    first=[
        case("reading_r1",METER,original),case("identical_duplicate",METER,original),
        case("conflicting_event_id",METER,{**original,"import_kwh":88.0}),
        case("conflicting_identity_revision",METER,logical),
        case("unknown_meter",METER,unknown),case("malformed_utf8",METER,malformed,r+"|MTR-00001"),
        case("wrong_key",METER,wrong_key,r+"|MTR-00001"),
        case("negative_energy",METER,schema_bad),case("misaligned_interval",METER,mismatch),
        case("feeder",FEEDER,feeder),case("meter_event",EVENT,event),
        case("quiet_clock",CLOCK,tick(quiet,35)),case("primary_clock",CLOCK,tick(meter,39))]
    late=[case("correction_r2",METER,correction),case("quiet_final_clock",CLOCK,tick(quiet,60))]
    after=[case("restart_duplicate",METER,original),case("post_restart_new",METER,meter_reading(r,other,t,2.5,1,iso(t+timedelta(minutes=30))))]
    expected={"r1":original["event_id"],"r2":correction["event_id"],"event":event["event_id"],"feeder":feeder["event_id"],
        "new":after[-1]["source_id"],"meter":meter,"quiet_meter":quiet,"primary_clock":first[-1]["source_id"],
        "start":iso(start),"first_end":stamp,"final_time":iso(start+timedelta(minutes=60)),"day":stamp[:10]}
    return first,late,after,expected

def publish(cases_list):
    from confluent_kafka import Producer
    p=Producer({"bootstrap.servers":HOST_KAFKA,"enable.idempotence":True,"acks":"all","message.timeout.ms":30000})
    errors=[]
    for item in cases_list:
        def delivered(err,msg,entry=item):
            if err:errors.append(str(err))
            else:entry["partition"]=msg.partition();entry["offset"]=msg.offset()
        p.produce(item["topic"],key=item["key"].encode() if item["key"] else None,value=base64.b64decode(item["payload_b64"]),on_delivery=delivered)
        p.poll(0)
    require(p.flush(40)==0 and not errors,"Fixture publish failed; do not reuse this run")
    return cases_list

def output_rows(rid):
    rows={t:[] for t in CURATED+(DLQ,)}
    for msg in scan(CURATED+(DLQ,),timeout=120):
        if not belongs(msg,rid):continue
        r=json.loads(msg.value());require(r["run_id"]==rid,"Curated run mismatch")
        asset=r["event_id"] if msg.topic()==DLQ else r.get("meter_id",r.get("feeder_id",r.get("target_id")))
        require(msg.key()==(rid+"|"+asset).encode(),"Curated Kafka key mismatch")
        rows[msg.topic()].append(r)
    return rows
def fixture(path,phase):
    p=Path(path);rid=run_id(p);receipt=p/"m3/fixture.json";first,late,after,expected=cases(p)
    j=read(p/"m3/j01.json");require(running(j["job_id"]),"Start J01 first")
    if phase=="first":
        require(not receipt.exists(),"Fixture already started. Choose a fresh run")
        require(not any(belongs(x,rid) for x in scan((METER,FEEDER,EVENT,CLOCK),120)),"Fixture requires fresh run; do not run the simulator on it")
        write(receipt,{"status":"STARTING","run_id":rid,"expected":expected})
        published=publish(first)
        # Crucial late-data proof: the primary clock and r1 were actually committed before correction is published.
        def first_committed():
            rows=output_rows(rid)
            return (any(r["source_event_id"]==expected["r1"] for r in rows[VMETER]) and
                    any(r["event_id"]==expected["primary_clock"] for r in rows[VCLOCK]))
        until(first_committed,"r1 and explicit primary clock committed",timeout=180,interval=2)
        published+=publish(late)
        write(receipt,{"status":"BEFORE","run_id":rid,"expected":expected,"published":published})
        print("Fixture before-restart published, including correction after clock")
    elif phase=="after":
        f=read(receipt);require(f["status"]=="BEFORE","Run first fixture once")
        require((p/"m3/T26-restore.json").is_file() and read(p/"m3/T26-restore.json")["status"]=="PASS","Run validated TaskManager restart first")
        write(receipt,{**f,"status":"AFTER_STARTING"})
        f["published"]+=publish(after);f["status"]="AFTER";write(receipt,f)
        print("Post-restart exact duplicate and fresh reading published")
    else:raise RuntimeError("Invalid phase")

def check_kafka(rows,f):
    from jsonschema import Draft202012Validator,FormatChecker
    e=f["expected"]; after=f["status"]=="AFTER"
    for topic,schema in zip(CURATED+(DLQ,),("validated_meter_reading","feeder_reading","validated_meter_event","clock_tick","deadletter")):
        validator=Draft202012Validator(read(ROOT/"contracts/schemas"/(schema+"_v1.schema.json")),format_checker=FormatChecker())
        for r in rows[topic]:validator.validate(r)
    out=rows[VMETER]
    wanted={e["r1"],e["r2"]}|({e["new"]} if after else set())
    require(len(out)==len(wanted) and {r["source_event_id"] for r in out}==wanted,"Validated meter count/identity mismatch")
    r1=next(r for r in out if r["source_event_id"]==e["r1"])
    r2=next(r for r in out if r["source_event_id"]==e["r2"])
    require(r1["import_kwh"]==8.7 and r1["revision"]==1 and r2["import_kwh"]==9.2 and r2["revision"]==2,"Incorrect measurement revisions")
    require(r1["feeder_id"]=="FDR-001" and r1["transformer_id"]=="TR-001" and r1["city_id"]=="CITY-A","Topology enrichment failed")
    require(len(rows[VFEEDER])==1 and rows[VFEEDER][0]["event_id"]==e["feeder"],"Feeder output mismatch")
    require(len(rows[VEVENT])==1 and rows[VEVENT][0]["source_event_id"]==e["event"],"Meter event mismatch")
    ticks=rows[VCLOCK]
    require(len(ticks)==3 and any(t["target_id"]==e["quiet_meter"] and t["simulated_time"]==e["final_time"] for t in ticks),"No final explicit clock for quiet meter")
    reasons={"conflicting_event_id":"CONFLICTING_EVENT_ID","conflicting_identity_revision":"CONFLICTING_IDENTITY_REVISION",
        "unknown_meter":"UNKNOWN_OR_INACTIVE_ASSET","malformed_utf8":"JSON_PARSE_ERROR","wrong_key":"KEY_MISMATCH",
        "negative_energy":"SCHEMA_INVALID","misaligned_interval":"MISALIGNED_INTERVAL"}
    # Each source position has exactly one reason and byte-for-byte quarantine evidence.
    dlq=rows[DLQ];require(len(dlq)==len(reasons),"DLQ count mismatch")
    for c in f["published"]:
        if c["name"] not in reasons:continue
        found=[r for r in dlq if (r["source_topic"],r["source_partition"],r["source_offset"])==(c["topic"],c["partition"],c["offset"])]
        require(len(found)==1 and found[0]["reason"]==reasons[c["name"]] and found[0]["raw_payload"]==c["payload_b64"],"DLQ provenance/reason mismatch "+c["name"])
    return {"T03":"PASS","T04":"PASS","T05":"PASS","clock_progress":"PASS","validated_meter_count":len(out),"quarantined":len(dlq),
        "latest_event_id":r2["event_id"],"revision":2,"import_kwh":9.2}

def check_lake(f,kafka):
    rid=f["run_id"];e=f["expected"]
    # Canonical raw record count at each exact source position; compare bytes, including invalid UTF8.
    conditions=" OR ".join(f"(source_topic='{c['topic']}' AND source_partition={c['partition']} AND source_offset={c['offset']})" for c in f["published"])
    q="SELECT source_topic,source_partition,source_offset,to_hex(raw_payload) FROM iceberg.bronze.raw_events_canonical WHERE "+conditions
    raw={(t,int(part),int(off)):b.lower() for t,part,off,b in trino(q)}
    for c in f["published"]:
        require(raw.get((c["topic"],c["partition"],c["offset"]))==base64.b64decode(c["payload_b64"]).hex(),"Bronze missing or altered "+c["name"])
    q=f"SELECT event_id, revision, import_kwh FROM iceberg.silver.meter_readings_canonical WHERE run_id='{rid}' AND meter_id='{e['meter']}'"
    v=trino(q)
    require(len(v)==1 and v[0][0]==kafka["latest_event_id"] and int(v[0][1])==2 and float(v[0][2])==9.2,"Silver canonical revision missing")
    q=f"SELECT count(*) FROM iceberg.silver.validated_meter_readings WHERE run_id='{rid}'"
    require(int(trino(q)[0][0])==kafka["validated_meter_count"],"Silver count mismatch")
    q=f"SELECT count(*) FROM iceberg.silver.validated_clock_ticks WHERE run_id='{rid}'"
    require(int(trino(q)[0][0])==3,"Archive clock count mismatch")
    return {"T17":"PASS","bronze_source_positions":len(f["published"]),"latest_event_id":kafka["latest_event_id"]}

def check_astra(f,kafka):
    from .astra import Astra
    a=Astra();e=f["expected"];rid=f["run_id"]
    asset=a.asset(rid,e["meter"]);require(asset and asset["feeder_id"]=="FDR-001","Astra asset lookup failed")
    latest=a.latest(rid,e["meter"],e["day"])
    require(latest and latest["event_id"]==kafka["latest_event_id"] and latest["revision"]==2 and latest["import_kwh"]==9.2,"Astra latest projection mismatch")
    return {"T14":"PASS","latest_event_id":latest["event_id"],"revision":latest["revision"],"interval_end":latest["interval_end"]}

def verify(path,skip_astra=False):
    p=Path(path);f=read(p/"m3/fixture.json");require(f["status"] in {"BEFORE","AFTER"},"Complete fixture first")
    kafka=until(lambda:check_kafka(output_rows(f["run_id"]),f),"Kafka fixture assertions",timeout=240)
    print("PASS T03 T04 T05 and explicit quiet-meter clock",kafka)
    lake=until(lambda:check_lake(f,kafka),"Iceberg/Trino rows",timeout=300)
    print("PASS T17",lake)
    astra={"T14":"SKIPPED"} if skip_astra else until(lambda:check_astra(f,kafka),"Astra same measurement",timeout=240)
    if not skip_astra:print("PASS T14",astra)
    restored=read(p/"m3/T26-restore.json") if (p/"m3/T26-restore.json").is_file() else None
    t26="PASS" if f["status"]=="AFTER" and restored and restored["status"]=="PASS" else "PENDING"
    evidence={"status":"PASS" if t26=="PASS" and not skip_astra else "PARTIAL","phase":f["status"],"run_id":f["run_id"],
       "kafka":kafka,"iceberg":lake,"astra":astra,"T26":t26,"checked_at":now()}
    write(p/("m3/acceptance-"+f["status"].lower()+".json"),evidence)
    print("M3 acceptance:",evidence["status"],"T26:",t26)
    return evidence

def restart_taskmanager(path):
    from .deploy import ARCHIVE_STATE
    p=Path(path);before=read(p/"m3/acceptance-before.json")
    require(before["kafka"]["T04"]=="PASS" and before["iceberg"]["T17"]=="PASS","Verify before restart")
    j01=read(p/"m3/j01.json");j08=read(ARCHIVE_STATE);ids={j01["job_id"],j08["job_id"]}
    live=[j for j in jobs() if j["state"] not in {"CANCELED","FAILED","FINISHED"}]
    require({j["jid"] for j in live}==ids and all(j["state"]=="RUNNING" for j in live),"Refuse TaskManager restart: non-M3 jobs or non-running jobs")
    before_ck={j:until(lambda:checkpoint(j),"completed checkpoint") for j in ids}
    require(all(x["external_path"].startswith(("s3://","s3a://")) for x in before_ck.values()),"Expected M1 durable object-store checkpoints before restart")
    dc("restart","flink-taskmanager",timeout=90)
    after={}
    for jid in ids:
        def restored():
            r=checkpoints(jid).get("latest",{}).get("restored")
            return r if r and r["id"]>=before_ck[jid]["id"] and running(jid) else None
        after[jid]=until(restored,"checkpoint restore and running",timeout=240)
    write(p/"m3/T26-restore.json",{"status":"PASS","before":before_ck,"restored":after,"checked_at":now()})
    print("Checkpoint restoration confirmed. Now publish after fixture and verify canonical rows.")
