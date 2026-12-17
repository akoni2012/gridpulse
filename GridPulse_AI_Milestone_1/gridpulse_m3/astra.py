"""Bounded, run-scoped projection of validated readings. Manual offset commits."""
from collections import Counter
from urllib.parse import urlparse
from urllib.error import HTTPError, URLError
from .common import *
from simulator.astra_seed import SCHEMAS
from jsonschema import Draft202012Validator, FormatChecker

METER_TABLE="meter_state_versions"
COLS={"run_id":"text","meter_id":"text","day":"text","interval_end":"timestamp","revision":"bigint","event_id":"text",
      "import_kwh":"double","export_kwh":"double","voltage_v":"double","quality_status":"text"}
PK=["run_id","meter_id","day"];CK={"interval_end":-1,"revision":-1}
VALIDATOR=None
def validate_meter(row):
    global VALIDATOR
    if VALIDATOR is None:
        s=read(ROOT/"contracts/schemas/validated_meter_reading_v1.schema.json")
        VALIDATOR=Draft202012Validator(s,format_checker=FormatChecker())
    VALIDATOR.validate(row)

def meter_row(r):
    validate_meter(r)
    out={k:r[k] for k in COLS if k in r}
    out["day"]=r["interval_end"][:10]
    return out

class Astra:
    def __init__(self,allow_write=False):
        endpoint=os.getenv("ASTRA_DB_API_ENDPOINT","").rstrip("/")
        u=urlparse(endpoint);token=os.getenv("ASTRA_DB_APPLICATION_TOKEN","");ks=os.getenv("ASTRA_DB_KEYSPACE","gridpulse")
        require(u.scheme=="https" and u.netloc and not u.path and not u.query and not u.fragment and not u.username and token and re.fullmatch(r"[A-Za-z0-9_]+",ks),"Configure the existing sandbox .env")
        if allow_write:require(os.getenv("ASTRA_M3_ALLOW_WRITES","").lower()=="yes","Set ASTRA_M3_ALLOW_WRITES=yes explicitly for your demo sandbox")
        self.base=endpoint+"/api/json/v1/"+ks;self.token=token;self.allow_write=allow_write
    def api(self,command,table=None):
        op=next(iter(command))
        require(op in {"listTables","find","findOne"} or self.allow_write,"Read-only Astra client")
        # No remote body or tokens in logs. Repeat only deterministic immutable writes.
        for attempt in range(3):
            try:
                req=Request(self.base+("/"+table if table else ""),data=packed(command).encode(),headers={"Content-Type":"application/json","Token":self.token},method="POST")
                with urlopen(req,timeout=25) as response:r=json.load(response)
                errors=r.get("errors",[])
                require(not errors,f"Astra rejected {op}; check schema, permissions or quota")
                return r
            except HTTPError as e:
                if e.code not in (408,429,500,502,503,504) or attempt==2:raise RuntimeError(f"Astra {op} HTTP {e.code}") from None
            except (URLError,TimeoutError,OSError) as e:
                if attempt==2:raise RuntimeError(f"Astra {op} transport failure") from None
            time.sleep(2**attempt)
    def ensure(self,table,columns,pk,ck):
        names=self.api({"listTables":{"options":{"explain":False}}})["status"]["tables"]
        if table not in names:
            self.api({"createTable":{"name":table,"definition":{"columns":columns,"primaryKey":{"partitionBy":pk,**({"partitionSort":ck} if ck else {})}}}})
    def insert(self,table,rows):
        if not rows:return
        r=self.api({"insertMany":{"documents":rows}},table)
        require(len(r["status"]["insertedIds"])==len(rows),"Astra incomplete batch; offsets not committed")
    def latest(self,run,meter,day):
        r=self.api({"find":{"filter":{"run_id":run,"meter_id":meter,"day":day},"sort":{"interval_end":-1,"revision":-1},"options":{"limit":1}}},METER_TABLE)
        rows=r["data"]["documents"]
        return rows[0] if rows else None
    def asset(self,run,asset):
        return self.api({"findOne":{"filter":{"run_id":run,"asset_id":asset}}},"asset_metadata")["data"]["document"]

def seed(path,client):
    p=Path(path);snap=read(p/"m3/reference-snapshot.json");rid=run_id(p)
    require(snap["status"]=="PASS" and snap["run_id"]==rid,"Run bootstrap first")
    client.ensure("asset_metadata",*SCHEMAS["asset_metadata"])
    client.ensure(METER_TABLE,COLS,PK,CK)
    batch=[];n=0
    # Use the verified, immutable topology snapshot, not a modified local file.
    for r in snap["topology"]:
        row={k:r[k] for k in SCHEMAS["asset_metadata"][0] if k in r and r[k] is not None}
        row["metadata_json"]=packed({k:r[k] for k in ("gateway_id","customer_type","rated_kva") if k in r})
        batch.append(row)
        if len(batch)==50:client.insert("asset_metadata",batch);n+=len(batch);batch=[]
    client.insert("asset_metadata",batch);n+=len(batch)
    require(client.asset(rid,"CITY-A")["asset_id"]=="CITY-A","Reference readback failed")
    print("Astra asset rows seeded:",n)

def process_batch(messages,run,client,consumer,max_remaining):
    """Never advance any consumed offset if projection fails. One poll batch, per-partition contiguous offset commits."""
    from confluent_kafka import TopicPartition
    rows=[];offsets={}
    for msg in messages:
        if msg.error():raise RuntimeError(str(msg.error()))
        if belongs(msg,run):
            raw=json.loads(msg.value());require(raw["run_id"]==run,"Run mismatch in validated stream")
            require(msg.key()==(run+"|"+raw["meter_id"]).encode(),"Invalid validated Kafka key")
            rows.append(meter_row(raw))
        k=(msg.topic(),msg.partition())
        offsets[k]=max(offsets.get(k,0),msg.offset()+1)
    require(len(rows)<=max_remaining,"Configured writer row budget reached; no offsets committed for this batch")
    # Partial/ambiguous write -> replay same primary keys on restart. Do not commit on error.
    unique={}
    for row in rows:
        key=tuple(row[k] for k in PK+list(CK))
        require(key not in unique or unique[key]==row,"Conflicting immutable Astra primary key within batch")
        unique[key]=row
    client.insert(METER_TABLE,list(unique.values()))
    result=consumer.commit(offsets=[TopicPartition(t,p,o) for (t,p),o in offsets.items()],asynchronous=False)
    require(result is not None and all(x.error is None for x in result),"Kafka offset commit failed; replay is safe")
    return len(rows)

def writer(path,idle_exit=0,max_rows=20000):
    rid=run_id(path);client=Astra(allow_write=True);seed(path,client)
    # One process per run; group offsets survive restart. No offset deletion/reset.
    group="m3-astra-"+rid
    c=kafka_consumer(group,**{"enable.partition.eof":False,"max.poll.interval.ms":300000})
    total=0;last=time.monotonic();state="RUNNING"
    c.subscribe([VMETER])
    try:
        while True:
            batch=c.consume(num_messages=50,timeout=1)
            if batch:
                total+=process_batch(batch,rid,client,c,max_rows-total);last=time.monotonic()
                if total and total%500==0: print("Astra acknowledged+committed meter rows:",total,flush=True)
                write(Path(path)/"m3/writer-status.json",{"status":"RUNNING","run_id":rid,"group":group,"rows_this_process":total,"updated_at":now()})
            elif idle_exit and time.monotonic()-last>=idle_exit:
                state="IDLE_EXIT";break
    except KeyboardInterrupt:state="STOPPED"
    except BaseException:state="FAILED";raise
    finally:
        c.close();write(Path(path)/"m3/writer-status.json",{"status":state,"run_id":rid,"group":group,"rows_this_process":total,"updated_at":now()})
    print("Astra writer",state,"rows acknowledged+committed:",total)
