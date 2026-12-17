from __future__ import annotations
import gzip
import hashlib
import io
import json
import math
import os
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from contextlib import contextmanager

UTC = timezone.utc
INTERVAL = timedelta(minutes=30)
ROOT = Path(__file__).resolve().parents[1]
NAMESPACE = uuid.UUID("d90fe50e-9b81-4c66-a9bc-d702b6d78dbf")
TOPICS = {
    "ASSET_TOPOLOGY": ("energy.asset.topology.v1", "asset_topology"),
    "CONSUMPTION_PROFILE": ("energy.consumption.profiles.v1", "consumption_profile"),
    "METER_READING": ("energy.meter.readings.raw.v1", "meter_reading"),
    "FEEDER_READING": ("energy.feeder.readings.raw.v1", "feeder_reading"),
    "TRANSFORMER_READING": ("energy.transformer.readings.raw.v1", "transformer_reading"),
    "METER_EVENT": ("energy.meter.events.raw.v1", "meter_event"),
    "CLOCK_TICK": ("energy.clock.v1", "clock_tick"),
}
def require(ok, message):
    if not ok:
        raise ValueError(message)
def utc(value: str) -> datetime:
    d = datetime.fromisoformat(value.replace("Z", "+00:00"))
    require(d.tzinfo is not None, "Timestamp must include a timezone")
    return d.astimezone(UTC)
def iso(t: datetime) -> str:
    return t.astimezone(UTC).isoformat(timespec="milliseconds" if t.microsecond else "seconds").replace("+00:00", "Z")
def wall() -> str:
    return iso(datetime.now(UTC))
def packed(obj) -> str:
    return json.dumps(obj, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
def stable_uuid(*args) -> str:
    return str(uuid.uuid5(NAMESPACE, "|".join(map(str, args))))
def event_id(run, kind, ident, when, revision=1):
    return hashlib.sha256(f"{run}|{kind}|{ident}|{when}|{revision}".encode()).hexdigest()
def envelope(run, kind, ident, t, ingest, revision=1):
    tm = iso(t) if isinstance(t, datetime) else t
    return {"run_id":run,"event_id":event_id(run,kind,ident,tm,revision),
            "schema_version":1,"event_time":tm,"ingestion_time":ingest,"revision":revision,"event_type":kind}
def key_of(record):
    k=record["event_type"]
    if k=="CONSUMPTION_PROFILE":
        logical=f"{record['asset_id']}|{record['day_type']}|{record['time_slot']}"
    elif k=="CLOCK_TICK":
        logical=record["target_id"]
    else:
        logical=record[{"ASSET_TOPOLOGY":"asset_id","METER_READING":"meter_id","METER_EVENT":"meter_id",
                         "FEEDER_READING":"feeder_id","TRANSFORMER_READING":"transformer_id"}[k]]
    return f"{record['run_id']}|{logical}"
def day_type(t): return "WEEKEND" if t.weekday()>=5 else "WEEKDAY"
def slot(t): return t.hour*2+t.minute//30
def atomic_json(path: Path, obj):
    tmp=path.with_name(path.name+".tmp-"+uuid.uuid4().hex)
    tmp.write_text(json.dumps(obj,indent=2,allow_nan=False)+"\n",encoding="utf-8")
    os.replace(tmp,path)
def read_json(path): return json.loads(Path(path).read_text(encoding="utf-8"))
def read_lines(path):
    path=Path(path)
    op=gzip.open if path.suffix==".gz" else open
    with op(path,"rt",encoding="utf-8") as f:
        for line in f: yield json.loads(line)
@contextmanager
def output_lines(path):
    path=Path(path)
    if path.suffix==".gz":
        with path.open("wb") as raw, gzip.GzipFile(filename="",mode="wb",fileobj=raw,mtime=0,compresslevel=3) as gz, io.TextIOWrapper(gz,encoding="utf-8",newline="\n") as f:
            yield f
    else:
        with path.open("w",encoding="utf-8",newline="\n") as f: yield f
def write_lines(path, rows):
    with output_lines(path) as f:
        for r in rows: f.write(packed(r)+"\n")
def sha256(path):
    h=hashlib.sha256()
    with Path(path).open("rb") as f:
        for b in iter(lambda:f.read(1024*1024),b""): h.update(b)
    return h.hexdigest()
class Validator:
    def __init__(self, schema_dir=None):
        from jsonschema import Draft202012Validator, FormatChecker
        p=Path(schema_dir) if schema_dir else ROOT/"contracts/schemas"
        require(p.is_dir(), f"Missing M0 schema directory: {p}; merge package into M1 project")
        self.validators={}
        for kind,(_,name) in TOPICS.items():
            s=read_json(p/f"{name}_v1.schema.json")
            Draft202012Validator.check_schema(s)
            self.validators[kind]=Draft202012Validator(s,format_checker=FormatChecker())
    def validate(self, r):
        self.validators[r["event_type"]].validate(r)
        if r["event_type"] in ("METER_READING","FEEDER_READING"):
            a,b=utc(r["interval_start"]),utc(r["interval_end"])
            require(a.minute in (0,30) and a.second==0 and not a.microsecond and b-a==INTERVAL and utc(r["event_time"])==b,
                    "Measurement interval must be aligned and event_time must equal interval_end")
        if r["event_type"]=="CLOCK_TICK":
            require(r["event_time"]==r["simulated_time"],"Clock event_time must equal simulated_time")
        # JSON schema's number rules alone do not consistently reject NaN/Infinity.
        for v in r.values():
            if isinstance(v,float): require(math.isfinite(v),"Non-finite measurement")
