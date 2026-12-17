"""Optional, explicitly authorised reference-only projection to an Astra sandbox."""
from __future__ import annotations
import os
import re
from collections import Counter
from urllib.request import Request, urlopen
from urllib.error import HTTPError
from urllib.parse import urlparse
from .common import *

SCHEMAS={
 "asset_metadata":({"run_id":"text","asset_id":"text","asset_type":"text","parent_id":"text","city_id":"text","feeder_id":"text","transformer_id":"text","active":"boolean","expected_meter_count":"int","topology_version":"bigint","effective_at":"timestamp","metadata_json":"text"},["run_id","asset_id"],{}),
 "assets_by_parent":({"run_id":"text","parent_id":"text","asset_id":"text","asset_type":"text","active":"boolean"},["run_id","parent_id"],{"asset_id":1}),
 "meters_by_feeder":({"run_id":"text","feeder_id":"text","meter_id":"text","transformer_id":"text","gateway_id":"text","customer_type":"text","active":"boolean"},["run_id","feeder_id"],{"meter_id":1}),
 "consumption_profiles":({"run_id":"text","asset_id":"text","day_type":"text","time_slot":"int","profile_version":"bigint","effective_at":"timestamp","mean":"double","stddev":"double","p05":"double","p95":"double","sample_count":"int","unit":"text"},["run_id","asset_id","day_type","time_slot"],{"profile_version":-1}),
}
def projections(run_dir,include_profiles=False):
    for r in read_lines(Path(run_dir)/"reference/topology.jsonl"):
        base={k:r[k] for k in SCHEMAS["asset_metadata"][0] if k in r and r[k] is not None}
        base["metadata_json"]=packed({k:r[k] for k in ("gateway_id","customer_type","rated_kva") if k in r})
        yield "asset_metadata",base
        if r["parent_id"] is not None:
            yield "assets_by_parent",{k:r[k] for k in SCHEMAS["assets_by_parent"][0]}
        if r["asset_type"]=="METER":
            yield "meters_by_feeder",{k:(r["asset_id"] if k=="meter_id" else r[k]) for k in SCHEMAS["meters_by_feeder"][0]}
    if include_profiles:
        for r in read_lines(Path(run_dir)/"reference/profiles.jsonl.gz"):
            yield "consumption_profiles",{k:r[k] for k in SCHEMAS["consumption_profiles"][0]}

def seed_astra(run_dir,include_profiles=False):
    from dotenv import load_dotenv
    load_dotenv(ROOT/".env")
    require(os.getenv("ASTRA_M2_ALLOW_WRITES","").lower()=="yes","Set ASTRA_M2_ALLOW_WRITES=yes locally only after reviewing your sandbox and budget")
    endpoint=os.getenv("ASTRA_DB_API_ENDPOINT","").rstrip("/")
    token=os.getenv("ASTRA_DB_APPLICATION_TOKEN","");ks=os.getenv("ASTRA_DB_KEYSPACE","gridpulse")
    u=urlparse(endpoint)
    require(u.scheme=="https" and u.netloc and not u.path and not u.query and not u.fragment and not u.username and token and re.fullmatch(r"[A-Za-z0-9_]+",ks),"Set HTTPS Astra endpoint, sandbox keyspace and scoped token")
    base=endpoint+"/api/json/v1/"+ks
    def api(payload,table=None):
        url=base+("/"+table if table else "")
        req=Request(url,data=packed(payload).encode(),headers={"Content-Type":"application/json","Token":token},method="POST")
        try:
            with urlopen(req,timeout=45) as resp:r=json.load(resp)
        except HTTPError as exc:raise RuntimeError(f"Astra HTTP {exc.code} during {next(iter(payload))}; check sandbox permissions/quota") from None
        except Exception as exc:raise RuntimeError(f"Astra transport failure: {type(exc).__name__}") from None
        require(not r.get("errors"),"Astra rejected "+next(iter(payload))+"; inspect sandbox table definition, credentials and quota")
        return r
    tables=list(SCHEMAS) if include_profiles else list(SCHEMAS)[:3]
    existing=api({"listTables":{"options":{"explain":False}}})["status"]["tables"]
    for table in tables:
        cols,pk,ck=SCHEMAS[table]
        if table not in existing:
            api({"createTable":{"name":table,"definition":{"columns":cols,"primaryKey":{"partitionBy":pk,**({"partitionSort":ck} if ck else {})}}}})
    buffers={t:[] for t in tables};counts=Counter()
    def flush(t):
        rows=buffers[t]
        if not rows:return
        result=api({"insertMany":{"documents":rows}},t)
        require(len(result["status"]["insertedIds"])==len(rows),"Incomplete Astra batch; rerun same reference projection to repair")
        counts[t]+=len(rows);buffers[t]=[]
    for table,r in projections(run_dir,include_profiles):
        buffers[table].append(r)
        if len(buffers[table])>=50:flush(table)
    for table in tables:flush(table)
    # Verify one known row via full partition key. No full database scan.
    manifest=read_json(Path(run_dir)/"manifest.json")
    doc=api({"findOne":{"filter":{"run_id":manifest["run_id"],"asset_id":"CITY-A"}}},"asset_metadata").get("data",{}).get("document")
    require(doc and doc.get("asset_id")=="CITY-A","Astra seed readback failed")
    atomic_json(Path(run_dir)/"astra-reference-evidence.json",{"status":"PASS","run_id":manifest["run_id"],"records":dict(counts),"include_profiles":include_profiles})
    print("Astra reference projection inserted and sampled:",dict(counts))
