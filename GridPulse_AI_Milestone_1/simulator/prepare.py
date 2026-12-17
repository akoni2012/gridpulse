from __future__ import annotations
from collections import defaultdict, Counter
from contextlib import ExitStack
import shutil
import tempfile
from .common import *
from .topology import build_network, topology_events
from .series import LoadModel, meter_reading, feeder_reading, transformer_reading, profile_rows

def prepare_run(dest,meters,days,seed,start,namespace,allow_large=False):
    dest=Path(dest).resolve()
    require(not dest.exists(), f"Run directory already exists: {dest}; choose a new directory/namespace")
    require(0<=days<=366,"History days must be 0–366")
    require(start.minute in (0,30) and start.second==0 and not start.microsecond,"Start must align to a UTC half-hour")
    require(namespace and "|" not in namespace,"Namespace must be nonempty and cannot contain |")
    require(allow_large or meters*days*48<=5_000_000,"Large history requires --allow-large-history; for scale-only use --days 0")
    network=build_network(meters,seed); model=LoadModel(network,seed,start,days)
    run=stable_uuid("live",namespace,seed,meters,days,iso(start)); hist=stable_uuid(run,"history")
    dest.parent.mkdir(parents=True,exist_ok=True)
    stage=Path(tempfile.mkdtemp(prefix=".gridpulse-prepare-",dir=dest.parent))
    try:
        for sub in ("history","reference","control/inbox","control/applied","ground_truth"):
            (stage/sub).mkdir(parents=True,exist_ok=True)
        val=Validator()
        live_top=list(topology_events(network,run,start,iso(start)))
        history_start=start-timedelta(days=days)
        hist_top=list(topology_events(network,hist,history_start,iso(history_start)))
        for r in live_top+hist_top: val.validate(r)
        write_lines(stage/"reference/topology.jsonl",live_top)
        write_lines(stage/"history/topology.jsonl",hist_top)
        for typ,name in (("CITY","cities"),("SUBSTATION","substations"),("FEEDER","feeders"),("TRANSFORMER","transformers"),("METER","meter_metadata")):
            atomic_json(stage/f"reference/{name}.json",[a for a in network.assets if a["asset_type"]==typ])
        atomic_json(stage/"reference/customer_profiles.json",[{"meter_id":a["asset_id"],"customer_type":a["customer_type"],"base_kwh":round(model.base[a["asset_id"]],6)} for a in network.meters])
        # Separate illustrative knowledge fixtures for M8, not historically observed measurements.
        atomic_json(stage/"reference/historical_incidents.json",[
            {"incident_id":"SYNTH-001","synthetic":True,"incident_type":"UNEXPECTED_FEEDER_LOSS","asset_id":"FDR-012","summary":"Illustrative resolved metering investigation","confirmed_root_cause":"Feeder meter calibration error","resolution":"Calibration checked and corrected in synthetic exercise"},
            {"incident_id":"SYNTH-002","synthetic":True,"incident_type":"POTENTIAL_OUTAGE","asset_id":"FDR-008","summary":"Illustrative correlated interruption","confirmed_root_cause":"Simulated feeder equipment fault","resolution":"Synthetic restoration verified"},
            {"incident_id":"SYNTH-003","synthetic":True,"incident_type":"MISSING_TELEMETRY","asset_id":"MTR-00218","summary":"Illustrative non-reporting device","confirmed_root_cause":"Simulated communication fault","resolution":"Meter telemetry resumed"}])
        samples=defaultdict(list); counts=Counter()
        with ExitStack() as stack:
            files={kind:stack.enter_context(output_lines(stage/"history"/name)) for kind,name in
              (("METER_READING","meter_readings.jsonl.gz"),("FEEDER_READING","feeder_readings.jsonl.gz"),("TRANSFORMER_READING","transformer_readings.jsonl.gz"))}
            def add(r):
                k=r["event_type"]
                # Deterministic sample validation. Live records are each validated before publishing.
                if counts[k]<10 or counts[k]%10000==0: val.validate(r)
                files[k].write(packed(r)+"\n");counts[k]+=1
            for i in range(days*48):
                t=history_start+i*INTERVAL; ing=iso(t+INTERVAL); vals=model.normal(t)
                dt,ts=day_type(t),slot(t)
                for a in network.meters:
                    mid=a["asset_id"]; e=vals[mid]
                    samples[mid,dt,ts].append(e)
                    add(meter_reading(hist,mid,t,e,i+1,ing))
                for a in network.feeders:
                    fid=a["asset_id"]; add(feeder_reading(hist,fid,t,sum(vals[m] for m in network.feeder_meters[fid]),.06,ing))
                for a in network.transformers:
                    add(transformer_reading(hist,a,t,sum(vals[m] for m in network.transformer_meters[a["asset_id"]]),ing))
                for a in network.cities:
                    c=a["asset_id"];samples[c,dt,ts].append(sum(vals[m] for m in network.city_meters[c])*2)
                if (i+1)%240==0: print(f"Generated {(i+1)//48}/{days} historical days",flush=True)
        profile_count=0
        with output_lines(stage/"reference/profiles.jsonl.gz") as out:
            for r in profile_rows(samples,run,start):
                if profile_count<10 or profile_count%10000==0:val.validate(r)
                out.write(packed(r)+"\n");profile_count+=1
        # Hash all offline files. No wall-clock timestamp in the manifest, so identical config gives identical bytes.
        hashes={str(p.relative_to(stage)):sha256(p) for p in sorted(stage.rglob("*")) if p.is_file()}
        manifest={"generator_version":"2.0.0","seed":seed,"namespace":namespace,"run_id":run,"history_run_id":hist,
                  "live_start":iso(start),"history_start":iso(history_start),"history_end":iso(start),"history_days":days,
                  "interval_minutes":30,"expected_technical_loss_pct":6,"topology_counts":network.counts(),
                  "history_counts":{k:counts[k] for k in files},"profile_count":profile_count,"sha256":hashes,
                  "timestamp_policy":"Offline historical and reference seed ingestion timestamps are synthetic; live telemetry uses first actual wall-clock emission."}
        atomic_json(stage/"manifest.json",manifest)
        stage.rename(dest)
        print(f"Prepared {dest}: {counts['METER_READING']:,} historical meter readings, {profile_count:,} profiles, run_id={run}",flush=True)
        return manifest
    except BaseException:
        shutil.rmtree(stage,ignore_errors=True);raise
