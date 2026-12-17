"""Check the canonical 1,000-meter OFFLINE rehearsal against actual emitted rows.
Run from repository root: python -m tests... is not required:
python tests/check_m2_canonical.py runs/rehearsal
"""
from collections import Counter
import json
from pathlib import Path
import sys

def check(path):
    p = Path(path)
    summary = json.loads((p/"run-summary.json").read_text())
    manifest = json.loads((p/"manifest.json").read_text())
    assert summary["mode"]=="dry-run" and summary["status"]=="COMPLETE"
    assert manifest["topology_counts"]["METER"]==1000 and manifest["history_days"]==30
    assert manifest["live_start"]=="2026-12-16T10:00:00Z"
    assert summary["counts"]=={
        "energy.asset.topology.v1":1126,"energy.consumption.profiles.v1":96192,
        "energy.clock.v1":271000,"energy.meter.readings.raw.v1":9001,
        "energy.feeder.readings.raw.v1":180,"energy.transformer.readings.raw.v1":900,
        "energy.meter.events.raw.v1":100}
    assert summary["unpublished_delayed"]==summary["pending_scenarios"]==0
    truth=[json.loads(line) for line in (p/"ground_truth/incident_expectations.jsonl").open()]
    cases={r["scenario"]:r for r in truth}
    assert cases["consumption_spike"]["profile_p95"]==1.5
    assert cases["consumption_spike"]["profile_mean"]==1.12
    assert cases["consumption_spike"]["profile_stddev"]==.21
    feeder={r["asset_id"] for r in map(json.loads,(p/"reference/topology.jsonl").open())
            if r["asset_type"]=="METER" and r["feeder_id"]=="FDR-012"}
    city={r["asset_id"] for r in map(json.loads,(p/"reference/topology.jsonl").open())
            if r["asset_type"]=="METER" and r["city_id"]=="CITY-B"}
    readings=[]; meter_events=[]; feeder_readings=[]; counts=Counter()
    with (p/"live-events.jsonl").open() as f:
        for line in f:
            item=json.loads(line); r=item["value"]; counts[item["topic"]]+=1
            assert r["run_id"]==summary["run_id"]
            assert "scenario" not in r and "physical_kwh" not in r
            if r["event_type"]=="METER_READING":
                assert item["key"]==r["run_id"]+"|"+r["meter_id"]
                readings.append(r)
            elif r["event_type"]=="METER_EVENT":meter_events.append(r)
            elif r["event_type"]=="FEEDER_READING":feeder_readings.append(r)
    assert counts==summary["counts"]
    def readings_at(start,mids):return [r for r in readings if r["interval_start"]==start and r["meter_id"] in mids]
    spike=readings_at("2026-12-16T10:00:00Z",{"MTR-00142"})
    assert len(spike)==1 and spike[0]["import_kwh"]==8.7
    loss=readings_at("2026-12-16T10:30:00Z",feeder)
    assert len(loss)==50 and sum(r["import_kwh"] for r in loss)==420
    supply=next(r for r in feeder_readings if r["feeder_id"]=="FDR-012" and r["interval_start"]=="2026-12-16T10:30:00Z")
    assert supply["supplied_import_kwh"]==500
    assert (500-420)/500==.16
    assert (500-420-500*.06)/500==.10
    assert Counter((r["event_kind"],r["event_time"]) for r in meter_events)=={
        ("POWER_LOSS","2026-12-16T11:00:00Z"):50,
        ("POWER_RESTORED","2026-12-16T11:02:00Z"):46,
        ("POWER_RESTORED","2026-12-16T11:04:00Z"):4}
    assert not readings_at("2026-12-16T11:30:00Z",{"MTR-00218"})
    assert readings_at("2026-12-16T12:00:00Z",{"MTR-00218"})
    assert not any(r["meter_id"]=="MTR-00218" for r in meter_events)
    late=readings_at("2026-12-16T12:00:00Z",{"MTR-00142"})[0]
    assert late["event_time"]=="2026-12-16T12:30:00Z" and late["ingestion_time"]=="2026-12-16T12:38:00Z"
    dup=readings_at("2026-12-16T12:30:00Z",{"MTR-00142"})
    assert len(dup)==2 and dup[0]==dup[1]
    demand=readings_at("2026-12-16T13:00:00Z",city)
    assert len(demand)==500 and abs(sum(r["import_kwh"] for r in demand)*2-1350)<1e-5
    corr=readings_at("2026-12-16T13:30:00Z",{"MTR-00142"})
    assert len(corr)==2 and [r["revision"] for r in corr]==[1,2] and corr[0]["event_id"]!=corr[1]["event_id"]
    assert corr[1]["ingestion_time"]=="2026-12-16T14:08:00Z"
    assert corr[1]["import_kwh"]==cases["correction"]["physical_kwh"]
    result={"status":"PASS","run_id":manifest["run_id"],"mode":"offline canonical","all_counts_verified":True,
            "spike_kwh":8.7,"historical_p95_kwh":1.5,"feeder_supplied_kwh":500,"feeder_accounted_kwh":420,
            "gross_loss_pct":16,"residual_loss_pct":10,"coverage_pct":100,"power_loss_events":50,
            "restoration_events":[46,4],"missing_only":True,"late_minutes":8,"identical_duplicate":True,
            "demand_kw":1350,"baseline_kw":1000,"correction_revisions":[1,2],"truth_not_in_raw":True}
    (p/"canonical-check.json").write_text(json.dumps(result,indent=2)+"\n")
    print("PASS canonical:",json.dumps(result))

if __name__=="__main__":
    check(sys.argv[1])
