from __future__ import annotations
import argparse
import os
import sys
import time
from collections import defaultdict
from .common import *
from .prepare import prepare_run
from .publish import KafkaPublisher, FilePublisher, publish_reference
from .verify import load_run,verify_generated,verify_kafka
from .engine import Engine,validate_command,KINDS
from .astra_seed import seed_astra

def enqueue(args):
    p,m,n=load_run(args.run_dir)
    state=read_json(p/"status.json")
    require(state["status"] in ("RUNNING","PAUSED"),"Simulator is not accepting commands")
    c={"scenario":args.scenario,"command_id":uuid.uuid4().hex}
    for k in ("target","value","count","delay_minutes","duration_intervals"):
        v=getattr(args,k,None)
        if v is not None:c[k]=v
    validate_command(c,n)
    # Atomic rename; runner processes complete files in submission order.
    filename=f"{time.time_ns():020}-{c['command_id']}.json"
    atomic_json(p/"control/inbox"/filename,c)
    print("Queued",packed(c),"for next simulated minute (interval scenarios affect the next completed interval)")

def run(args):
    p,m,n=load_run(args.run_dir)
    require(args.speed>0 and math.isfinite(args.speed),"--speed must be finite and positive")
    require(args.intervals>=0 and args.max_rate>=0 and math.isfinite(args.max_rate),"Intervals and max rate must be nonnegative")
    require(not (args.no_reference and args.dry_run),"Offline run should include its own reference events")
    require(not args.unpaced or args.dry_run,"--unpaced is only available for offline dry runs")
    require(not args.unpaced or args.intervals>0,"Unpaced mode must be bounded")
    require(len(n.meters)<=10000 or args.clock_mode=="global","For >10k meters use --clock-mode global and an explicit controlled event rate")
    require(len(n.meters)<=10000 or args.dry_run or args.max_rate>0,"Scale-only live runs require --max-rate")
    planned=defaultdict(list)
    if args.plan:
        for idx,c in enumerate(read_json(args.plan)):
            require(type(c.get("at_minute"))==int and c["at_minute"]>=0,"Plan needs nonnegative at_minute")
            require(c["scenario"] not in {"pause","resume","stop"},"Use interactive controls for pause/resume/stop")
            if args.intervals:require(c["at_minute"]<args.intervals*30,"Plan command outside run duration")
            validate_command(c,n);c.setdefault("command_id",f"plan-{idx+1:03}");planned[c["at_minute"]].append(c)
    # Prevent reuse of a live namespace after a partial/crashed run. Prepare with a new --namespace.
    with (p/"run.started").open("x",encoding="utf-8") as f:f.write(wall()+"\n")
    pub=None;engine=None;state="STARTING";paused=False;minute=0;stopped=False;errors=None
    def status(which):
        atomic_json(p/"status.json",{"status":which,"run_id":m["run_id"],"minute":minute,"simulated_time":iso(utc(m["live_start"])+timedelta(minutes=minute)),"updated_at":wall()})
    def log_truth(row):
        truth.write(packed(row)+"\n");truth.flush()
    queued=[]
    def controls():
        nonlocal paused,stopped
        for file in sorted((p/"control/inbox").glob("*.json")):
            # Ignore temp files (atomic_json temp suffix does not end in .json).
            try:
                c=read_json(file);validate_command(c,n)
                if c["scenario"]=="pause":paused=True
                elif c["scenario"]=="resume":paused=False
                elif c["scenario"]=="stop":stopped=True
                else:queued.append(c)
                file.rename(p/"control/applied"/file.name)
            except (ValueError,KeyError,TypeError) as exc:
                log_truth({"scenario":"CONTROL_REJECTED","file":file.name,"error":str(exc)})
                file.rename(p/"control/applied"/("rejected-"+file.name))
    try:
        status("BOOTSTRAPPING")
        pub=FilePublisher(p/"live-events.jsonl") if args.dry_run else KafkaPublisher(args.bootstrap,args.max_rate)
        if not args.no_reference:publish_reference(p,pub)
        profiles=read_lines(p/"reference/profiles.jsonl.gz")
        with (p/"ground_truth/incident_expectations.jsonl").open("x",encoding="utf-8") as truth:
            # Deterministic synthetic ingress for offline fixture replay; actual wall time for Kafka.
            engine=Engine(n,m,profiles,pub,log_truth,args.clock_mode,ingest=(lambda:iso(utc(m["live_start"])+timedelta(minutes=minute))) if args.dry_run else wall)
            start=utc(m["live_start"]);deadline=time.monotonic()
            status("RUNNING")
            while True:
                controls()
                if stopped:break
                if paused:
                    status("PAUSED");time.sleep(.2);deadline=time.monotonic();continue
                t=start+timedelta(minutes=minute)
                final=bool(args.intervals and minute==args.intervals*30)
                engine.step(t,planned.get(minute,[])+queued,final=final);queued=[]
                if minute%30==0:print(f"Simulation {iso(t)} | minute {minute} | acknowledged messages {sum(pub.counts.values()):,}",flush=True)
                status("RUNNING")
                if final:break
                minute+=1
                if not args.unpaced:
                    # Do not skip or catch up by blasting overdue ticks; a slow broker slows simulated time.
                    deadline=max(deadline+60/args.speed,time.monotonic())
                    while time.monotonic()<deadline:
                        time.sleep(max(0,min(.1,deadline-time.monotonic())))
                        controls()
                        if paused or stopped:break
            state="STOPPED" if stopped else "COMPLETE"
    except KeyboardInterrupt:
        state="STOPPED";print("Interrupted; flushing already emitted records")
    except BaseException as exc:
        state="FAILED";errors=str(exc);raise
    finally:
        if pub:
            try:pub.close()
            except Exception as exc:
                state="FAILED";errors=str(exc)
                print("Delivery flush error:",exc,file=sys.stderr)
        status(state)
        atomic_json(p/"run-summary.json",{"status":state,"mode":"dry-run" if args.dry_run else "kafka","run_id":m["run_id"],
            "counts":dict(pub.counts) if pub else {},"reference_included":not args.no_reference,"simulated_minutes":minute,"clock_mode":args.clock_mode,
            "last_simulated_time":iso(utc(m["live_start"])+timedelta(minutes=minute)),
            "unpublished_delayed":sum(len(v) for v in engine.delayed.values()) if engine else 0,
            "pending_scenarios":len(engine.pending) if engine else 0,"error":errors})
    print("Run status:",state,"Evidence:",p/"run-summary.json")
    if state=="FAILED":raise RuntimeError(errors or "Run failed")

def main():
    p=argparse.ArgumentParser(description="GridPulse M2 simulator")
    sub=p.add_subparsers(dest="cmd",required=True)
    q=sub.add_parser("prepare",help="Generate deterministic topology, historical files and profiles")
    q.add_argument("--run-dir",required=True);q.add_argument("--meters",type=int,default=1000);q.add_argument("--days",type=int,default=30)
    q.add_argument("--seed",type=int,default=42);q.add_argument("--start",default="2026-12-16T10:00:00Z");q.add_argument("--namespace",default="demo-1")
    q.add_argument("--allow-large-history",action="store_true")
    q=sub.add_parser("verify",help="Validate hashes, all historical interval balances and counts (offline T01)")
    q.add_argument("--run-dir",required=True);q.add_argument("--full-schema",action="store_true")
    q=sub.add_parser("run",help="Publish references and stream synthetic telemetry")
    q.add_argument("--run-dir",required=True);q.add_argument("--speed",type=float,default=180);q.add_argument("--intervals",type=int,default=0,help="0=continuous")
    q.add_argument("--bootstrap");q.add_argument("--plan",type=Path);q.add_argument("--dry-run",action="store_true");q.add_argument("--unpaced",action="store_true")
    q.add_argument("--clock-mode",choices=["meter","global"],default="meter");q.add_argument("--max-rate",type=float,default=0)
    q.add_argument("--no-reference",action="store_true",help="Only if exact run reference records are already published")
    q=sub.add_parser("inject",help="Queue a command from a second terminal")
    q.add_argument("--run-dir",required=True);q.add_argument("scenario",choices=sorted(KINDS));q.add_argument("--target")
    q.add_argument("--value",type=float);q.add_argument("--count",type=int);q.add_argument("--delay-minutes",type=int);q.add_argument("--duration-intervals",type=int)
    q=sub.add_parser("status");q.add_argument("--run-dir",required=True)
    q=sub.add_parser("publish-reference");q.add_argument("--run-dir",required=True);q.add_argument("--bootstrap");q.add_argument("--max-rate",type=float,default=0)
    q=sub.add_parser("seed-astra");q.add_argument("--run-dir",required=True);q.add_argument("--include-profiles",action="store_true")
    q=sub.add_parser("verify-kafka");q.add_argument("--run-dir",required=True);q.add_argument("--bootstrap");q.add_argument("--timeout",type=int,default=300)
    args=p.parse_args()
    try:
        if args.cmd=="prepare":prepare_run(args.run_dir,args.meters,args.days,args.seed,utc(args.start),args.namespace,args.allow_large_history)
        elif args.cmd=="verify":verify_generated(args.run_dir,args.full_schema)
        elif args.cmd=="run":run(args)
        elif args.cmd=="inject":enqueue(args)
        elif args.cmd=="status":print(json.dumps(read_json(Path(args.run_dir)/"status.json"),indent=2))
        elif args.cmd=="seed-astra":seed_astra(args.run_dir,args.include_profiles)
        elif args.cmd=="verify-kafka":verify_kafka(args.run_dir,args.bootstrap,args.timeout)
        elif args.cmd=="publish-reference":
            d,m,n=load_run(args.run_dir);pub=KafkaPublisher(args.bootstrap,args.max_rate)
            try:publish_reference(d,pub)
            finally:pub.close()
            atomic_json(d/"reference-publish.json",{"status":"PASS","run_id":m["run_id"],"counts":dict(pub.counts)})
            print("Reference records acknowledged:",dict(pub.counts))
    except (ValueError,RuntimeError,OSError,KeyError,ImportError) as exc:
        print(f"ERROR: {exc}",file=sys.stderr);return 1
    return 0
if __name__=="__main__":sys.exit(main())
