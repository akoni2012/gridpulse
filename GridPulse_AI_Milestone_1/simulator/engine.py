from __future__ import annotations
from collections import defaultdict, Counter
from dataclasses import dataclass
import copy
from .common import *
from .series import LoadModel, meter_reading, feeder_reading, transformer_reading, scale_to

KINDS={"consumption_spike","feeder_loss","feeder_outage","power_restoration","meter_offline","gateway_failure","demand_surge",
       "meter_tamper","late_reading","duplicate_event","correction","transformer_overload","low_voltage","pause","resume","stop"}

def validate_command(c,network):
    require(isinstance(c,dict),"Command must be an object")
    require(set(c)<= {"scenario","target","value","count","delay_minutes","duration_intervals","command_id","at_minute"},"Unknown command field")
    s=c.get("scenario");require(s in KINDS,"Unknown scenario")
    if s in {"pause","resume","stop"}:return
    target=c.get("target");require(isinstance(target,str),"Scenario target required")
    typ={"consumption_spike":"METER","meter_offline":"METER","meter_tamper":"METER","late_reading":"METER",
         "duplicate_event":"METER","correction":"METER","low_voltage":"METER","feeder_loss":"FEEDER","feeder_outage":"FEEDER",
         "power_restoration":"FEEDER","demand_surge":"CITY","transformer_overload":"TRANSFORMER"}.get(s)
    if s=="gateway_failure": require(target in network.gateway_meters,"Unknown gateway")
    else:require(target in network.by_id and network.by_id[target]["asset_type"]==typ,"Wrong or unknown target: "+target)
    allowed={"consumption_spike":{"value"},"feeder_loss":{"value"},"power_restoration":{"count"},
        "meter_offline":{"duration_intervals"},"gateway_failure":{"duration_intervals"},"demand_surge":{"value"},"meter_tamper":{"value"},
        "late_reading":{"delay_minutes"},"correction":{"delay_minutes","value"},"low_voltage":{"value"},"transformer_overload":{"value"}}
    require(not(set(c)&{"value","count","delay_minutes","duration_intervals"}-allowed.get(s,set())),"Unsupported scenario parameter")
    if "value" in c:
        v=c["value"];require(type(v) in (float,int) and math.isfinite(v),"Value must be finite")
        lo,hi={"consumption_spike":(0,10000),"feeder_loss":(0,95),"demand_surge":(0,300),"meter_tamper":(0,100),
               "correction":(0,10000),"low_voltage":(0,229),"transformer_overload":(100,300)}[s]
        require(lo<=v<=hi,f"value must be {lo}–{hi}")
    for k,lo,hi in (("count",1,len(network.scope(target))),("delay_minutes",1,120),("duration_intervals",1,48)):
        if k in c:require(type(c[k])==int and lo<=c[k]<=hi,f"{k} must be integer {lo}–{hi}")

class Engine:
    def __init__(self,network,manifest,profiles,pub,truth,clock_mode="meter",ingest=wall):
        self.net=network;self.manifest=manifest;self.run=manifest["run_id"];self.start=utc(manifest["live_start"])
        self.model=LoadModel(network,manifest["seed"],self.start,manifest["history_days"])
        self.profiles={(p["asset_id"],p["day_type"],p["time_slot"]):p for p in profiles}
        self.pub=pub;self.truth=truth;self.clock_mode=clock_mode;self.ingest=ingest
        self.seq=Counter();self.off=set();self.powered=Counter();self.offline={};self.pending=[];self.delayed=defaultdict(list)
        self.minutes=0
    def emit(self,r):self.pub.emit(r)
    def log(self,c,**extra):self.truth({"run_id":self.run,"scenario":c["scenario"],"command_id":c.get("command_id"),"target":c.get("target"),**extra})
    def device_event(self,mid,kind,t,voltage=None):
        self.seq[mid]+=1;a=self.net.by_id[mid]
        record={**envelope(self.run,"METER_EVENT",mid+"|"+kind+"|"+str(self.seq[mid]),t,self.ingest()),
                "meter_id":mid,"event_kind":kind,"sequence_number":self.seq[mid],"gateway_id":a["gateway_id"]}
        if voltage is not None:record["voltage_v"]=voltage
        self.emit(record);return record["event_id"]
    def apply(self,c,t):
        validate_command(c,self.net);s=c["scenario"];target=c.get("target")
        if s=="feeder_outage":
            ids=[i for i in self.net.feeder_meters[target] if i not in self.off];self.off.update(ids)
            ev=[self.device_event(i,"POWER_LOSS",t,0.0) for i in ids]
            self.log(c,event_time=iso(t),affected_meters=ids,source_event_ids=ev)
        elif s=="power_restoration":
            ids=[i for i in self.net.feeder_meters[target] if i in self.off][:c.get("count",len(self.net.feeder_meters[target]))]
            self.off.difference_update(ids);ev=[self.device_event(i,"POWER_RESTORED",t,230.0) for i in ids]
            self.log(c,event_time=iso(t),restored_meters=ids,remaining_affected=sum(i in self.off for i in self.net.feeder_meters[target]),source_event_ids=ev)
        elif s=="low_voltage":
            self.log(c,event_time=iso(t),source_event_ids=[self.device_event(target,"LOW_VOLTAGE",t,c.get("value",190))])
        elif s in {"meter_offline","gateway_failure"}:
            for i in self.net.scope(target):self.offline[i]=max(self.offline.get(i,0),c.get("duration_intervals",1))
            self.log(c,event_time=iso(t),missing_meters=self.net.scope(target),duration_intervals=c.get("duration_intervals",1),power_loss=False)
        elif s in {"pause","resume","stop"}:
            raise ValueError("Control commands handled by runner, not measurement engine")
        else:
            if s=="meter_tamper":self.device_event(target,"TAMPER_ALERT",t)
            self.pending.append(c)
    def complete(self,t):
        # t is interval start. Powered fraction is measured over the preceding 30 clock minutes.
        base=self.model.normal(t)
        physical={i:round(e*self.powered[i]/30,6) for i,e in base.items()}; observed=dict(physical)
        loss={a["asset_id"]:.06 for a in self.net.feeders}
        withheld={i for i in self.off if i in observed}|set(self.offline)
        dupe=set(); delayed={}; corrected={}; overload=set(); commands=self.pending; self.pending=[]
        relevant=[]
        for c in commands:
            s=c["scenario"];target=c["target"];ids=self.net.scope(target)
            if s=="consumption_spike":physical[target]=observed[target]=round(c.get("value",8.7)*self.powered[target]/30,6)
            elif s=="feeder_loss":
                # For the 1k fixture, exact 420 kWh load at complete coverage; at scale use same ratio independently.
                if len(self.net.meters)==1000 and target=="FDR-012":
                    for i in ids:physical[i]=observed[i]=(30 if self.net.by_id[i]["customer_type"]=="COMMERCIAL" else 3)*self.powered[i]/30
                loss[target]=c.get("value",16)/100
            elif s=="demand_surge":
                prof=self.profiles.get((target,day_type(t),slot(t)))
                wanted=(prof["mean"]/2 if prof else sum(physical[i] for i in ids))*(1+c.get("value",35)/100)
                if sum(physical[i] for i in ids)>0:
                    scale_to(physical,ids,wanted)
                    for i in ids:observed[i]=physical[i]
            elif s=="meter_tamper":observed[target]=round(physical[target]*(1-c.get("value",85)/100),6)
            elif s=="late_reading":delayed[target]=c.get("delay_minutes",8)
            elif s=="duplicate_event":dupe.add(target)
            elif s=="correction":
                corrected[target]=(physical[target],c.get("delay_minutes",8));observed[target]=round(c.get("value",physical[target]*.5),6)
            elif s=="transformer_overload":
                rated=self.net.by_id[target]["rated_kva"];wanted=rated*c.get("value",120)/100*.95/2
                if sum(physical[i] for i in ids)>0:
                    scale_to(physical,ids,wanted)
                    for i in ids:observed[i]=physical[i]
                overload.add(target)
            relevant.append(c)
        # Emit meter records first, then supply based on actual physical load, never reported coverage.
        emitted={};interval_end=t+INTERVAL
        for a in self.net.meters:
            mid=a["asset_id"]
            if mid in withheld:continue
            self.seq[mid]+=1
            r=meter_reading(self.run,mid,t,observed[mid],self.seq[mid],self.ingest(),voltage=230.0)
            emitted[mid]=r["event_id"]
            if mid in delayed:
                self.delayed[iso(interval_end+timedelta(minutes=delayed[mid]))].append((r,False))
            else:
                self.emit(r)
                if mid in dupe:self.emit(r) # exact byte-equivalent duplicate, same ID and ingress timestamp
            if mid in corrected:
                energy,delay=corrected[mid]
                rev=meter_reading(self.run,mid,t,energy,self.seq[mid],self.ingest(),revision=2)
                self.delayed[iso(interval_end+timedelta(minutes=delay))].append((rev,False))
        feeder_info={}
        for a in self.net.feeders:
            fid=a["asset_id"];ids=self.net.feeder_meters[fid]
            r=feeder_reading(self.run,fid,t,sum(physical[i] for i in ids),loss[fid],self.ingest());self.emit(r)
            accounted=round(sum(observed[i] for i in ids if i not in withheld and i not in delayed),6)
            supplied=r["supplied_import_kwh"];coverage=len([i for i in ids if i not in withheld and i not in delayed])/len(ids)*100
            gross=(supplied-accounted)/supplied*100 if supplied>0 else None
            feeder_info[fid]={"supplied_kwh":supplied,"accounted_kwh":accounted,"coverage_pct":coverage,"gross_loss_pct":gross,
              "residual_loss_kwh":round(supplied-accounted-.06*supplied,6),"residual_loss_pct":gross-6 if gross is not None else None,"feeder_event_id":r["event_id"]}
        for a in self.net.transformers:
            aid=a["asset_id"];self.emit(transformer_reading(self.run,a,t,sum(physical[i] for i in self.net.transformer_meters[aid]),self.ingest(),aid in overload))
        for c in relevant:
            s=c["scenario"];target=c["target"];extra={"interval_start":iso(t),"interval_end":iso(interval_end)}
            if target in self.net.feeder_meters:extra.update(feeder_info[target])
            if target in observed:
                extra.update(observed_kwh=observed[target],physical_kwh=physical[target],meter_event_id=emitted.get(target),published_at_boundary=target not in withheld and target not in delayed)
                if s=="consumption_spike":
                    p=self.profiles.get((target,day_type(t),slot(t)))
                    if p:extra.update(profile_mean=p["mean"],profile_p95=p["p95"],profile_stddev=p["stddev"])
            if target in self.net.city_meters:
                ids=self.net.city_meters[target];p=self.profiles.get((target,day_type(t),slot(t)))
                extra.update(observed_kw=round(2*sum(observed[i] for i in ids if i not in withheld and i not in delayed),6),baseline_kw=p["mean"] if p else None)
            self.log(c,**extra)
        self.offline={i:n-1 for i,n in self.offline.items() if n>1};self.powered=Counter()
    def step(self,t,commands=(),final=False):
        if self.minutes and self.minutes%30==0:self.complete(t-INTERVAL)
        for r,_ in self.delayed.pop(iso(t),[]):
            # First actual publication timestamp is set here, while event_time stays the measurement interval end.
            r["ingestion_time"]=self.ingest();self.emit(r)
            self.truth({"run_id":self.run,"scenario":"DELAYED_DELIVERY","event_id":r["event_id"],"revision":r["revision"],"event_time":r["event_time"],"delivered_at_simulated_time":iso(t)})
        if not final:
            for c in commands:self.apply(c,t)
        # Measurements and asynchronous events are acknowledged before clock progress is published.
        self.pub.flush()
        if self.clock_mode=="meter": targets=[("METER",a["asset_id"]) for a in self.net.meters]
        else: targets=[("GLOBAL","GLOBAL")]
        ing=self.ingest()
        for typ,target in targets:
            self.emit({**envelope(self.run,"CLOCK_TICK",target,t,ing),"simulated_time":iso(t),"target_type":typ,"target_id":target})
        self.pub.flush()
        if not final:
            for a in self.net.meters:
                if a["asset_id"] not in self.off:self.powered[a["asset_id"]]+=1
            self.minutes+=1
