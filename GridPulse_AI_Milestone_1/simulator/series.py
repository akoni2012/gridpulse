from __future__ import annotations
import random
import statistics
from collections import defaultdict
from .common import *
# Half-hour load multiplier curves expressed by hour (interpolated with next hour).
CURVES={
 "RESIDENTIAL":[.48,.42,.38,.35,.38,.62,1.3,1.65,1.28,.82,.69,.67,.78,.72,.74,.9,1.3,1.75,2.0,1.88,1.57,1.2,.84,.58],
 "COMMERCIAL":[.18,.16,.15,.15,.16,.20,.36,.65,.94,1.25,1.34,1.40,1.33,1.38,1.35,1.28,1.12,.8,.56,.38,.28,.23,.20,.18],
 "INDUSTRIAL":[.75,.72,.7,.7,.72,.75,.86,1.05,1.12,1.18,1.23,1.23,1.18,1.20,1.18,1.13,1.06,1.0,.95,.85,.8,.78,.76,.76]
}
def percentile(data,q):
    s=sorted(data); pos=(len(s)-1)*q; lo=int(pos); hi=min(lo+1,len(s)-1)
    return s[lo]+(s[hi]-s[lo])*(pos-lo)
def stats(values):
    return dict(mean=round(statistics.fmean(values),6),stddev=round(statistics.stdev(values),6) if len(values)>1 else 0,
                p05=round(percentile(values,.05),6),p95=round(percentile(values,.95),6),sample_count=len(values))

class LoadModel:
    def __init__(self, network, seed, live_start, days):
        self.network=network; self.seed=seed; self.live_start=live_start; self.days=days
        rng=random.Random(seed)
        self.base={a["asset_id"]:rng.uniform(.8,1.2)*{"RESIDENTIAL":1.0,"COMMERCIAL":3.1,"INDUSTRIAL":7.0}[a["customer_type"]] for a in network.meters}
        # The canonical MTR-00142 weekday fixture is calibrated using actual seed sample values.
        # Highest ceil(5% of n-1)+1 values fixed at 1.5, remaining values set to mean 1.12 / sample SD .21 if feasible.
        self.special={}
        if len(network.meters)==1000 and days:
            times=defaultdict(list)
            for i in range(days*48):
                t=live_start-timedelta(days=days)+i*INTERVAL
                times[day_type(t),slot(t)].append(t)
            for group,ts in times.items():
                n=len(ts); h=math.ceil(.05*(n-1))+1; l=n-h
                vals=None
                if l>=2:
                    lowmean=(1.12*n-h*1.5)/l
                    residual=(n-1)*.21**2-h*(1.5-1.12)**2-l*(lowmean-1.12)**2
                    if residual>=0:
                        offsets=[j-(l-1)/2 for j in range(l)]
                        k=math.sqrt(residual/sum(x*x for x in offsets))
                        lower=[lowmean+k*x for x in offsets]
                        if min(lower)>=0 and max(lower)<=1.5: vals=lower+[1.5]*h
                if vals is None: vals=[.72+.78*j/max(1,n-1) for j in range(n)]
                random.Random(seed+group[1]*17+(10007 if group[0]=="WEEKEND" else 0)).shuffle(vals)
                self.special.update({iso(t):v for t,v in zip(ts,vals)})
    def normal(self,t):
        rng=random.Random(f"{self.seed}|{iso(t)}")
        hr=t.hour; frac=t.minute/60; weekend=t.weekday()>=5
        common=rng.uniform(.95,1.05); values={}
        for a in self.network.meters:
            i=a["asset_id"]; typ=a["customer_type"]; curve=CURVES[typ]
            level=self.base[i]*(curve[hr]*(1-frac)+curve[(hr+1)%24]*frac)*rng.uniform(.91,1.09)*common
            if weekend: level*=1.13 if typ=="RESIDENTIAL" else .70 if typ=="COMMERCIAL" else .85
            if len(self.network.meters)==1000 and a["feeder_id"]=="FDR-012":
                # Synthetic concentrated commercial cluster, morning load supports exact loss fixture.
                level=(30 if typ=="COMMERCIAL" else 3)*(1 if 9<=hr<12 else .2)*rng.uniform(.95,1.05)
            if len(self.network.meters)==1000 and i=="MTR-00142":
                level=self.special.get(iso(t),rng.uniform(.91,1.29))
            values[i]=round(max(0,level),6)
        if len(self.network.meters)==1000 and slot(t)==26:
            # Canonical City B regional-demand baseline at 13:00 UTC: exactly 500 kWh = 1,000 kW.
            scale_to(values,self.network.city_meters["CITY-B"],500)
        return values

def scale_to(values, ids, total):
    old=sum(values[i] for i in ids)
    require(old>0 or total==0,"Cannot scale zero demand to a positive total")
    if not ids:return
    if old==0:return
    for i in ids: values[i]=round(values[i]*total/old,6)
    last=max(ids,key=values.__getitem__)
    values[last]=round(values[last]+total-sum(values[i] for i in ids),6)
    require(values[last]>=0,"Rounding correction produced negative energy")

def meter_reading(run,meter,t,energy,seq,ingest,revision=1,voltage=230.0):
    end=t+INTERVAL
    return {**envelope(run,"METER_READING",meter,end,ingest,revision),"interval_start":iso(t),"interval_end":iso(end),
      "meter_id":meter,"import_kwh":round(energy,6),"export_kwh":0.0,"sequence_number":seq,"quality_status":"ACTUAL",
      "voltage_v":round(voltage,2),"current_a":round(2000*energy/(max(voltage,1)*.95),3) if voltage>0 else 0.0,"power_factor":.95}
def feeder_reading(run,feeder,t,energy,loss,ingest,revision=1):
    end=t+INTERVAL
    return {**envelope(run,"FEEDER_READING",feeder,end,ingest,revision),"interval_start":iso(t),"interval_end":iso(end),
      "feeder_id":feeder,"supplied_import_kwh":round(energy/(1-loss),6),"supplied_export_kwh":0.0,
      "quality_status":"ACTUAL","topology_version":1}
def transformer_reading(run,a,t,energy,ingest,overload=False):
    kva=round(energy*2/.95,3); rated=a["rated_kva"]
    # Overload scenario modifies load and temperature, not physical switching.
    return {**envelope(run,"TRANSFORMER_READING",a["asset_id"],t+INTERVAL,ingest),"transformer_id":a["asset_id"],
      "temperature_c":92.0 if overload else round(25+45*min(2,kva/max(rated,1)),2),"apparent_power_kva":kva,"rated_kva":rated}
def profile_rows(samples,run,start):
    for aid,dt,ts in sorted(samples):
        values=samples[aid,dt,ts]
        yield {**envelope(run,"CONSUMPTION_PROFILE",f"{aid}|{dt}|{ts}",start,iso(start)), "asset_id":aid,"day_type":dt,"time_slot":ts,
          **stats(values),"unit":"kW" if aid.startswith("CITY-") else "kWh","profile_version":1,"effective_at":iso(start)}
