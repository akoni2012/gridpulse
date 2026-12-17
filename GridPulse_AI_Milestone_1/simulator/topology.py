from __future__ import annotations
from collections import Counter, defaultdict
from .common import *

class Network:
    def __init__(self, assets):
        self.assets=list(assets)
        self.by_id={a["asset_id"]:a for a in self.assets}
        require(len(self.by_id)==len(self.assets),"Duplicate asset ID")
        self.meters=[a for a in self.assets if a["asset_type"]=="METER"]
        self.feeders=[a for a in self.assets if a["asset_type"]=="FEEDER"]
        self.transformers=[a for a in self.assets if a["asset_type"]=="TRANSFORMER"]
        self.cities=[a for a in self.assets if a["asset_type"]=="CITY"]
        self.feeder_meters=defaultdict(list)
        self.transformer_meters=defaultdict(list)
        self.city_meters=defaultdict(list)
        self.gateway_meters=defaultdict(list)
        parent_types={"CITY":None,"SUBSTATION":"CITY","FEEDER":"SUBSTATION","TRANSFORMER":"FEEDER","METER":"TRANSFORMER"}
        descendants=Counter()
        for a in self.assets:
            pt=parent_types[a["asset_type"]]
            if pt is None: require(a["parent_id"] is None and a["city_id"]==a["asset_id"],"Invalid city")
            else:
                p=self.by_id.get(a["parent_id"])
                require(p and p["asset_type"]==pt and p["city_id"]==a["city_id"],"Invalid parent: "+a["asset_id"])
        for a in self.meters:
            i=a["asset_id"]; t=self.by_id[a["parent_id"]]; f=self.by_id[t["parent_id"]]
            require(a["transformer_id"]==t["asset_id"] and a["feeder_id"]==f["asset_id"],"Invalid meter links")
            self.feeder_meters[a["feeder_id"]].append(i); self.transformer_meters[a["transformer_id"]].append(i)
            self.city_meters[a["city_id"]].append(i); self.gateway_meters[a["gateway_id"]].append(i)
            while a:
                descendants[a["asset_id"]]+=1
                a=self.by_id.get(a["parent_id"])
        for a in self.assets: require(a["expected_meter_count"]==descendants[a["asset_id"]],"Invalid expected count: "+a["asset_id"])
    def counts(self): return dict(Counter(a["asset_type"] for a in self.assets))
    def scope(self,target):
        if target in self.by_id and self.by_id[target]["asset_type"]=="METER": return [target]
        for mapping in (self.feeder_meters,self.transformer_meters,self.city_meters,self.gateway_meters):
            if target in mapping: return list(mapping[target])
        raise ValueError(f"Unknown meter scope: {target}")

def build_network(meter_count, seed):
    require(100<=meter_count<=100000 and meter_count%100==0,"Meter count must be a multiple of 100, between 100 and 100000")
    per=meter_count//100
    assets=[]
    def add(asset_id, typ, parent, city, count, **extras):
        assets.append(dict(asset_id=asset_id,asset_type=typ,parent_id=parent,city_id=city,active=True,topology_version=1,expected_meter_count=count,**extras))
    for i in range(2):
        c=f"CITY-{'AB'[i]}"; add(c,"CITY",None,c,50*per)
    for i in range(1,5):
        c="CITY-A" if i<=2 else "CITY-B"; add(f"SUB-{i:03}","SUBSTATION",c,c,25*per)
    for i in range(1,21):
        sub=f"SUB-{(i-1)//5+1:03}"; c="CITY-A" if i<=10 else "CITY-B"
        add(f"FDR-{i:03}","FEEDER",sub,c,5*per)
    for i in range(1,101):
        f=f"FDR-{(i-1)//5+1:03}"; c="CITY-A" if i<=50 else "CITY-B"
        add(f"TR-{i:03}","TRANSFORMER",f,c,per,feeder_id=f,rated_kva=round(max(50,per*12.5),3) if i!=45 else max(500,per*12.5))
    for i in range(1,meter_count+1):
        t=(i-1)//per+1; f=(t-1)//5+1; c="CITY-A" if f<=10 else "CITY-B"
        # FDR-012: exactly 20% commercial, remaining household-like. Other feeders diverse.
        r=int(hashlib.sha256(f"{seed}|type|{i}".encode()).hexdigest()[:8],16)%100
        customer="COMMERCIAL" if r<22 else "INDUSTRIAL" if r<27 else "RESIDENTIAL"
        if f==12: customer="COMMERCIAL" if (i-1)%(5*per)%5==0 else "RESIDENTIAL"
        if i==142: customer="RESIDENTIAL"
        add(f"MTR-{i:05}","METER",f"TR-{t:03}",c,1,feeder_id=f"FDR-{f:03}",transformer_id=f"TR-{t:03}",gateway_id=f"GW-{t:03}",customer_type=customer)
    return Network(assets)

def topology_events(network,run,effective,ingestion):
    for a in network.assets:
        yield {**envelope(run,"ASSET_TOPOLOGY",a["asset_id"],effective,ingestion),**a,"effective_at":iso(effective)}
