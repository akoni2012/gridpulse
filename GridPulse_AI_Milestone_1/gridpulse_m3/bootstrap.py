"""M3 readiness barrier: match retained Kafka references against the exact M2 manifest."""
from collections import Counter
import gzip, json
from pathlib import Path
from .common import *
from simulator.common import Validator, key_of, sha256, read_lines
from simulator.topology import Network

def expected_reference(path):
    p=Path(path);m=read(p/"manifest.json");rid=run_id(p);v=Validator()
    result={};topology=[]
    for topic,filename in ((TOPOLOGY,"reference/topology.jsonl"),(PROFILES,"reference/profiles.jsonl.gz")):
        require(sha256(p/filename)==m["sha256"][filename],"Reference checksum mismatch "+filename)
        items={}
        for r in read_lines(p/filename):
            v.validate(r)
            require(r["run_id"]==rid and r["effective_at"]==m["live_start"],"Reference run/time mismatch")
            key=key_of(r).encode()
            require(key not in items,"Duplicate reference key")
            items[key]=sha(packed(r).encode())
            if topic==TOPOLOGY:topology.append(r)
        result[topic]=items
    n=Network(topology)
    require(n.counts()==m["topology_counts"],"Topology counts mismatch")
    require(len(result[PROFILES])==m["profile_count"],"Profile count mismatch")
    return m,topology,result

def compare_snapshot(run,expected,records):
    found={topic:set() for topic in expected}
    for msg in records:
        if not belongs(msg,run):continue
        topic=msg.topic();key=msg.key()
        require(key in expected[topic],"Unexpected reference key in selected run")
        try:content=json.loads(msg.value())
        except (TypeError,ValueError) as e:raise RuntimeError("Malformed reference in selected run") from e
        require(sha(packed(content).encode())==expected[topic][key],"Reference content mismatch")
        found[topic].add(key)
    for topic,keys in expected.items():
        require(found[topic]==set(keys),f"Incomplete Kafka reference snapshot {topic}: {len(found[topic])}/{len(keys)}")
    return {t:len(s) for t,s in found.items()}

def bootstrap(path,timeout=300):
    p=Path(path);m,topology,expected=expected_reference(p)
    counts=compare_snapshot(m["run_id"],expected,scan((TOPOLOGY,PROFILES),timeout))
    snap={"status":"PASS","run_id":m["run_id"],"live_start":m["live_start"],"topology_count":len(topology),"profile_count":m["profile_count"],
          "reference_counts":counts,"manifest_sha256":sha((p/"manifest.json").read_bytes()),"checked_at":now(),"topology":topology}
    write(p/"m3/reference-snapshot.json",snap)
    print("PASS reference readiness:",counts)
    return snap
