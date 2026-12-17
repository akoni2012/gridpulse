from __future__ import annotations
import os
import time
from collections import Counter
from .common import *

class KafkaPublisher:
    def __init__(self,bootstrap,max_rate=0):
        from confluent_kafka import Producer
        from dotenv import load_dotenv
        load_dotenv(ROOT/".env")
        self.bootstrap=bootstrap or os.getenv("KAFKA_BOOTSTRAP_SERVERS") or f"localhost:{os.getenv('KAFKA_HOST_PORT','9092')}"
        self.producer=Producer({"bootstrap.servers":self.bootstrap,"enable.idempotence":True,"acks":"all",
          "message.timeout.ms":30000,"linger.ms":5,"compression.type":"lz4","queue.buffering.max.messages":100000,
          "allow.auto.create.topics":False})
        md=self.producer.list_topics(timeout=10)
        missing=[topic for topic,_ in TOPICS.values() if topic not in md.topics or md.topics[topic].error]
        require(not missing,"M1 topics missing/unavailable: "+", ".join(missing))
        self.validator=Validator();self.errors=[];self.counts=Counter();self.max_rate=max_rate;self.sent=0;self.t0=time.monotonic()
    def _ack(self,err,msg):
        if err:self.errors.append(str(err))
        else:self.counts[msg.topic()]+=1
    def emit(self,r):
        self.validator.validate(r)
        body=packed(r).encode(); topic=TOPICS[r["event_type"]][0];key=key_of(r).encode()
        if self.max_rate:
            wait=self.t0+self.sent/self.max_rate-time.monotonic()
            if wait>0:time.sleep(wait)
        deadline=time.monotonic()+35
        while True:
            try:
                self.producer.produce(topic,key=key,value=body,on_delivery=self._ack);break
            except BufferError:
                self.producer.poll(.2)
                if time.monotonic()>deadline:raise RuntimeError("Kafka producer queue remained full")
        self.sent+=1;self.producer.poll(0)
        if self.errors:raise RuntimeError("Kafka delivery failed: "+self.errors[0])
    def flush(self):
        remaining=self.producer.flush(40)
        if remaining or self.errors:raise RuntimeError(f"Kafka delivery failed; pending={remaining}; errors={self.errors[:3]}")
    def close(self):self.flush()

class FilePublisher:
    def __init__(self,path):
        self.path=Path(path);self.out=self.path.open("x",encoding="utf-8");self.validator=Validator();self.counts=Counter()
    def emit(self,r):
        self.validator.validate(r)
        topic=TOPICS[r["event_type"]][0];self.out.write(packed({"topic":topic,"key":key_of(r),"value":r})+"\n");self.counts[topic]+=1
    def flush(self):self.out.flush()
    def close(self):self.out.close()

def publish_reference(run_dir,pub):
    """Explicit bootstrap barrier: broker delivery ACKs, not consumer/state readiness."""
    for name in ("topology.jsonl","profiles.jsonl.gz"):
        for index,r in enumerate(read_lines(Path(run_dir)/"reference"/name),1):
            pub.emit(r)
            if index%1000==0:pub.flush()
        pub.flush()
