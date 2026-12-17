import base64, json, os, tempfile, unittest
from pathlib import Path
from unittest.mock import Mock, patch
from collections import Counter
from gridpulse_m3 import bootstrap, common, astra, acceptance
from simulator.prepare import prepare_run
from simulator.common import utc, key_of
from simulator.series import meter_reading
from simulator.common import iso
from jsonschema import Draft202012Validator
class Message:
    def __init__(self,t,k,v,p=0,o=0):self.t=t;self.k=k;self.v=v;self.p=p;self.o=o
    def topic(self):return self.t
    def key(self):return self.k
    def value(self):return self.v
    def partition(self):return self.p
    def offset(self):return self.o
    def error(self):return None

class HostTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp=tempfile.TemporaryDirectory()
        cls.path=Path(cls.tmp.name)/"fixture"
        cls.manifest=prepare_run(cls.path,100,2,42,utc("2026-12-16T10:00:00Z"),"m3-test")
        cls.rid=cls.manifest["run_id"]
    @classmethod
    def tearDownClass(cls):cls.tmp.cleanup()
    def test_reference_complete_and_corrupt(self):
        from simulator.common import read_lines
        m,top,expected=bootstrap.expected_reference(self.path)
        msgs=[]
        for topic,name in ((common.TOPOLOGY,"topology.jsonl"),(common.PROFILES,"profiles.jsonl.gz")):
            for r in read_lines(self.path/"reference"/name):
                msgs.append(Message(topic,key_of(r).encode(),json.dumps(r).encode()))
        result=bootstrap.compare_snapshot(self.rid,expected,msgs)
        self.assertEqual(result[common.TOPOLOGY],226)
        self.assertEqual(result[common.PROFILES],m["profile_count"])
        with self.assertRaisesRegex(RuntimeError,"Incomplete"):
            bootstrap.compare_snapshot(self.rid,expected,msgs[1:])
        r=json.loads(msgs[0].v);r["expected_meter_count"]=999
        with self.assertRaisesRegex(RuntimeError,"content mismatch"):
            bootstrap.compare_snapshot(self.rid,expected,[Message(msgs[0].t,msgs[0].k,json.dumps(r).encode())]+msgs[1:])
    def test_fixture_scenarios_and_same_bytes(self):
        first,late,after,e=acceptance.cases(self.path)
        self.assertEqual(first[0]["payload_b64"],first[1]["payload_b64"])
        self.assertEqual(first[0]["payload_b64"],after[0]["payload_b64"])
        self.assertEqual(first[0]["source_id"],first[2]["source_id"])
        self.assertNotEqual(first[0]["source_id"],late[0]["source_id"])
        self.assertEqual(e["quiet_meter"],"MTR-00002")
        self.assertEqual(base64.b64decode(next(x for x in first if x["name"]=="malformed_utf8")["payload_b64"]),b'\xff\xfeinvalid-json')
    def row(self):
        r=meter_reading(self.rid,"MTR-00001",utc(self.manifest["live_start"]),8.7,1,self.manifest["live_start"])
        r.update(event_type="VALIDATED_METER_READING",source_event_id=r["event_id"],event_id="validated-example",
                 city_id="CITY-A",feeder_id="FDR-001",transformer_id="TR-001",customer_type="RESIDENTIAL",topology_version=1)
        return r
    def test_astra_projection_day_and_version(self):
        r=self.row();p=astra.meter_row(r)
        self.assertEqual(p["day"],r["interval_end"][:10]);self.assertEqual(p["revision"],1)
        self.assertEqual(p["event_id"],"validated-example")
        self.assertEqual(set(p),set(astra.COLS))
    def test_commit_only_after_insert(self):
        r=self.row();msg=Message(common.VMETER,(self.rid+"|MTR-00001").encode(),json.dumps(r).encode(),1,23)
        client=Mock();consumer=Mock()
        class TP:
            def __init__(self,t,p,o):self.topic=t;self.partition=p;self.offset=o;self.error=None
        from types import SimpleNamespace
        with patch.dict("sys.modules",{"confluent_kafka":SimpleNamespace(TopicPartition=TP)}):
            client.insert.side_effect=RuntimeError("failure")
            with self.assertRaises(RuntimeError):astra.process_batch([msg],self.rid,client,consumer,100)
            consumer.commit.assert_not_called()
            client.insert.side_effect=None;consumer.commit.return_value=[TP(common.VMETER,1,24)]
            self.assertEqual(astra.process_batch([msg],self.rid,client,consumer,100),1)
            self.assertEqual(consumer.commit.call_args.kwargs["offsets"][0].offset,24)
            self.assertFalse(consumer.commit.call_args.kwargs["asynchronous"])
    def test_budget_and_immutable_conflict(self):
        r=self.row();msg=Message(common.VMETER,(self.rid+"|MTR-00001").encode(),json.dumps(r).encode())
        client=Mock();consumer=Mock()
        from types import SimpleNamespace
        with patch.dict("sys.modules",{"confluent_kafka":SimpleNamespace(TopicPartition=Mock())}):
            with self.assertRaisesRegex(RuntimeError,"budget"):astra.process_batch([msg],self.rid,client,consumer,0)
            client.insert.assert_not_called();consumer.commit.assert_not_called()
            conflict=Message(msg.t,msg.k,json.dumps({**r,"import_kwh":99}).encode(),0,1)
            with self.assertRaisesRegex(RuntimeError,"Conflicting immutable"):astra.process_batch([msg,conflict],self.rid,client,consumer,5)
            client.insert.assert_not_called()
    def test_archive_template_keeps_working_catalog(self):
        from gridpulse_m3.deploy import render_archive
        with tempfile.TemporaryDirectory() as d:
            f=Path(d)/"catalog.sql";f.write_text("CREATE CATALOG lake WITH (\n'type'='iceberg',\n's3.endpoint'='http://rustfs:9000'\n);")
            with patch.dict(os.environ,{"M3_CATALOG_SQL":str(f)}):
                sql=render_archive()
                self.assertIn("http://rustfs:9000",sql);self.assertNotIn("__CATALOG__",sql);self.assertEqual(sql.count("CREATE CATALOG lake WITH"),1)
                self.assertIn("raw_payload BYTES",sql);self.assertIn("EXECUTE STATEMENT SET",sql)
                self.assertIn("energy.clock.validated.v1",sql)

if __name__=="__main__":unittest.main()
