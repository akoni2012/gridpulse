"""Local tests; no Docker, Kafka, or cloud credentials required."""
import json
import sys
import unittest
from pathlib import Path
from unittest.mock import patch
from xml.etree import ElementTree as ET
from importlib.util import spec_from_file_location, module_from_spec
ROOT=Path(__file__).resolve().parents[1]
spec=spec_from_file_location("m1", ROOT / "scripts/m1.py")
m=module_from_spec(spec); spec.loader.exec_module(m)

class InfrastructureTests(unittest.TestCase):
    def test_manifest(self):
        topics=m.manifest()
        names=[t["name"] for t in topics]
        self.assertEqual(len(names),len(set(names)))
        self.assertEqual(18,len([t for t in topics if t["name"].startswith("energy.")]))
        self.assertEqual(3,len([t for t in topics if t["name"].startswith("gridpulse.smoke.")]))
        self.assertEqual(2,len([t for t in topics if t["cleanup"]=="compact"]))
        for topic in topics:
            if topic["schema"]:
                self.assertTrue((ROOT/"contracts/schemas"/topic["schema"]).exists())
    def test_contract_fixtures(self):
        m.validate_contracts()
    def test_pinned_versions_align(self):
        v=json.loads((ROOT/"infrastructure/versions.json").read_text())
        pom=(ROOT/"flink-jobs/infra-smoke/pom.xml").read_text()
        ET.fromstring(pom)
        docker=(ROOT/"infrastructure/flink/Dockerfile").read_text()
        compose=(ROOT/"docker-compose.yml").read_text()
        for version in [v["flink"],v["flink_kafka_connector"]]:
            self.assertIn(version,pom)
            self.assertIn(version,docker)
        self.assertIn(v["iceberg_runtime"],docker)
        for key in ["kafka","schema_registry","rustfs","aws_cli","iceberg_rest_fixture","trino"]:
            self.assertIn(v[key],compose)
        self.assertNotIn(":latest",compose)
    def test_rustfs_health_accepts_non_json_body(self):
        with patch.object(m, "urlopen") as request:
            response = request.return_value.__enter__.return_value
            response.status = 200
            self.assertTrue(m.object_store_healthy())
            request.assert_called_once_with(m.OBJECT_STORE + "/health", timeout=5)
            response.read.assert_not_called()
    def test_rustfs_health_rejects_failure_status(self):
        with patch.object(m, "urlopen") as request:
            request.return_value.__enter__.return_value.status = 503
            self.assertFalse(m.object_store_healthy())
    def test_astra_opt_in_blocks_writes(self):
        with patch.dict(m.os.environ,{"ASTRA_DB_API_ENDPOINT":"https://example.invalid","ASTRA_DB_APPLICATION_TOKEN":"fake","ASTRA_DB_KEYSPACE":"gridpulse","ASTRA_SMOKE_ALLOW_WRITES":"no"}):
            with patch.object(m,"http") as request:
                with self.assertRaisesRegex(RuntimeError,"ASTRA_SMOKE_ALLOW_WRITES"):
                    m.astra_smoke()
                request.assert_not_called()
    def test_astra_probe_with_fake_paged_responses(self):
        # Fake API validates request sequence; does NOT prove remote Astra compatibility.
        store={}
        def fake(endpoint,payload=None,**kwargs):
            op,body=next(iter(payload.items()))
            if op=="listTables": return {"status":{"tables":[]}}
            if op=="createTable":
                self.assertEqual({"revision":-1},body["definition"]["primaryKey"]["partitionSort"])
                return {"status":{"ok":1}}
            if op in ("insertMany","insertOne"):
                for doc in body.get("documents",[body.get("document")]):
                    store[doc["revision"]]=doc
                return {"status":{"ok":1}}
            if op=="find":
                rows=sorted(store.values(),key=lambda r:r["revision"],reverse=True)
                if "revision" in body["filter"]:
                    rows=[r for r in rows if r["revision"]>=body["filter"]["revision"]["$gte"]]
                opt=body["options"]; start=20 if opt.get("pageState") else 0
                rows=rows[:opt.get("limit",len(rows))]
                return {"data":{"documents": rows[start:start+20], "nextPageState":"next" if len(rows)>start+20 else None}}
            self.fail("Unexpected command "+op)
        with patch.dict(m.os.environ,{"ASTRA_DB_API_ENDPOINT":"https://example.invalid","ASTRA_DB_APPLICATION_TOKEN":"fake","ASTRA_DB_KEYSPACE":"gridpulse","ASTRA_SMOKE_ALLOW_WRITES":"yes"}):
            with patch.object(m,"http",side_effect=fake),patch.object(m,"evidence") as e,patch("builtins.print"):
                m.astra_smoke()
                self.assertEqual(25,len(store))
                self.assertEqual("PASS",e.call_args.args[1]["status"])
    def test_checkpoint_state(self):
        with patch.object(m,"http",return_value={"latest":{"completed":{"id":1,"external_path":"s3://flink-state/checkpoints/x"}}}):
            self.assertEqual(1,m.checkpoint("job")["id"])
        with patch.object(m,"http",return_value={"latest":{"completed":{"id":1,"external_path":"file:///tmp/x"}}}):
            self.assertIsNone(m.checkpoint("job"))

if __name__=="__main__": unittest.main(verbosity=2)
