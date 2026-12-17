"""Fast unit/fixture tests, independent of Docker and cloud credentials."""
import json
from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from simulator.common import Validator, iso, utc, timedelta, key_of, stable_uuid, read_lines
from simulator.topology import build_network
from simulator.series import LoadModel, meter_reading, feeder_reading
from simulator.prepare import prepare_run
from simulator.verify import verify_generated
from simulator.engine import Engine, validate_command
from simulator.astra_seed import projections, SCHEMAS

START = utc("2026-12-16T10:00:00Z")


class Collector:
    def __init__(self):
        self.rows = []
        self.validator = Validator()
    def emit(self, row):
        self.validator.validate(row)
        self.rows.append(row.copy())
    def flush(self):
        pass


class SimulatorTests(unittest.TestCase):
    def test_network_and_scale(self):
        n = build_network(1000, 42)
        self.assertEqual(n.counts(), {"CITY":2,"SUBSTATION":4,"FEEDER":20,"TRANSFORMER":100,"METER":1000})
        self.assertEqual(len(n.scope("FDR-008")), 50)
        self.assertEqual(len(n.scope("CITY-B")), 500)
        self.assertEqual(n.by_id["MTR-00142"]["customer_type"], "RESIDENTIAL")
        large = build_network(100000, 42)
        self.assertEqual(len(large.meters), 100000)
        self.assertEqual(len(large.scope("FDR-008")), 5000)
        with self.assertRaises(ValueError):
            build_network(101, 42)

    def test_normal_load_and_reconciliation(self):
        n = build_network(1000, 42)
        a = LoadModel(n, 42, START, 30)
        x = a.normal(START + timedelta(hours=3))
        self.assertEqual(x, LoadModel(n,42,START,30).normal(START + timedelta(hours=3)))
        self.assertAlmostEqual(sum(x[mid] for mid in n.scope("CITY-B")), 500, places=5)
        actual = sum(x[mid] for mid in n.scope("FDR-012"))
        row = feeder_reading(stable_uuid("test"), "FDR-012", START, actual, .06, iso(START))
        self.assertAlmostEqual(row["supplied_import_kwh"]*.94, actual, places=5)
        Validator().validate(row)

    def test_measurement_ids_and_key(self):
        run = stable_uuid("test")
        a = meter_reading(run,"MTR-00142",START,1.0,1,iso(START))
        b = meter_reading(run,"MTR-00142",START,1.0,1,iso(START))
        c = meter_reading(run,"MTR-00142",START,1.1,1,iso(START),revision=2)
        self.assertEqual(a,b)
        self.assertNotEqual(a["event_id"],c["event_id"])
        self.assertEqual(key_of(a),key_of(c))
        self.assertEqual(a["event_time"],"2026-12-16T10:30:00Z")
        Validator().validate(a)
        broken = dict(a,event_time=iso(START))
        with self.assertRaises(ValueError):
            Validator().validate(broken)

    def test_prepare_reproducible_and_projections(self):
        with TemporaryDirectory() as d:
            a,b = Path(d)/"a",Path(d)/"b"
            m = prepare_run(a,100,2,42,START,"fixture")
            self.assertEqual(m,prepare_run(b,100,2,42,START,"fixture"))
            self.assertEqual(m["history_counts"]["METER_READING"],9600)
            self.assertNotEqual(m["history_run_id"],m["run_id"])
            self.assertEqual(verify_generated(a,full_schema=True)["status"],"PASS")
            counts = Counter()
            for table,r in projections(a,True):
                cols,pk,ck = SCHEMAS[table]
                self.assertTrue(set(r)<=set(cols))
                self.assertTrue(all(k in r for k in list(pk)+list(ck)))
                counts[table]+=1
            self.assertEqual(counts["asset_metadata"],226)
            self.assertEqual(counts["assets_by_parent"],224)
            self.assertEqual(counts["meters_by_feeder"],100)
            self.assertEqual(counts["consumption_profiles"],m["profile_count"])
            with self.assertRaises(ValueError):
                prepare_run(a,100,2,42,START,"fixture")
            with (a/"reference/cities.json").open("a") as out:
                out.write(" ")
            with self.assertRaisesRegex(ValueError,"Checksum mismatch"):
                verify_generated(a)

    def test_scenario_validation(self):
        n=build_network(1000,42)
        for c in [
            {"scenario":"consumption_spike","target":"FDR-012"},
            {"scenario":"feeder_loss","target":"FDR-012","value":100},
            {"scenario":"duplicate_event","target":"MTR-00142","delay_minutes":1},
            {"scenario":"late_reading","target":"MTR-00142","delay_minutes":0},
            {"scenario":"power_restoration","target":"FDR-008","count":51},
            {"scenario":"consumption_spike","target":"MTR-00142","value":float("nan")},
        ]:
            with self.subTest(c=c),self.assertRaises(ValueError):
                validate_command(c,n)
        validate_command({"scenario":"gateway_failure","target":"GW-010","duration_intervals":2},n)

    def test_canonical_events(self):
        n=build_network(1000,42)
        pub=Collector();truth=[]
        run=stable_uuid("test")
        manifest={"run_id":run,"live_start":iso(START),"seed":42,"history_days":30}
        profiles=[{"asset_id":"CITY-B","day_type":"WEEKDAY","time_slot":26,"mean":1000}]
        now=[START]
        e=Engine(n,manifest,profiles,pub,truth.append,"global",lambda:iso(now[0]))
        plan=json.loads(Path("scenarios/canonical-demo.json").read_text())
        for minute in range(271):
            now[0]=START+timedelta(minutes=minute)
            e.step(now[0],[dict(c,command_id=str(i)) for i,c in enumerate(plan) if c["at_minute"]==minute],final=minute==270)
        rows={r["scenario"]:r for r in truth if r["scenario"]!="power_restoration"}
        self.assertEqual(rows["consumption_spike"]["observed_kwh"],8.7)
        loss=rows["feeder_loss"]
        self.assertEqual((loss["supplied_kwh"],loss["accounted_kwh"],loss["gross_loss_pct"],loss["residual_loss_pct"],loss["coverage_pct"]),(500,420,16,10,100))
        self.assertEqual(len(rows["feeder_outage"]["affected_meters"]),50)
        self.assertEqual([r["remaining_affected"] for r in truth if r["scenario"]=="power_restoration"],[4,0])
        self.assertFalse(rows["meter_offline"]["power_loss"])
        events=[r for r in pub.rows if r["event_type"]=="METER_EVENT"]
        self.assertEqual(Counter(r["event_kind"] for r in events),{"POWER_LOSS":50,"POWER_RESTORED":50})
        self.assertNotIn("MTR-00218",{r["meter_id"] for r in events})
        self.assertFalse(any(r["event_type"]=="METER_READING" and r["meter_id"]=="MTR-00218" and r["interval_start"]=="2026-12-16T11:30:00Z" for r in pub.rows))
        dup=[r for r in pub.rows if r["event_id"]==rows["duplicate_event"]["meter_event_id"]]
        self.assertEqual(len(dup),2);self.assertEqual(dup[0],dup[1])
        late=next(r for r in pub.rows if r["event_id"]==rows["late_reading"]["meter_event_id"])
        self.assertEqual(utc(late["ingestion_time"])-utc(late["event_time"]),timedelta(minutes=8))
        corr=[r for r in pub.rows if r["event_type"]=="METER_READING" and r["meter_id"]=="MTR-00142" and r["interval_start"]=="2026-12-16T13:30:00Z"]
        self.assertEqual([r["revision"] for r in corr],[1,2])
        self.assertNotEqual(corr[0]["event_id"],corr[1]["event_id"])
        self.assertAlmostEqual(corr[1]["import_kwh"],rows["correction"]["physical_kwh"])
        self.assertEqual(rows["demand_surge"]["observed_kw"],1350)
        self.assertEqual(len(e.delayed),0)

    def test_meter_clock_and_optional_scenarios(self):
        n=build_network(1000,42); pub=Collector();truth=[];now=[START]
        e=Engine(n,{"run_id":stable_uuid("extra"),"live_start":iso(START),"seed":42,"history_days":0},[],pub,truth.append,"meter",lambda:iso(now[0]))
        e.step(START,[{"scenario":"meter_tamper","target":"MTR-00142"},{"scenario":"low_voltage","target":"MTR-00218","value":190},{"scenario":"transformer_overload","target":"TR-045","value":120},{"scenario":"gateway_failure","target":"GW-001"}])
        self.assertEqual(len([r for r in pub.rows if r["event_type"]=="CLOCK_TICK"]),1000)
        e.clock_mode="global"
        for minute in range(1,31):
            now[0]=START+timedelta(minutes=minute)
            e.step(now[0],final=minute==30)
        tr=next(r for r in pub.rows if r["event_type"]=="TRANSFORMER_READING" and r["transformer_id"]=="TR-045")
        self.assertAlmostEqual(tr["apparent_power_kva"]/tr["rated_kva"],1.2,places=5)
        self.assertEqual(tr["temperature_c"],92)
        self.assertEqual(Counter(r["event_kind"] for r in pub.rows if r["event_type"]=="METER_EVENT"),{"TAMPER_ALERT":1,"LOW_VOLTAGE":1})
        self.assertFalse(any(r["event_type"]=="METER_READING" and r["meter_id"] in n.scope("GW-001") for r in pub.rows))
        tamper=next(r for r in truth if r["scenario"]=="meter_tamper")
        self.assertAlmostEqual(tamper["observed_kwh"],tamper["physical_kwh"]*.15,places=5)


if __name__=="__main__":
    unittest.main()
