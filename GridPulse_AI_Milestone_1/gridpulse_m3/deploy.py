"""Deploy on the existing M1 session cluster; never rebuild or replace its images."""
import re, tempfile
from .common import *

JOB="m3-j08-archive"
BUILD_JAR=ROOT/"flink-jobs/vertical-slice/target/vertical-slice-3.0.0.jar"
DIST_JAR=ROOT/"flink-jobs/vertical-slice/dist/vertical-slice-3.0.0.jar"
ARCHIVE_STATE=ROOT/"runs/.m3/archive.json"
def provision():
    from confluent_kafka.admin import AdminClient,NewTopic
    a=AdminClient({"bootstrap.servers":HOST_KAFKA})
    md=a.list_topics(timeout=15)
    required=set(RAW+CURATED+(DLQ,))-{VCLOCK}
    require(not (required-set(md.topics)),"M1 topics missing; provision M1 first: "+",".join(sorted(required-set(md.topics))))
    if VCLOCK not in md.topics:
        a.create_topics([NewTopic(VCLOCK,num_partitions=6,replication_factor=1,config={"cleanup.policy":"delete","retention.ms":"604800000"})],request_timeout=15)[VCLOCK].result()
    md=a.list_topics(timeout=15)
    require(len(md.topics[VCLOCK].partitions)==6,"Validated clock topic must have 6 partitions")
    # Register same schema in existing registry; no wire framing.
    registry="http://localhost:"+os.getenv("REGISTRY_HOST_PORT","8081")
    s=(ROOT/"contracts/schemas/clock_tick_v1.schema.json").read_text()
    req=Request(registry+"/subjects/"+VCLOCK+"-value/versions",data=packed({"schemaType":"JSON","schema":s}).encode(),
       headers={"Content-Type":"application/vnd.schemaregistry.v1+json"},method="POST")
    with urlopen(req,timeout=20) as response:receipt=json.load(response)
    print("Provisioned/verified",VCLOCK,"registry schema ID",receipt.get("id"))

def submit(path,deployment="demo",restore=None):
    p=Path(path);rid=run_id(p)
    require(re.fullmatch(r"[a-z0-9-]{1,40}",deployment),"Invalid deployment ID")
    name="m3-j01-"+rid+"-"+deployment
    # One active J01 for selected run. Restart via checkpoint, not earliest-offset replay.
    require(not any(j["name"].startswith("m3-j01-"+rid+"-") and j["state"] not in {"CANCELED","FAILED","FINISHED"} for j in jobs()),"J01 already active for run")
    snap=p/"m3/reference-snapshot.json";s=read(snap)
    require(s["status"]=="PASS" and s["run_id"]==rid and s["manifest_sha256"]==sha((p/"manifest.json").read_bytes()),"Reference readiness missing or stale")
    jar=BUILD_JAR if BUILD_JAR.is_file() else DIST_JAR
    require(jar.is_file(),"Build first: make -f Makefile.m3 build")
    if jar==DIST_JAR:
        require(sha(jar.read_bytes())==DIST_JAR.with_suffix(".sha256").read_text().split()[0],"Packaged JAR checksum mismatch")
    jobfile=p/"m3/j01.json"
    if jobfile.exists():
        previous=read(jobfile)
        require(restore is not None and previous["deployment"]==deployment,"Existing deployment — use --restore with same deployment ID, or a NEW run namespace")
    dst="/tmp/gridpulse-m3-"+rid
    dc("cp",str(jar),"flink-jobmanager:"+dst+".jar")
    dc("cp",str(snap.resolve()),"flink-jobmanager:"+dst+".json")
    args=["exec","-T","flink-jobmanager","/opt/flink/bin/flink","run","-d"]
    if restore:args += ["-s",restore]
    args+=["-c","com.gridpulse.m3.VerticalSliceJob",dst+".jar",dst+".json",INTERNAL_KAFKA,deployment]
    r=dc(*args)
    j=until(lambda:active(name),"J01 discovered")
    write(jobfile,{"status":"SUBMITTED","run_id":rid,"deployment":deployment,"job_id":j["jid"],"name":name,"reference_sha256":sha(snap.read_bytes())})
    until(lambda:running(j["jid"]),"J01 RUNNING")
    ck=until(lambda:checkpoint(j["jid"]),"J01 durable checkpoint")
    require(ck["external_path"].startswith(("s3://","s3a://")),"Verify M1 durable S3 checkpoint configuration")
    print("J01 RUNNING:",j["jid"],"checkpoint",ck["id"],ck.get("external_path"))

def render_archive():
    # The source SQL is from the user's functioning M1 stack, including RustFS or MinIO settings.
    catalog_source=Path(os.getenv("M3_CATALOG_SQL",str(ROOT/"infrastructure/iceberg/smoke.sql")))
    text=catalog_source.read_text()
    match=re.search(r"CREATE\s+CATALOG\s+lake\s+WITH\s*\(.*?\)\s*;",text,re.S|re.I)
    require(match is not None,"M1 catalogue SQL not found; set M3_CATALOG_SQL to a file with CREATE CATALOG lake WITH (...)")
    require(re.fullmatch(r"[A-Za-z0-9_.:-]+",INTERNAL_KAFKA),"Invalid internal Kafka address")
    return (ROOT/"lakehouse/m3/archive.sql").read_text().replace("__CATALOG__",match.group(0)).replace("__KAFKA__",INTERNAL_KAFKA)
def archive(restore=None):
    require(not active(JOB),"Archive already running; use existing job")
    if ARCHIVE_STATE.exists():
        old=read(ARCHIVE_STATE)
        require(restore is not None,"Archive previously deployed; restore its durable checkpoint, not a fresh earliest replay unless you intentionally rebuild separately")
        require(not any(j["jid"]==old["job_id"] and j["state"] not in {"FINISHED","CANCELED","FAILED"} for j in jobs()),"Archive still active")
    else:require(restore is None,"Restore needs original archive deployment receipt")
    # SQL client submission from the same tested cluster; no new images.
    sql=render_archive()
    if restore:
        require(restore.startswith(("s3://","s3a://")) and "'" not in restore and "\n" not in restore,"Use verified S3 checkpoint path")
        sql="SET 'execution.savepoint.path' = '"+restore+"';\n"+sql
    # Unique job receipt by comparing before/after; no assumption about SQL-client display names.
    before={j["jid"] for j in jobs()}
    with tempfile.TemporaryDirectory() as tmp:
        file=Path(tmp)/"archive.sql";file.write_text(sql)
        dc("cp",str(file),"flink-jobmanager:/tmp/gridpulse-m3-archive.sql")
        result=dc("exec","-T","flink-jobmanager","/opt/flink/bin/sql-client.sh","-f","/tmp/gridpulse-m3-archive.sql",timeout=180)
        require("[ERROR]" not in result.stdout+result.stderr,"Flink SQL archive failed; inspect SQL client/JobManager logs")
    def discovered():
        new=[j for j in jobs() if j["jid"] not in before]
        return new[0] if len(new)==1 else None
    j=until(discovered,"single archive job discovered")
    write(ARCHIVE_STATE,{"job_id":j["jid"],"name":j["name"],"status":"SUBMITTED"})
    until(lambda:running(j["jid"]),"archive RUNNING")
    ck=until(lambda:checkpoint(j["jid"]),"archive checkpoint",timeout=240)
    require(ck["external_path"].startswith(("s3://","s3a://")),"Verify M1 durable S3 checkpoint configuration")
    # Install canonical views only when table metadata exists.
    install_views()
    print("J08 RUNNING:",j["jid"],"checkpoint",ck["id"],ck.get("external_path"))
def install_views():
    view_sql="\n".join(line for line in (ROOT/"lakehouse/m3/views.sql").read_text().splitlines() if not line.lstrip().startswith("--"))
    for stmt in view_sql.split(";"):
        if stmt.strip():trino(stmt)
    print("Trino archive views installed")
def status(path):
    for f in (Path(path)/"m3/j01.json",ARCHIVE_STATE):
        if f.exists():
            j=read(f);info=http("/jobs/"+j["job_id"])
            print(j["name"],j["job_id"],info["state"])
            ck=checkpoint(j["job_id"]);print("Checkpoint:",ck.get("external_path") if ck else None)
def cancel(path,which):
    f=Path(path)/"m3/j01.json" if which=="j01" else ARCHIVE_STATE
    j=read(f);ck=checkpoint(j["job_id"]);require(ck,"No durable completed checkpoint; refusing cancel")
    dc("exec","-T","flink-jobmanager","/opt/flink/bin/flink","cancel",j["job_id"])
    print("Cancel requested:",j["job_id"],"retained checkpoint:",ck["external_path"])
