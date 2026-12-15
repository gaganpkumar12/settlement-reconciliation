#!/usr/bin/env python3
"""Compare fixed-workload completion across isolated PostgreSQL writers on one host."""
import argparse
import hashlib
import json
import os
import pathlib
import platform
import secrets
import socket
import statistics
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor


def call(args, env=None, log=None, timeout=300):
    proc = subprocess.run(args, env=env, text=True, stdout=subprocess.PIPE,
                          stderr=subprocess.STDOUT, timeout=timeout)
    if log is not None:
        log.write_text(proc.stdout)
    if proc.returncode:
        raise RuntimeError(f"{args[0]} failed ({proc.returncode})\n{proc.stdout[-3500:]}")
    return proc.stdout


def parallel(function, inputs):
    with ThreadPoolExecutor(max_workers=len(inputs)) as pool:
        return list(pool.map(function, inputs))


def wait_writer(env):
    deadline = time.monotonic() + 35
    sql_env = dict(env, PGPASSWORD=env["SETTLEMENT_DATABASE_PASSWORD"])
    args = ["psql", env["SETTLEMENT_DATABASE_URL"].removeprefix("jdbc:"),
            "-U", env["SETTLEMENT_DATABASE_USER"], "-XqAt", "-c", "SELECT 1"]
    while time.monotonic() < deadline:
        result = subprocess.run(args, env=sql_env, capture_output=True, text=True, timeout=5)
        if result.returncode == 0 and result.stdout.strip() == "1":
            return
        time.sleep(.25)
    raise RuntimeError(f"Writer never became ready: {env['SETTLEMENT_DATABASE_URL']}")


def native_writer(folder, env):
    folder.mkdir()
    data=folder/"data"
    password_file=folder/".pg-password"
    password_file.touch(mode=0o600)
    password_file.write_text(env["SETTLEMENT_DATABASE_PASSWORD"]+"\n")
    with socket.socket() as listener:
        listener.bind(("127.0.0.1",0))
        port=listener.getsockname()[1]
    try:
        call(["initdb","-D",str(data),"-U","settlement","--no-locale","--encoding=UTF8",
              "--auth-host=scram-sha-256","--auth-local=trust","--pwfile="+str(password_file)],
             env,folder/"init.log")
    finally:
        password_file.unlink()
    options=f"-h 127.0.0.1 -p {port} -k /tmp -c shared_buffers=64MB -c max_connections=32"
    call(["pg_ctl","-D",str(data),"-l",str(folder/"postgres.log"),"-w","-t","30","-o",options,"start"],env)
    return port,data


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("jar", type=pathlib.Path)
    parser.add_argument("output", type=pathlib.Path, help="New output directory")
    parser.add_argument("--families", type=int, default=250)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--writers", nargs="+", type=int, choices=[1,2,4], default=[1,2,4])
    parser.add_argument("--profile", choices=["uniform","skewed"], default="uniform")
    parser.add_argument("--image", default="postgres:18.6-alpine")
    parser.add_argument("--engine", choices=["docker","native"], default="docker")
    args = parser.parse_args()
    if not 8 <= args.families <= 4999 or args.repeats < 1 or len(set(args.writers))!=len(args.writers) or 1 not in args.writers:
        parser.error("Use 8–4999 families, at least one repeat and distinct writer counts including 1")
    out = args.output.resolve()
    out.mkdir(parents=True)
    jar = args.jar.resolve()
    java = ["java","-XX:ActiveProcessorCount=2","-Xms64m","-Xmx384m","-jar",str(jar),"ops"]
    root = pathlib.Path(__file__).resolve().parent
    prefix = "settlement-scale-" + secrets.token_hex(4)
    env = {key:value for key,value in os.environ.items() if not key.startswith("SETTLEMENT_")}
    env.update(SETTLEMENT_DATABASE_USER="settlement", SETTLEMENT_DATABASE_PASSWORD=secrets.token_hex(24),
               SETTLEMENT_KAFKA_BOOTSTRAP=os.getenv("SETTLEMENT_KAFKA_BOOTSTRAP","127.0.0.1:9092"),
               SETTLEMENT_DB_POOL="4", SETTLEMENT_IMPORT_CHUNK="500", SETTLEMENT_PUBLISHER_BATCH="256",
               SETTLEMENT_REPORT_BATCH="450", PGCONNECT_TIMEOUT="3")
    datasets = {}
    for count in args.writers:
        dataset = out/f"input-{count}"
        call([sys.executable,str(root/"generate.py"),str(dataset),"--families",str(args.families),
              "--cells",str(count),"--profile",args.profile,"--batch","1000"])
        datasets[count]=dataset
    def digest(path):
        return hashlib.sha256(path.read_bytes()).hexdigest()

    oracle_hashes={digest(dataset/"oracle.json") for dataset in datasets.values()}
    batch_hashes={tuple(digest(file) for file in sorted((dataset/"shuffled").glob("*.gz")))
                  for dataset in datasets.values()}
    if len(oracle_hashes)!=1 or len(batch_hashes)!=1:
        raise RuntimeError("Topologies must use identical economic input and an identical oracle")
    if args.engine=="docker":
        engine_id=call(["docker","image","inspect","--format","{{.Id}}",args.image]).strip()
        host=call(["docker","info","--format","{{.NCPU}} Docker CPUs, {{.MemTotal}} Docker bytes"]).strip()
        limits="1 Docker CPU and 512 MiB per writer, shared host and disk"
    else:
        engine_id=call(["postgres","--version"]).strip()
        host=f"{os.cpu_count()} logical host CPUs"
        limits="64 MiB shared buffers per native writer, shared host CPU and disk"
    runs=[]
    for repetition in range(args.repeats):
        order=args.writers if repetition%2==0 else list(reversed(args.writers))
        for count in order:
            trial=out/f"trial-{repetition+1}-{count}"
            trial.mkdir()
            dataset=datasets[count]
            cells=["demo"] if count==1 else [f"cell-{i:02}" for i in range(count)]
            writers=[]
            try:
                configs=[]
                for index,cell in enumerate(cells):
                    name=f"{prefix}-{repetition}-{count}-{index}"
                    if args.engine=="docker":
                        call(["docker","run","-d","--rm","--name",name,"--cpus","1","--memory","512m",
                              "-p","127.0.0.1::5432","-e","POSTGRES_USER=settlement","-e","POSTGRES_DB=settlement",
                              "-e","POSTGRES_PASSWORD",args.image,"-c","shared_buffers=64MB","-c","max_connections=32"],
                             dict(env,POSTGRES_PASSWORD=env["SETTLEMENT_DATABASE_PASSWORD"]))
                        writers.append(name)
                        port=call(["docker","port",name,"5432/tcp"]).strip().rsplit(":",1)[1]
                        database="settlement"
                    else:
                        port,writer=native_writer(trial/f"writer-{index}",env)
                        writers.append(writer)
                        database="postgres"
                    configs.append(dict(env,SETTLEMENT_CELL=cell,
                        SETTLEMENT_DATABASE_URL=f"jdbc:postgresql://127.0.0.1:{port}/{database}",
                        SETTLEMENT_KAFKA_TOPIC=name,SETTLEMENT_EVIDENCE_DIR=str(trial/f"evidence-{cell}"),
                        SETTLEMENT_OWNERSHIP_FILE=str(dataset/"ownership.json")))

                def prepare(index):
                    config=configs[index]
                    wait_writer(config)
                    call(java+["migrate"],config,trial/f"migrate-{index}.log")
                    if count>1:
                        call(java+["init-cell"],config,trial/f"init-{index}.log")

                def ingest(index):
                    path=dataset/"shuffled"
                    if count>1:
                        path/=cells[index]
                    call(java+["replay",str(path),"scale"],configs[index],trial/f"ingest-{index}.log")

                def project(index):
                    log=call(java+["drain","main"],configs[index],trial/f"drain-{index}.log")
                    records=[json.loads(line) for line in log.splitlines() if line.startswith("{")]
                    result=next(row for row in records if row.get("mismatches")==0 and row.get("projection_sha256"))
                    if result["cut_events"] <= 0:
                        raise RuntimeError("Projection test did not consume any events")
                    return result

                parallel(prepare,range(count))
                for index,config in enumerate(configs):
                    for attempt in range(3):
                        try:
                            call(java+["topic","6","1","1"],config,trial/f"topic-{index}-{attempt}.log")
                            break
                        except RuntimeError as error:
                            if attempt==2 or "UnknownTopicOrPartitionException" not in str(error):
                                raise
                            time.sleep(1)
                start=time.monotonic()
                parallel(ingest,range(count))
                ledger_elapsed=time.monotonic()-start
                projections=parallel(project,range(count))
                ready_elapsed=time.monotonic()-start

                verify=[sys.executable,str(root/"verify.py"),str(dataset/"oracle.json")]
                for cell,config in zip(cells,configs):
                    verify.extend(["--writer",cell+"="+config["SETTLEMENT_DATABASE_URL"]])
                oracle=json.loads(call(verify,env,trial/"oracle-verification.json"))
                row=dict(writers=count,repeat=repetition+1,offered=oracle["offered"],unique=oracle["unique"],
                         journals=oracle["journal_count"],ledger_seconds=ledger_elapsed,
                         reporting_ready_seconds=ready_elapsed,verified_rows_per_second=oracle["unique"]/ready_elapsed,
                         posting_key_sha256=oracle["posting_key_sha256"],all_projections_current=True,
                         kafka_events=sum(item["cut_events"] for item in projections))
                runs.append(row)
                print(json.dumps(row),flush=True)
                (out/"runs.json").write_text(json.dumps(runs,indent=2)+"\n")
            finally:
                for writer in writers:
                    cleanup=["docker","rm","-fv",writer] if args.engine=="docker" else [
                        "pg_ctl","-D",str(writer),"-w","-t","20","-m","fast","stop"]
                    subprocess.run(cleanup,capture_output=True,text=True,timeout=30)
    if len({item["posting_key_sha256"] for item in runs})!=1:
        raise RuntimeError("Economic effects diverged across topologies")
    summary=[]
    for count in sorted(args.writers):
        selected=[item for item in runs if item["writers"]==count]
        summary.append(dict(writers=count,median_ledger_seconds=statistics.median(r["ledger_seconds"] for r in selected),
                            median_reporting_ready_seconds=statistics.median(r["reporting_ready_seconds"] for r in selected),
                            median_verified_rows_per_second=statistics.median(r["verified_rows_per_second"] for r in selected)))
    baseline=summary[0]["median_verified_rows_per_second"]
    for item in summary:
        item["speedup"]=item["median_verified_rows_per_second"]/baseline
    report={"scope":"Fixed-workload local batch makespan. Independent PostgreSQL instances share one host and one Kafka broker.",
            "workload":args.profile,"host":f"{platform.system()} {platform.machine()}; {host}",
            "writer_limits":limits,"source_commit":call(["git","rev-parse","HEAD"]).strip(),
            "postgres_engine":args.engine,"postgres_build":engine_id,
            "oracle_sha256":next(iter(oracle_hashes)),"runs":runs,"summary":summary}
    (out/"comparison.json").write_text(json.dumps(report,indent=2)+"\n")
    print(json.dumps(summary,indent=2))


if __name__=="__main__":
    main()
