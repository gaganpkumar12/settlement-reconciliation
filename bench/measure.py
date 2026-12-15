#!/usr/bin/env python3
"""Run repeatable local PostgreSQL experiments. Provisioning and runtime configuration stay explicit."""
import argparse
import json
import math
import os
import pathlib
import statistics
import subprocess
import sys
import time
import uuid


def invoke(argv, env, target=None):
    result=subprocess.run(argv,env=env,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True)
    if target:
        pathlib.Path(target).write_text(result.stdout)
    if result.returncode:
        raise RuntimeError(f"{argv[0]} failed ({result.returncode}): {result.stdout[-2500:]}")
    return result.stdout


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("mode",choices=["cell","fleet"])
    parser.add_argument("jar")
    parser.add_argument("output",type=pathlib.Path)
    parser.add_argument("--families",type=int,default=81)
    parser.add_argument("--cells",type=int,default=2)
    parser.add_argument("--repeats",type=int,default=3)
    parser.add_argument("--profiles",nargs="+",default=["uniform","skewed","one-hot"],choices=["uniform","skewed","one-hot"])
    parser.add_argument("--chunks",nargs="+",type=int,default=[100,500,1000])
    args=parser.parse_args()
    if args.repeats<1 or not 2<=args.cells<=32:
        parser.error("Expected a repeat count and 2–32 fleet cells")
    out=args.output.resolve()
    out.mkdir(parents=True,exist_ok=True)
    root=pathlib.Path(__file__).resolve().parent
    jar=str(pathlib.Path(args.jar).resolve())
    cell_count=1 if args.mode=="cell" else args.cells
    database=os.getenv("SETTLEMENT_DATABASE_URL","jdbc:postgresql://127.0.0.1:5432/settlement")
    base=database.rsplit("/",1)[0]
    env=dict(os.environ,PGPASSWORD=os.getenv("SETTLEMENT_DATABASE_PASSWORD",""),
             PGUSER=os.getenv("SETTLEMENT_DATABASE_USER","settlement"),SETTLEMENT_MEASURE_CHUNKS="true")
    all_results=[]

    def sql(url,query):
        return invoke(["psql",url.removeprefix("jdbc:"),"-XAtq","--set=ON_ERROR_STOP=1","-c",query],env).strip()

    for profile in args.profiles if args.mode=="cell" else ["uniform"]:
        dataset=out/profile
        invoke([sys.executable,str(root/"generate.py"),str(dataset),"--families",str(args.families),
                "--cells",str(cell_count),"--profile",profile],env)
        expected=json.loads((dataset/"oracle.json").read_text())
        for chunk in args.chunks if args.mode=="cell" else [args.chunks[0]]:
            for repetition in range(args.repeats if args.mode=="cell" else 1):
                short=uuid.uuid4().hex[:10]
                name=f"settlement_bench_{short}"
                url=base+"/"+name
                sql(base+"/postgres",f"CREATE DATABASE {name}")
                evidence=out/f"raw-{short}"
                actual=dict(env,SETTLEMENT_DATABASE_URL=url,SETTLEMENT_EVIDENCE_DIR=str(evidence),
                    SETTLEMENT_IMPORT_CHUNK=str(chunk))
                java=["java","-jar",jar,"ops"]
                invoke(java+["migrate"],actual)
                first_wal=sql(url,"SELECT pg_current_wal_insert_lsn()")
                if cell_count==1:
                    cells=["demo"]
                    ops=[(actual,dataset/"shuffled")]
                else:
                    ownership=str(dataset/"ownership.json")
                    cells=[f"cell-{i:02}" for i in range(cell_count)]
                    ops=[]
                    for cell in cells:
                        routed=dict(actual,SETTLEMENT_CELL=cell,SETTLEMENT_OWNERSHIP_FILE=ownership)
                        invoke(java+["init-cell"],routed)
                        ops.append((routed,dataset/"shuffled"/cell))
                start=time.monotonic()
                from concurrent.futures import ThreadPoolExecutor
                with ThreadPoolExecutor(max_workers=cell_count) as executor:
                    jobs=[executor.submit(invoke,java+["replay",str(path),"measure"],config,
                                            out/f"{profile}-{chunk}-{repetition}-{i}.log")
                          for i,(config,path) in enumerate(ops)]
                    loads=[job.result() for job in jobs]
                elapsed=time.monotonic()-start
                wal=int(sql(url,f"SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'{first_wal}'::pg_lsn)::bigint"))
                footprint=int(sql(url,"SELECT pg_database_size(current_database())"))
                verify_path=out/f"{profile}-{chunk}-{repetition}-oracle.json"
                invoke([sys.executable,str(root/"verify.py"),str(dataset/"oracle.json"),"--cells",",".join(cells)],
                    actual,verify_path)
                expected_unique=expected["counts"]["unique"]
                timings=[]
                for load in loads:
                    for line in load.splitlines():
                        if line.startswith("{"):
                            item=json.loads(line)
                            if item.get("type")=="chunk_commit":
                                timings.append(item["milliseconds"])
                timings.sort()
                detail={"verified":True,"mode":"local_database_ingest","profile":profile,"cells":cells,"chunk":chunk,
                        "samples":len(timings),"chunk_transaction_p95_ms":timings[math.ceil(.95*len(timings))-1] if timings else None,
                        "elapsed_seconds":elapsed,"offered":expected["counts"]["offered"],"unique":expected_unique,
                        "verified_unique_rows_per_second":expected_unique/elapsed,"wal_bytes_per_unique":wal/expected_unique,
                        "database_bytes":footprint,"db":name,"repetition":repetition}
                print(json.dumps(detail,sort_keys=True),flush=True)
                all_results.append(detail)
                # Only remove a disposable database that this invocation created and independently verified.
                sql(base+"/postgres",f"DROP DATABASE {name}")
    groups={}
    for item in all_results:
        key=(item["profile"],item["chunk"])
        groups.setdefault(key,[]).append(item["verified_unique_rows_per_second"])
    summary=[{"profile":key[0],"chunk":key[1],"median_unique_rows_per_second":statistics.median(samples),
              "runs":len(samples)} for key,samples in sorted(groups.items())]
    result={"runs":all_results,"summary":summary,"scope":"local ingest and PostgreSQL with independent oracle",
            "qualification_status":"unqualified","baseline_wal_is_cluster_wide":True}
    (out/"comparison.json").write_text(json.dumps(result,indent=2)+"\n")


if __name__=="__main__":
    main()
