#!/usr/bin/env python3
"""Rehearse the interview against the real API, ledger and broker on a disposable local database."""
import argparse
import hashlib
import json
import os
import pathlib
import re
import secrets
import signal
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[1]


def check(condition, message):
    if not condition:
        raise RuntimeError(message)


def run(args, env, timeout=60):
    return subprocess.check_output(args, env=env, cwd=ROOT, stderr=subprocess.STDOUT, text=True, timeout=timeout)


def wait_for(predicate, label, seconds=25):
    deadline=time.monotonic()+seconds
    while time.monotonic()<deadline:
        result=predicate()
        if result:
            return result
        time.sleep(.2)
    raise RuntimeError(f"Timed out waiting for {label}")


def spotlight(java, env, result_dir, pause):
    # Choose an ephemeral loopback port for this isolated API process.
    with socket.socket() as listener:
        listener.bind(("127.0.0.1",0))
        port=listener.getsockname()[1]
    env=dict(env,SETTLEMENT_HTTP_PORT=str(port))
    tokens={role:secrets.token_hex(24) for role in ["WRITE","READ","REVIEW"]}
    env.update({f"SETTLEMENT_{role}_TOKEN":token for role,token in tokens.items()})
    base=f"http://127.0.0.1:{port}"

    def request(path,role="READ",data=None,key=None):
        headers={"Authorization":f"Bearer {tokens[role]}"}
        if data is not None:
            headers.update({"Idempotency-Key":key,"Content-Type":"application/octet-stream"})
        req=urllib.request.Request(base+path,data=data,headers=headers)
        try:
            with urllib.request.urlopen(req,timeout=3) as resp:
                return resp.status,resp.read()
        except urllib.error.HTTPError as error:
            return error.code,error.read()

    def ready():
        if server.poll() is not None:
            raise RuntimeError(f"Local API stopped. Inspect {result_dir/'api.log'}")
        try:
            return request("/actuator/health")[0]==200
        except OSError:
            return False

    deposit="/v1/deposits/B-2/explanation"

    def current(variance):
        status,body=request(deposit)
        data=json.loads(body)
        if status==200 and data.get("leg_variance_cents")==variance and data["freshness"]["status"]=="CURRENT":
            return data

    def post(payload,key):
        status,body=request("/v1/imports?authority=BANK","WRITE",payload,key)
        check(status==202,f"Expected fresh import receipt, saw {status}")
        manifest=json.loads(body)["id"]

        def complete():
            status,body=request(f"/v1/imports/{manifest}")
            data=json.loads(body)
            if status==200 and data["status"]=="COMPLETE":
                return data
        return wait_for(complete,key)

    with (result_dir/"api.log").open("w") as logs:
        server=subprocess.Popen(java,env=env,cwd=ROOT,stdout=logs,stderr=subprocess.STDOUT)
        try:
            wait_for(ready,"the API",45)
            short=wait_for(lambda:current(-100),"the initial Kafka projection")
            check(short["observed_cents"]==2600 and short["expected_leg_cents"]==2700 and short["reason"]=="SHORT_RECEIPT",
                  "The live starting snapshot does not match B-2")
            print(f"1  B-2 starts $1.00 short.   Expected $27.00 | Bank recorded $26.00 | Version {short['version']}",flush=True)
            exact=None
            sources=set()
            for item in short["evidence"]:
                status,raw=request(f"/v1/evidence/{item['evidence_id']}","REVIEW")
                check(status==200 and hashlib.sha256(raw).hexdigest()==item["row_sha256"],"Raw evidence hash did not match")
                sources.add(item["authority"])
                if json.loads(raw)["source_id"]=="B-2":
                    exact=(item,raw)
            check(sources=={"PAYMENT","PROCESSOR","BANK"} and exact is not None,"Expected three origins and original bank row")
            item,raw=exact
            (result_dir/"B-2-source.json").write_bytes(raw)
            (result_dir/"B-2-before.json").write_text(json.dumps(short,indent=2)+"\n")
            limited=request(f"/v1/evidence/{item['evidence_id']}")[0]
            check(limited==403,"The finance read role accessed raw evidence")
            print(f"   Evidence hashes verified for {', '.join(sorted(sources))}. Bank record {json.loads(raw)['source_id']}: {json.loads(raw)['amount_cents']} cents.",flush=True)
            if pause:
                input("   Press Enter to submit the late receipt. ")

            late={"kind":"BANK","source_id":"B-3","leg_id":"L-2","amount_cents":100,"currency":"USD",
                  "merchant":"merchant-A","destination":"bank-A","occurred_at":"2026-01-03T09:00:00Z"}
            payload=(json.dumps(late)+"\n").encode()
            accepted=post(payload,"live-late-bank-receipt")
            check(accepted["accepted_rows"]==1,"The new bank receipt did not apply")
            settled=wait_for(lambda:current(0),"the restated projection")
            historical_status,historical_body=request(f"{deposit}?version={short['version']}")
            historical=json.loads(historical_body)
            check(historical_status==200 and historical["leg_variance_cents"]==-100 and
                  settled["observed_cents"]==2600 and settled["version"]>short["version"],
                  "History or original source amount changed")
            (result_dir/"B-2-after.json").write_text(json.dumps(settled,indent=2)+"\n")
            (result_dir/"B-2-historical.json").write_text(json.dumps(historical,indent=2)+"\n")
            print(f"2  B-3 brings in $1.00.    Residual $0.00 | B-2 still $26.00 | Version {settled['version']}",flush=True)
            print(f"   Historical version {short['version']} still shows the original $1.00 shortfall.",flush=True)
            if pause:
                input("   Press Enter to deliver B-3 again under a different import key. ")

            replay=post(payload,"live-replay-of-bank-receipt")
            check(replay["duplicate_rows"]==1 and replay["accepted_rows"]==0,"The second delivery did not deduplicate")
            ledger=run(["psql",env["SETTLEMENT_DATABASE_URL"].removeprefix("jdbc:"),
                "-U","settlement","-XAtq","--set=ON_ERROR_STOP=1","-c","""
                SELECT count(*) FROM journal WHERE economic_effect_key='bank:sim-bank:B-3:recognized';
                SELECT count(*) FROM (SELECT journal_id FROM journal_line GROUP BY journal_id HAVING SUM(signed_cents)<>0) broken;
                """],env).splitlines()
            check(ledger==["1","0"],"Independent SQL found a duplicate cash posting or an imbalanced journal")
            print("3  B-3 arrives again.      1 duplicate delivery | 1 B-3 cash posting | 0 imbalanced journals",flush=True)
            (result_dir/"spotlight.json").write_text(json.dumps(dict(verified=True, initial_shortfall_cents=100,
                final_shortfall_cents=0, original_receipt_cents=2600, old_version=short["version"],
                new_version=settled["version"], evidence_authorities=sorted(sources), bank_row_sha256=item["row_sha256"],
                duplicate_deliveries=replay["duplicate_rows"], cash_postings=1, imbalanced_journals=0),indent=2)+"\n")
        finally:
            server.terminate()
            try:
                server.wait(timeout=8)
            except subprocess.TimeoutExpired:
                server.kill()
                server.wait()


def crash(java, env):
    command=[sys.executable,str(ROOT/"bench/fault.py"),java[-1]]
    config=dict(env,SETTLEMENT_ISOLATED_FAULT_TEST="true",SETTLEMENT_FAULT_LEASE_SECONDS="8")
    with subprocess.Popen(command,env=config,cwd=ROOT,text=True,stdout=subprocess.PIPE,
                          stderr=subprocess.STDOUT,start_new_session=True) as process:
        try:
            output,_=process.communicate(timeout=90)
        except BaseException:
            if process.poll() is None:
                os.killpg(process.pid,signal.SIGKILL)
            process.wait()
            raise
        if process.returncode:
            raise subprocess.CalledProcessError(process.returncode,command,output=output)
        return output


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scene",choices=["spotlight","fault"])
    parser.add_argument("--pause",action="store_true")
    parser.add_argument("--jar",type=pathlib.Path,default=ROOT/"target/settlement-reconciliation-1.0.0-SNAPSHOT.jar")
    parser.add_argument("--output",type=pathlib.Path,default=ROOT/"results")
    args=parser.parse_args()
    kafka=os.getenv("SETTLEMENT_KAFKA_BOOTSTRAP","127.0.0.1:9092")
    if not re.fullmatch(r"(?:127[.]0[.]0[.]1|localhost):[1-9][0-9]{0,4}",kafka):
        parser.error("Use an isolated Kafka broker on loopback")
    try:
        pg_port=int(os.getenv("SETTLEMENT_INTERVIEW_PG_PORT","5432"))
    except ValueError:
        parser.error("SETTLEMENT_INTERVIEW_PG_PORT must be numeric")
    if not 1<=pg_port<=65535:
        parser.error("Invalid local PostgreSQL port")
    suffix=secrets.token_hex(5)
    db=f"interview_{suffix}"
    result_dir=args.output.resolve()/db
    result_dir.mkdir(parents=True)
    env={key:value for key,value in os.environ.items() if not key.startswith("SETTLEMENT_")}
    env.update(SETTLEMENT_DATABASE_USER="settlement",SETTLEMENT_DATABASE_PASSWORD="settlement-dev-database-password",
               PGPASSWORD="settlement-dev-database-password",SETTLEMENT_DATABASE_URL=f"jdbc:postgresql://127.0.0.1:{pg_port}/{db}",
               SETTLEMENT_EVIDENCE_DIR=str(result_dir/"evidence"),SETTLEMENT_KAFKA_TOPIC="interview-"+suffix,
               SETTLEMENT_KAFKA_BOOTSTRAP=kafka)
    postgres=f"postgresql://127.0.0.1:{pg_port}/postgres"
    java=["java","-jar",str(args.jar.resolve())]
    run(["createdb","--maintenance-db="+postgres,"-U","settlement",db],env)
    try:
        print(f"Preparing a fresh local fixture. Logs and evidence: {result_dir}",flush=True)
        for name,command in [("migrate",["migrate"]),("topic",["topic","6","1","1"]),("seed",["seed"])]:
            for attempt in range(3):
                try:
                    (result_dir/f"{name}.log").write_text(run(java+["ops"]+command,env))
                    break
                except subprocess.CalledProcessError as error:
                    if name!="topic" or attempt==2 or "UnknownTopicOrPartitionException" not in error.stdout:
                        raise
                    time.sleep(1)
        if args.scene=="spotlight":
            spotlight(java,env,result_dir,args.pause)
        else:
            if args.pause:
                input("Fixture ready. Press Enter to crash the publisher after Kafka acknowledges the event. ")
            print("Watching for Kafka acknowledgment, then killing the publisher before it marks the outbox row sent.",flush=True)
            proof=crash(java,env)
            (result_dir/"fault.jsonl").write_text(proof)
            result=json.loads(proof.strip().splitlines()[-1])
            print(f"Same event {result['event_id']} on partition {result['partition']}.",flush=True)
            print(f"Offsets {result['offset']} → {result['replay_offset']} | lease generations "
                  f"{result['generation']} → {result['replay_generation']}",flush=True)
            print(f"{result['journal_count']} ledger journal | {result['inbox_count']} reporting inbox row | "
                  f"{result['recovery_seconds']:.1f}s to current reporting",flush=True)
    except subprocess.CalledProcessError as error:
        parser.exit(1, error.stdout or str(error))
    except (RuntimeError,TimeoutError) as error:
        parser.exit(1,f"{error}\n")
    finally:
        run(["dropdb","--maintenance-db="+postgres,"-U","settlement",db],env)


if __name__=="__main__":
    main()
