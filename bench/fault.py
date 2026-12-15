#!/usr/bin/env python3
"""Kill an isolated publisher after a real Kafka acknowledgement, then verify its replay."""
import json
import os
import pathlib
import subprocess
import sys
import tempfile
import time
import uuid


def psql(sql, env):
    configured = dict(env, PGPASSWORD=env.get("SETTLEMENT_DATABASE_PASSWORD",""))
    return subprocess.check_output(["psql",env["SETTLEMENT_DATABASE_URL"].removeprefix("jdbc:"),
        "-U",env["SETTLEMENT_DATABASE_USER"],"-XAtq","--set=ON_ERROR_STOP=1","-c",sql],env=configured,text=True).strip()


def ops(jar, env, *args):
    result = subprocess.check_output(["java","-jar",jar,"ops",*args],env=env,text=True)
    return [json.loads(line) for line in result.splitlines() if line.startswith("{")]


def main():
    env = os.environ.copy()
    if env.get("SETTLEMENT_ISOLATED_FAULT_TEST") != "true":
        raise SystemExit("Use a dedicated drill cell and export SETTLEMENT_ISOLATED_FAULT_TEST=true")
    jar = sys.argv[1]
    cell = env.get("SETTLEMENT_CELL","demo")
    if not all(c.isalnum() or c in ".-_" for c in cell):
        raise SystemExit("Invalid cell")
    event_data = psql(f"""SELECT id || '|' || journal_id FROM outbox WHERE cell_id='{cell}'
        AND destination='KAFKA' AND journal_id IS NOT NULL AND published_at IS NULL
        ORDER BY due_at,id LIMIT 1""",env)
    if not event_data:
        raise SystemExit("The drill needs an unpublished journal event")
    event, journal = event_data.split("|")
    uuid.UUID(event)
    journal = int(journal)
    with tempfile.TemporaryDirectory(prefix="settlement-fault-") as directory:
        path = pathlib.Path(directory)
        env.update(SETTLEMENT_TEST_FAULT_EVENT=event,SETTLEMENT_TEST_FAULT_DIRECTORY=directory,
                   SETTLEMENT_PUBLISHER_LEASE_SECONDS=env.get("SETTLEMENT_FAULT_LEASE_SECONDS","20"),SETTLEMENT_PUBLISHER_BATCH="1")
        with (path/"publisher.log").open("w") as log:
            worker = subprocess.Popen(["java","-jar",jar,"ops","publisher"],env=env,stdout=log,stderr=subprocess.STDOUT)
            barrier = path/"broker-ack.json"
            try:
                deadline = time.monotonic()+60
                first = None
                while first is None:
                    if barrier.exists():
                        try:
                            first = json.loads(barrier.read_text())
                        except json.JSONDecodeError:
                            pass
                    if worker.poll() is not None or time.monotonic()>deadline:
                        raise RuntimeError("Publisher failed to reach the acknowledged barrier: " + (path/"publisher.log").read_text()[-4000:])
                    if first is None:
                        time.sleep(0.05)
                ops(jar,env,"inspect-event",first["topic"],str(first["partition"]),str(first["offset"]),event)
                marker = psql(f"SELECT published_at IS NULL FROM outbox WHERE id='{event}'",env)
                if marker!="t":
                    raise RuntimeError("The outbox was acknowledged before the crash")
                worker.kill()
                exit_code = worker.wait(timeout=10)
            finally:
                if worker.poll() is None:
                    worker.kill()
                    worker.wait(timeout=10)
    env = os.environ.copy()
    start = time.monotonic()
    caught_up = None
    with subprocess.Popen(["java","-jar",jar,"ops","drain","main"],env=env,text=True,
                          stdout=subprocess.PIPE,stderr=subprocess.STDOUT) as drain:
        for line in drain.stdout:
            if line.startswith("{"):
                record = json.loads(line)
                if record.get("mismatches")==0 and record.get("projection_sha256"):
                    caught_up = time.monotonic()
                print(json.dumps(record,sort_keys=True),flush=True)
        if drain.wait()!=0 or caught_up is None:
            raise RuntimeError("Reporting did not reach the recovery frontier")
    replay = psql(f"SELECT generation || '|' || broker_receipt FROM outbox WHERE id='{event}' AND published_at IS NOT NULL",env)
    generation, receipt = replay.split("|")
    topic, partition, offset = receipt.rsplit(":",2)
    ops(jar,env,"inspect-event",topic,partition,offset,event)
    if topic!=first["topic"] or int(partition)!=first["partition"] or int(offset)<=first["offset"] or int(generation)<=first["generation"]:
        raise RuntimeError("The replay did not produce a second confirmed offset and lease generation")
    postings = int(psql(f"SELECT count(*) FROM journal WHERE id={journal}",env))
    inbox = int(psql(f"SELECT count(*) FROM reporting_inbox WHERE namespace='main' AND event_id='{event}'",env))
    if postings!=1 or inbox!=1:
        raise RuntimeError("The replay changed the economic or inbox identity")
    print(json.dumps(dict(first, replay_offset=int(offset), replay_generation=int(generation), worker_exit=exit_code,
        journal_count=postings,inbox_count=inbox,published_before_kill=False,recovery_seconds=caught_up-start,
        independent_proof_seconds=time.monotonic()-start),sort_keys=True))


if __name__ == "__main__":
    main()
