#!/usr/bin/env python3
"""Validate the local evidence packet and emit a public-safe proof manifest."""
import hashlib
import json
import pathlib
import subprocess
import sys


def parse(path):
    return [json.loads(line) for line in path.read_text().splitlines() if line.startswith("{")]


def main():
    directory=pathlib.Path(sys.argv[1])
    corpus=json.loads((directory/"seed-4217"/"manifest.json").read_text())
    verify=json.loads((directory/"verified.json").read_text())
    faults=parse(directory/"fault-proof.jsonl")
    projections=parse(directory/"projection-proof.jsonl")
    fault=next((f for f in faults if "replay_offset" in f),None)
    snapshot=next((p for p in projections if p.get("mismatches")==0 and p.get("projection_sha256")),None)
    if corpus["seed"]!=4217 or corpus["counts"]!={"offered":100000,"unique":85000,"duplicates":15000}:
        raise SystemExit("Seed or replay manifest differs from the portfolio")
    if (not verify.get("verified") or verify["unique"]!=85000 or verify["offered"]<100000 or
        verify["duplicate_economic_effects"] or verify["imbalanced_journals"]):
        raise SystemExit("No independently passing 100k corpus proof")
    if not fault or not snapshot or fault["offset"]>=fault["replay_offset"] or fault["published_before_kill"]:
        raise SystemExit("Missing confirmed broker crash or reporting proof")
    artifacts=["seed-4217/manifest.json","verified.json","fault-proof.jsonl","projection-proof.jsonl"]
    commit=subprocess.run(["git","rev-parse","--verify","HEAD"],capture_output=True,text=True).stdout.strip()
    report={"source_git_sha":commit or None,"proof":"verified local portfolio",
            "artifacts":{name:hashlib.sha256((directory/name).read_bytes()).hexdigest() for name in artifacts},
            "posting_key_sha256":verify["posting_key_sha256"],"projection_sha256":snapshot["projection_sha256"],
            "recovery_seconds":fault["recovery_seconds"],"offered":verify["offered"],"unique":verify["unique"],
            "cloud_capacity":"unqualified"}
    (directory/"proof-manifest.json").write_text(json.dumps(report,indent=2)+"\n")
    print(json.dumps(report,indent=2))


if __name__=="__main__":
    main()
