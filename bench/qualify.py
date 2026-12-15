#!/usr/bin/env python3
"""Evaluate measured open-loop fleet windows. Estimates do not qualify."""
import argparse
import json
import pathlib

LIMITS = {
    "freshness_p99_ms": 10_000,
    "report_lag_p99_ms": 30_000,
    "error_fraction": 0.001,
}


def evaluate(window, target, minimum):
    required = ("seconds", "offered", "qualified", "duplicate_deliveries","freshness_p99_ms","report_lag_p99_ms",
        "error_fraction","losses","wrong_owner_bookings","imbalanced_journals","duplicate_economics",
        "rising_backlog","warmup_seconds","qualified_per_minute","oracle_sha256","dataset_sha256","cpu_headroom_pct","approved_cost_limit","cost_total")
    missing = [key for key in required if key not in window]
    if missing:
        return [f"missing {key}" for key in missing]
    problems = []
    if not window.get("observed") or window.get("mode") != "open-loop":
        problems.append("requires observed open-loop input")
    if window["seconds"] < minimum:
        problems.append("window too short")
    if window["warmup_seconds"] < 600:
        problems.append("warm-up shorter than ten minutes")
    minutes=window["qualified_per_minute"]
    if len(minutes)<minimum//60 or any(count<target*60 for count in minutes):
        problems.append("at least one steady minute falls below the target")
    if window["qualified"] / max(1,window["seconds"]) < target:
        problems.append("qualified goodput below target")
    if window["offered"] < window["qualified"] + window["duplicate_deliveries"]:
        problems.append("row counts cannot be reconciled")
    for key,limit in LIMITS.items():
        if window[key] > limit:
            problems.append(f"{key} exceeds {limit}")
    for key in ("losses","wrong_owner_bookings","imbalanced_journals","duplicate_economics","rising_backlog"):
        if window[key]:
            problems.append(f"{key} must be zero")
    for key in ("oracle_sha256","dataset_sha256"):
        value = window[key]
        if len(value)!=64 or any(c not in "0123456789abcdef" for c in value):
            problems.append(f"invalid {key}")
    if window["cpu_headroom_pct"] < 20:
        problems.append("writer CPU headroom under 20%")
    if window["cost_total"] > window["approved_cost_limit"]:
        problems.append("approved cost ceiling exceeded")
    return problems


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("windows",type=pathlib.Path)
    parser.add_argument("--target",type=int,choices=(1_000_000,5_000_000),default=1_000_000)
    args=parser.parse_args()
    windows=[json.loads(line) for line in args.windows.read_text().splitlines() if line]
    base_seconds=1_800
    evaluations=[{"id":window.get("run_id"),"problems":evaluate(window,args.target,base_seconds)} for window in windows]
    passed={entry["id"] for entry in evaluations if entry["id"] and not entry["problems"]}
    soak=any(w.get("kind")=="soak" and not evaluate(w,args.target,7_200) for w in windows)
    fault=any(w.get("kind")=="post-ack" and w.get("original_offset",-1)>=0 and w.get("replay_offset",-1)>w.get("original_offset",-1)
              and w.get("verified_frontier") and 0 <= w.get("recovery_seconds",-1) <= 120
              and not evaluate(w,args.target,base_seconds) for w in windows)
    qualified=len(passed)>=3 and (args.target==1_000_000 or soak and fault)
    print(json.dumps({"qualified":qualified,"target":args.target,"passing_runs":sorted(passed),
        "soak_passed":soak,"post_ack_fault_passed":fault,"windows":evaluations},indent=2))
    raise SystemExit(0 if qualified else 1)


if __name__ == "__main__":
    main()
