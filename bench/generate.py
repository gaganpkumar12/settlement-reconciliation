#!/usr/bin/env python3
"""Generate deterministic simulated evidence and an independently assembled accounting oracle."""
import argparse
import collections
import gzip
import hashlib
import json
import pathlib
import random

CAPTURE_AT = "2026-01-02T10:00:00Z"
REFUND_AT = "2026-01-02T11:00:00Z"
PROCESS_AT = "2026-01-02T13:00:00Z"
BANK_AT = "2026-01-03T09:00:00Z"


def packed(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def generate(seed, families, profile, cells):
    randomizer = random.Random(seed)
    authorities = collections.defaultdict(list)
    expected = {"keys": [], "balances": collections.Counter(), "legs": {}, "banks": {},
                "payouts": {}, "pending": [], "reviews": collections.Counter()}
    routes = {}
    cohort_of = {}

    def row(kind, source_id, merchant, amount, at, **fields):
        source = dict(kind=kind, source_id=source_id, merchant=merchant, amount_cents=amount,
                      currency="USD", occurred_at=at, **fields)
        authorities[kind].append(source)
        return source

    def book(key, debit, credit, cents):
        assert cents > 0
        expected["keys"].append(key)
        expected["balances"][debit] += cents
        expected["balances"][credit] -= cents

    total_payments, total_refunds = 6 * (families + 1), 2 * (families + 1)
    groups = [[] for _ in range(families - 1)]
    for sequence in range(1, total_payments):
        groups[(sequence - 1) % (families - 1)].append(sequence)

    for index in range(families):
        if index == 0:
            merchant, destination, payout = "merchant-A", "bank-A", "PO-001"
        else:
            cohort = index % max(2, 256)
            if profile == "one-hot" or profile == "skewed" and index % 10 < 8:
                cohort = 0
            merchant, destination, payout = f"merchant-{cohort:03}", f"bank-{cohort:03}", f"PO-S{index:05}"
        routes.setdefault(merchant, "demo" if cells == 1 else f"cell-{len(routes) % cells:02}")
        cohort_of[payout] = routes[merchant]
        subtotal = 0
        entries = [0] if index == 0 else groups[index - 1]
        for sequence in entries:
            cents = 10_000 if sequence == 0 else randomizer.randrange(6_000, 17_000)
            payment = "P-001" if sequence == 0 else f"P-S{sequence:06}"
            row("CAPTURE", payment, merchant, cents, CAPTURE_AT, payment_id=payment, payout_id=payout)
            book(f"capture:sim-payment:{payment}:recognized", "PROCESSOR_RECEIVABLE", "MERCHANT_PAYABLE", cents)
            row("CONFIRM_CAPTURE", f"SC-{sequence:06}", merchant, cents, PROCESS_AT,
                reference_id=payment, payment_id=payment, payout_id=payout)
            subtotal += cents
            if sequence < total_refunds:
                refund = "R-001" if sequence == 0 else f"R-S{sequence:06}"
                returned = 2_000 if sequence == 0 else randomizer.randrange(250, 2_300)
                row("REFUND", refund, merchant, returned, REFUND_AT, payment_id=payment)
                book(f"refund:sim-payment:{refund}:recognized", "MERCHANT_PAYABLE", "PROCESSOR_RECEIVABLE", returned)
                subtotal -= returned
                if sequence == 0:
                    row("CONFIRM_REFUND", "SR-001", merchant, returned, PROCESS_AT,
                        reference_id=refund, payment_id=payment, payout_id=payout)
        fee = "F-001" if index == 0 else f"F-S{index:05}"
        fee_cents = 300 if index == 0 else randomizer.randrange(100, 800)
        row("FEE", fee, merchant, fee_cents, PROCESS_AT, payout_id=payout)
        book(f"fee:sim-processor:{fee}:recognized", "MERCHANT_PAYABLE", "PROCESSOR_RECEIVABLE", fee_cents)
        subtotal -= fee_cents
        book(f"payout:{payout}:transit", "PAYOUT_IN_TRANSIT", "PROCESSOR_RECEIVABLE", subtotal)
        if index == 0:
            legs = [("PL-1", "L-1", "B-1", 5_000, 5_000), ("PL-2", "L-2", "B-2", 2_700, 2_600)]
        else:
            actual = subtotal + (50 if index % 191 == 0 else -75 if index % 137 == 0 else 0)
            legs = [(f"PL-S{index:05}", f"L-S{index:05}", f"B-S{index:05}", subtotal, actual)]
        pending = index > 0 and index % 499 == 0
        expected["payouts"][payout] = {"expected": subtotal, "allocated": 0}
        for payout_source, leg, bank, expectation, actual in legs:
            row("PAYOUT", payout_source, merchant, expectation, PROCESS_AT, payout_id=payout,
                leg_id=leg, destination=destination, payout_cents=subtotal)
            reference = f"MISSING-{index:05}" if pending else leg
            row("BANK", bank, merchant, actual, BANK_AT, leg_id=reference, destination=destination)
            book(f"bank:sim-bank:{bank}:recognized", "BANK_CASH", "UNAPPLIED_BANK_RECEIPT", actual)
            allocated = 0 if pending else min(expectation, actual)
            if allocated:
                book(f"allocation:{bank}:{leg}", "UNAPPLIED_BANK_RECEIPT", "PAYOUT_IN_TRANSIT", allocated)
            if pending:
                expected["pending"].append(f"LEG:{reference}:sim-bank:{bank}")
            elif actual != expectation:
                expected["reviews"]["SHORT_RECEIPT" if actual < expectation else "OVER_RECEIPT"] += 1
            expected["legs"][leg] = [expectation, allocated]
            expected["banks"][bank] = [actual, allocated]
            expected["payouts"][payout]["allocated"] += allocated

    canonical = [source for kind in ("CAPTURE", "REFUND", "CONFIRM_CAPTURE", "CONFIRM_REFUND", "FEE", "PAYOUT", "BANK")
                 for source in authorities[kind]]
    duplicate_count = round(len(canonical) * 3 / 17)
    repeats = randomizer.sample(canonical, duplicate_count)
    canonical += repeats
    shuffled = canonical.copy()
    randomizer.shuffle(shuffled)
    if families >= 4_999:
        assert len(canonical) == 100_000
        assert sum(map(len, authorities.values())) == 85_000
        assert (len(authorities["CAPTURE"]), len(authorities["REFUND"]), len(authorities["PAYOUT"]), len(authorities["BANK"])) == (30000, 10000, 5000, 5000)
    expected["counts"] = {"offered": len(canonical), "unique": sum(map(len, authorities.values())), "duplicates": duplicate_count}
    expected["source_counts"] = {kind: len(rows) for kind, rows in authorities.items()}
    expected["keys"].sort()
    expected["pending"].sort()
    late = {}
    for name, rows in {"canonical": canonical, "shuffled": shuffled}.items():
        first = {}
        for i, source in enumerate(rows):
            first.setdefault(source["source_id"],i)
        late[name] = sum(first[source["source_id"]] < first[source["payment_id"]] for source in authorities["REFUND"])
    expected["late_refunds_by_order"] = late
    return canonical, shuffled, expected, routes, cohort_of


def write_batches(folder, rows, batch):
    folder.mkdir(parents=True, exist_ok=True)
    files = []
    for i in range(0,len(rows),batch):
        path = folder / f"{i//batch:05}.jsonl.gz"
        data = "".join(packed(row)+"\n" for row in rows[i:i+batch]).encode()
        zipped = gzip.compress(data,compresslevel=6,mtime=0)
        path.write_bytes(zipped)
        files.append({"file":path.name,"rows":len(rows[i:i+batch]),"sha256":hashlib.sha256(zipped).hexdigest()})
    return files


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("output",type=pathlib.Path)
    parser.add_argument("--seed",type=int,default=4217)
    parser.add_argument("--families",type=int,default=4999)
    parser.add_argument("--profile",choices=["uniform","skewed","one-hot"],default="uniform")
    parser.add_argument("--cells",type=int,default=1)
    parser.add_argument("--batch",type=int,default=5000)
    parser.add_argument("--lanes",type=int,default=1)
    args = parser.parse_args()
    if not 2 <= args.families <= 4999 or args.batch < 1 or args.cells < 1 or not 1 <= args.lanes <= 32:
        parser.error("Choose 2–4999 families and positive batch and cell counts")
    canonical, shuffled, expected, routes, cohorts = generate(args.seed,args.families,args.profile,args.cells)
    actual_cells = collections.Counter(routes.values())
    if len(actual_cells) != args.cells:
        parser.error("This traffic profile does not supply enough independent cohorts")
    summaries = {}
    for name, rows in {"canonical":canonical,"shuffled":shuffled}.items():
        summaries[name] = write_batches(args.output / name,rows,args.batch)
        if args.lanes > 1:
            lanes = collections.defaultdict(list)
            for row in rows:
                lane = int.from_bytes(hashlib.sha256(row["merchant"].encode()).digest()[:4],"big") % args.lanes
                lanes[f"lane-{lane:02}"].append(row)
            summaries[name+"_lanes"] = {lane:write_batches(args.output / (name+"-lanes") / lane, partition,args.batch)
                for lane,partition in lanes.items()}
        if args.cells > 1:
            partitions = collections.defaultdict(list)
            for row in rows:
                partitions[routes[row["merchant"]]].append(row)
            summaries[name+"_cells"] = {cell:write_batches(args.output / name / cell, partition,args.batch)
                for cell,partition in partitions.items()}
    (args.output / "oracle.json").write_text(packed(expected)+"\n")
    (args.output / "ownership.json").write_text(packed(routes)+"\n")
    manifest = {"seed":args.seed,"profile":args.profile,"counts":expected["counts"],
                "late_refunds_by_order":expected["late_refunds_by_order"],
                "merchant_counts_by_cell":dict(actual_cells),"payout_owners":cohorts,"files":summaries,
                "oracle_sha256":hashlib.sha256((args.output/"oracle.json").read_bytes()).hexdigest()}
    (args.output / "manifest.json").write_text(packed(manifest)+"\n")
    print(packed({key:manifest[key] for key in ("seed","profile","counts","late_refunds_by_order","oracle_sha256")}))


if __name__ == "__main__":
    main()
