#!/usr/bin/env python3
"""Compare committed database state to the independently generated money and identity oracle."""
import argparse
from collections import Counter
import csv
import hashlib
import io
import json
import os
import pathlib
import re
import subprocess


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("oracle",type=pathlib.Path)
    parser.add_argument("--cells",default="demo")
    parser.add_argument("--minimum-offered",type=int)
    parser.add_argument("--writer",action="append",default=[],metavar="CELL=JDBC_URL",
                        help="Read a cell from its own writer. Repeat for each isolated database.")
    args = parser.parse_args()
    default_database = os.getenv("SETTLEMENT_DATABASE_URL","jdbc:postgresql://127.0.0.1:5432/settlement")
    if args.writer:
        endpoints = [tuple(spec.split("=",1)) for spec in args.writer]
        if any(len(pair)!=2 or not pair[1].startswith("jdbc:postgresql://") for pair in endpoints):
            parser.error("Each writer must be CELL=JDBC_URL")
        if len({cell for cell,_ in endpoints})!=len(endpoints) or len({url for _,url in endpoints})!=len(endpoints):
            parser.error("Each writer must have a distinct cell and JDBC URL")
        writers = [([cell],url) for cell,url in endpoints]
    else:
        writers = [(args.cells.split(","),default_database)]
    if any(not re.fullmatch(r"[a-zA-Z0-9_.-]+",cell) for cells,_ in writers for cell in cells):
        parser.error("Invalid cell ID")
    oracle = json.loads(args.oracle.read_text())

    def rows(sql):
        output=[]
        env = dict(os.environ,PGPASSWORD=os.getenv("SETTLEMENT_DATABASE_PASSWORD",""))
        for cells,database in writers:
            scope = "(" + ",".join(f"'{cell}'" for cell in cells) + ")"
            query = sql.replace("$SCOPE",scope)
            result = subprocess.run(["psql",database.removeprefix("jdbc:"),"-U",os.getenv("SETTLEMENT_DATABASE_USER","settlement"),
                                     "-Xq","--set=ON_ERROR_STOP=1","-c",f"COPY ({query}) TO STDOUT WITH (FORMAT CSV)"],
                                    check=True,capture_output=True,text=True,env=env)
            output.extend(csv.reader(io.StringIO(result.stdout)))
        return output

    def sum_pairs(values):
        totals=Counter()
        for key,value in values:
            totals[key]+=int(value)
        return dict(totals)

    def unique_values(name, values, transform):
        result={}
        for row in values:
            key,*value=row
            if key in result:
                raise SystemExit(f"{name} key appeared on multiple writers: {key}")
            result[key]=transform(value)
        return result

    def same(name, actual, expected):
        if actual == expected:
            return
        if isinstance(actual,dict) and isinstance(expected,dict):
            examples = [(key,actual.get(key),expected.get(key)) for key in sorted(actual.keys()|expected.keys())
                        if actual.get(key)!=expected.get(key)][:5]
        elif isinstance(actual,list) and isinstance(expected,list):
            examples = {"extra":sorted(set(actual)-set(expected))[:5],"missing":sorted(set(expected)-set(actual))[:5],
                        "actual_size":len(actual),"expected_size":len(expected)}
        else:
            examples = [actual,expected]
        raise SystemExit(f"{name} differs: {examples}")

    keys = sorted(row[0] for row in rows("SELECT economic_effect_key FROM journal WHERE cell_id IN $SCOPE"))
    same("posting keys",keys,oracle["keys"])
    balances = sum_pairs(rows("""
        SELECT a.code,coalesce(sum(l.signed_cents),0) FROM account a LEFT JOIN journal_line l
        ON (a.cell_id,a.code,a.currency)=(l.cell_id,l.account_code,l.currency)
        WHERE a.cell_id IN $SCOPE GROUP BY a.code ORDER BY a.code
    """))
    same("balances",balances,oracle["balances"])
    legs = unique_values("leg",rows("""
        SELECT id,expected,allocated FROM payout_leg WHERE cell_id IN $SCOPE
    """),lambda x: list(map(int,x)))
    same("leg balances",legs,oracle["legs"])
    banks = unique_values("bank",rows("""
        SELECT id,observed,allocated FROM bank_deposit WHERE cell_id IN $SCOPE AND NOT reversed
    """),lambda x: list(map(int,x)))
    same("bank balances",banks,oracle["banks"])
    payouts = unique_values("payout",rows("""
        SELECT p.id,p.expected,sum(l.allocated) FROM payout p JOIN payout_leg l ON l.cell_id=p.cell_id AND l.payout_id=p.id
        WHERE p.cell_id IN $SCOPE GROUP BY p.cell_id,p.id
    """),lambda x: {"expected":int(x[0]),"allocated":int(x[1])})
    same("payout balances",payouts,oracle["payouts"])
    dependencies = sorted(r[0] for r in rows("""
        SELECT d.required_type||':'||d.required_id||':'||s.namespace||':'||s.source_id
        FROM pending_dependency d JOIN source_record s ON d.child_id=s.id WHERE d.cell_id IN $SCOPE ORDER BY 1
    """))
    same("pending dependencies",dependencies,oracle["pending"])
    reasons = sum_pairs(rows("""
        SELECT reason,count(*) FROM review_case WHERE cell_id IN $SCOPE AND state='OPEN' GROUP BY reason
    """))
    same("open review reasons",reasons,oracle["reviews"])
    actual_counts = sum_pairs(rows("""
        SELECT canonical->>'kind',count(*) FROM source_record WHERE cell_id IN $SCOPE GROUP BY 1
    """))
    same("unique source counts",actual_counts,oracle["source_counts"])
    delivery = rows("""
        SELECT sum(cursor_row),sum(accepted_rows),sum(duplicate_rows),sum(conflict_rows),sum(invalid_rows),sum(parked_rows)
        FROM import_manifest WHERE cell_id IN $SCOPE
    """)
    totals = [sum(int(value or 0) for value in field) for field in zip(*delivery)]
    offered = args.minimum_offered or oracle["counts"]["offered"]
    same("delivery totals",totals,[offered,oracle["counts"]["unique"],offered-oracle["counts"]["unique"],0,0,0])
    same("imbalance",rows("""
        SELECT j.id FROM journal j LEFT JOIN journal_line l ON j.id=l.journal_id
        WHERE j.cell_id IN $SCOPE GROUP BY j.id HAVING count(l.account_code)<2 OR coalesce(sum(l.signed_cents),0)<>0
    """),[])
    same("missing journal publication intent",rows("""
        SELECT j.id FROM journal j LEFT JOIN outbox o ON j.id=o.journal_id
        WHERE j.cell_id IN $SCOPE AND o.id IS NULL
    """),[])
    print(json.dumps({"verified": True,"offered":totals[0],"unique":totals[1],"duplicate_deliveries":totals[2],
        "journal_count":len(keys),"duplicate_economic_effects":0,"imbalanced_journals":0,"signed_balances":balances,
        "open_reviews":reasons,"pending":len(dependencies),"posting_key_sha256":hashlib.sha256("\n".join(keys).encode()).hexdigest()},
        indent=2,sort_keys=True))


if __name__ == "__main__":
    main()
