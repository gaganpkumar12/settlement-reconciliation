"""Render an offline comparison from the saved versioned B-2 API responses."""
from decimal import Decimal
from hashlib import sha256
from html import escape
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BASE = ROOT / "evidence/interview"


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def load():
    digests = {name: digest for digest,name in (line.split() for line in (BASE/"SHA256SUMS").read_text().splitlines())}
    def read(name):
        data = (BASE/name).read_bytes()
        require(sha256(data).hexdigest() == digests[name], f"File drift in {name}")
        return json.loads(data)
    return [read(f"B-2-{name}.json") for name in ("before","after","historical","source")] + [read("spotlight.json")]


def validate(before, after, historical, bank, proof):
    require({k:v for k,v in before.items() if k != "freshness"} == historical, "History differs from version 1")
    require((before["version"], after["version"]) == (1, 2) and before["as_of"] < after["as_of"], "Version order")
    require(before["state"] == "PARTIAL" and after["state"] == "MATCHED", "Unexpected state")
    require(before["evidence"] == after["evidence"], "Original evidence changed")
    sources = {}
    for e in before["evidence"]:
        origin = e["authority"]
        require(origin in ("BANK","PAYMENT","PROCESSOR"), "Unknown origin")
        data = (ROOT/f"fixtures/tiny/{origin.lower()}.jsonl").read_bytes()
        require(sha256(data).hexdigest() == e["object_sha256"], "Object drift")
        row = data.splitlines()[e["row_number"]-1]
        require(sha256(row).hexdigest() == e["row_sha256"], "Source row drift")
        fact = json.loads(row)
        sources[fact["source_id"]] = (fact, origin, e["row_number"], e["row_sha256"])
    require(bank == sources["B-2"][0] and sources["B-2"][3] == proof["bank_row_sha256"], "Bank source drift")
    require(proof["verified"] and proof["duplicate_deliveries"] == proof["cash_postings"] == 1
            and proof["imbalanced_journals"] == 0, "Replay check failed")
    for snapshot in (before, after):
        require(snapshot["currency"] == bank["currency"] == "USD" and snapshot["deposit_id"] == bank["source_id"]
                and snapshot["payout_id"] == sources["PL-2"][0]["payout_id"], "Different deposits or payouts")
        require(snapshot["observed_cents"] == snapshot["allocated_cents"] == bank["amount_cents"], "Bank amount drift")
        allocation, = snapshot["allocations"]
        legs = {leg["id"]:leg for leg in snapshot["payout_legs"]}
        require(allocation["id"] == bank["leg_id"] == "L-2" and allocation["bank_allocated"] == bank["amount_cents"]
                and legs["L-2"]["allocated_cents"] == allocation["allocated"], "Allocation drift")
        require(sum(l["allocated_cents"] for l in legs.values()) == snapshot["total_payout_allocated_cents"]
                and sum(l["expected_cents"] for l in legs.values()) == snapshot["total_payout_expected_cents"]
                == sources["PL-2"][0]["payout_cents"], "Payout does not balance")
        require(legs["L-2"]["expected_cents"] == snapshot["expected_leg_cents"] == sources["PL-2"][0]["amount_cents"]
                and allocation["allocated"] - snapshot["expected_leg_cents"] == snapshot["leg_variance_cents"],
                "Incorrect variance")
    delta = after["total_payout_allocated_cents"] - before["total_payout_allocated_cents"]
    require(delta == -before["leg_variance_cents"] == proof["initial_shortfall_cents"] == 100
            and after["leg_variance_cents"] == proof["final_shortfall_cents"] == 0, "Unexpected late payment")
    return sources


def money(cents):
    return f"${Decimal(cents)/100:,.2f}"


def render(before, after, historical, bank, proof):
    sources = validate(before, after, historical, bank, proof)
    rows = []
    for name, origin, value in [
        ("Bank deposit · B-2", "Bank row 2", lambda d:d["observed_cents"]),
        ("Allocated to leg · L-2", "Processor row 3", lambda d:d["allocations"][0]["allocated"]),
        ("Allocated to payout · PO-001", "Processor rows 2–3", lambda d:d["total_payout_allocated_cents"]),
        ("Still owed on L-2", "Expected less allocated", lambda d:-d["leg_variance_cents"])]:
        a, b = value(before), value(after)
        css = "changed" if a != b else ""
        rows.append(f'<tr><th scope="row">{name}<small>{origin}</small></th><td>{money(a)}</td>'
                    f'<td class="{css}">{money(b)}</td><td>{("+" if b>a else "−")+money(abs(b-a)) if a!=b else "Same"}</td></tr>')
    records = "".join(f"<h3>{origin.title()} · row {n} · {escape(key)}</h3><pre>{escape(json.dumps(record,indent=2))}"
                      f"</pre><code>SHA-256 {digest}</code>" for key,(record,origin,n,digest) in sources.items())
    return """<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Why B-2 matched · Settlement review</title><style>
*{box-sizing:border-box}body{margin:0;background:#f2f4f7;color:#142239;font:16px/1.45 system-ui}
main{max-width:870px;margin:4vh auto;padding:clamp(14px,4vw,36px);background:white;border-top:5px solid #166458}
h1{font-size:clamp(23px,4vw,35px);letter-spacing:-.04em;margin:10px 0}p{max-width:68ch;margin:8px 0 22px}
header,summary{color:#125e53;font-weight:700}header{font-size:13px;letter-spacing:.07em}
table{border-collapse:collapse;width:100%;font-variant-numeric:tabular-nums;text-align:right}
th,td{padding:12px 9px;border-bottom:1px solid #d9e0e9}th:first-child{text-align:left}
thead{background:#182f48;color:#fff}small{display:block;color:#485d70;font-weight:400}
.changed{background:#e3f5ee;color:#115346;font-weight:700}aside{padding:16px 0;color:#334962}
summary{cursor:pointer}pre,code{white-space:pre-wrap;overflow-wrap:anywhere;font-size:13px}
@media(max-width:540px){th,td{padding:10px 3px;font-size:13px}small{font-size:12px}}
</style><main><header>SETTLEMENT REVIEW &nbsp; / &nbsp; PO-001 &nbsp; / &nbsp; USD</header>
<h1>Why did a $26 deposit settle a $27 leg?</h1>
<p>It took two deposits. B-2 stayed at $26.00. A later $1.00 receipt, B-3, closed the gap on L-2 and brought the whole payout to $77.00.</p>
<table aria-label="Saved explanation versions"><thead><tr><th>Record</th><th>v1 · Short</th><th>v2 · Matched</th><th>Change</th></tr></thead>
<tbody>""" + "".join(rows) + """</tbody></table>
<aside>Replay check · B-3 arrived twice and posted once. All journals balanced. The original version still shows $1.00 outstanding.</aside>
<details><summary>Inspect six original source rows and the replay check</summary>
<p>Saved synthetic API responses. Source rows checked against the recorded row and file hashes.
B-3 comes from the replay in runbooks/interview.py and its saved spotlight result. The six original rows predate B-3.</p>""" + records + """
<h3>Replay result</h3><pre>""" + escape(json.dumps(proof,indent=2)) + "</pre></details></main></html>\n"


if __name__ == "__main__":
    (BASE/"comparison.html").write_text(render(*load()), encoding="utf-8")
