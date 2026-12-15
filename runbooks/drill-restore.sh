#!/usr/bin/env bash
# Creates two new isolated databases and retains them as drill evidence.
set -euo pipefail
jar="$(cd "$(dirname "$1")" && pwd)/$(basename "$1")"
out=$2
mkdir -p "$out"
out=$(cd "$out" && pwd)
suffix="$(date +%s)_${RANDOM}"
url="${SETTLEMENT_DATABASE_URL#jdbc:}"
base="${url%/*}"
export PGPASSWORD="${SETTLEMENT_DATABASE_PASSWORD:-}"
export PGUSER="${SETTLEMENT_DATABASE_USER:-settlement}"
export SETTLEMENT_EVIDENCE_DIR="$out/evidence-$suffix"
source_url="$base/settlement_restore_src_$suffix"
target_url="$base/settlement_restore_new_$suffix"
psql "$base/postgres" -Xq --set=ON_ERROR_STOP=1   -c "CREATE DATABASE settlement_restore_src_$suffix" -c "CREATE DATABASE settlement_restore_new_$suffix"
export SETTLEMENT_DATABASE_URL="jdbc:$source_url"
java -jar "$jar" ops migrate
java -jar "$jar" ops seed
pg_dump "$source_url" -Fc --no-owner --no-privileges --file="$out/before-$suffix.dump"
data="$out/input-$suffix"
mkdir -p "$data"
cat > "$data/late.jsonl" <<'JSONL'
{"kind":"BANK","source_id":"B-3","leg_id":"L-2","amount_cents":100,"currency":"USD","merchant":"merchant-A","destination":"bank-A","occurred_at":"2026-01-03T09:00:00Z"}
JSONL
java -jar "$jar" ops replay "$data" after-watermark
printf '%s\n' "$source_url" > "$out/source-db.txt"
start=$(python3 -c 'import time; print(time.time())')
before_recovery=$(psql "$source_url" -XAtq -c 'SELECT clock_timestamp()')
java -jar "$jar" ops fence 1
java -jar "$jar" ops export-recovery "$out/manifest-$suffix.json"
if java -jar "$jar" ops replay "$data" fenced-probe > "$out/fence-$suffix.log" 2>&1; then
  echo "Old owner accepted a financial write while fenced" >&2
  exit 1
fi
grep -q "Financial writes are paused" "$out/fence-$suffix.log"
pg_restore --exit-on-error --no-owner --no-privileges -d "$target_url" "$out/before-$suffix.dump"
export SETTLEMENT_DATABASE_URL="jdbc:$target_url"
java -jar "$jar" ops migrate
java -jar "$jar" ops recover "$out/manifest-$suffix.json" | tee "$out/recovery-$suffix.jsonl"
verified=$(psql "$target_url" -XAtq -c "SELECT (SELECT allocated=2700 FROM payout_leg WHERE id='L-2') AND (SELECT observed=2600 FROM bank_deposit WHERE id='B-2') AND (SELECT count(*)=1 FROM journal WHERE economic_effect_key='bank:sim-bank:B-3:recognized')")
[[ "$verified" == t ]]
old_fenced=$(psql "$source_url" -XAtq -c "SELECT NOT writes_enabled FROM cell_state WHERE cell_id='demo'")
[[ "$old_fenced" == t ]]
printf '%s\n' "$target_url" > "$out/target-db.txt"
python3 - "$start" "$before_recovery" "$out" "$suffix" <<'PY'
import datetime,json,pathlib,sys,time
start,fence,out,suffix=sys.argv[1:]
folder=pathlib.Path(out)
body=json.loads((folder/f"manifest-{suffix}.json").read_text())
print(json.dumps({"restored":True,"old_owner_fenced":True,"checksum":body["financial_sha256"],
    "rpo_lost_effects":0,"post_watermark_receipts":1,"rto_seconds":time.time()-float(start),
    "fault_at":fence,"verified_input_ranges":len(body["batches"])}))
PY
