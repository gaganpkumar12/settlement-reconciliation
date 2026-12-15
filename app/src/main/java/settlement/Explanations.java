package settlement;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.util.*;

final class Explanations {
    static final String ACTIVE_ALLOCATION = """
        a.reversal_of IS NULL AND NOT EXISTS(
            SELECT 1 FROM allocation reversal WHERE reversal.cell_id=a.cell_id AND reversal.reversal_of=a.id)
        """;
    private final Db db;
    private final ReviewStore reviews;

    Explanations(Db db, ReviewStore reviews) { this.db = db; this.reviews = reviews; }

    private final ThreadLocal<Set<String>> pendingFamilies = new ThreadLocal<>();

    <T> T inBatch(java.util.function.Supplier<T> action) {
        Set<String> families = new TreeSet<>();
        pendingFamilies.set(families);
        try {
            T result = action.get();
            flushFamilies(families);
            return result;
        } finally {
            pendingFamilies.remove();
        }
    }

    void refreshFamily(String payout) {
        if (payout == null) return;
        Set<String> pending = pendingFamilies.get();
        if (pending != null) pending.add(payout);
        else flushFamilies(Set.of(payout));
    }

    private void flushFamilies(Set<String> payouts) {
        if (payouts.isEmpty()) return;
        List<String> ids = db.sql.queryForList("""
            SELECT DISTINCT a.bank_id FROM payout_leg l JOIN allocation a ON a.cell_id=l.cell_id AND a.leg_id=l.id
            WHERE l.cell_id=? AND l.payout_id IN (SELECT jsonb_array_elements_text(?::jsonb)) AND
            """ + ACTIVE_ALLOCATION + " ORDER BY a.bank_id", String.class, db.cell, Json.write(payouts));
        ids.forEach(id -> refresh(id, null));
    }

    void refresh(String bankId, String unmatchedReason) {
        var bank = db.one("""
            SELECT b.*,s.evidence_id FROM bank_deposit b JOIN source_record s ON s.id=b.receipt_id
            WHERE b.cell_id=? AND b.id=? FOR UPDATE OF b
            """, db.cell, bankId);
        long observed = Db.number(bank,"observed");
        long allocated = Db.number(bank,"allocated");
        var legs = db.sql.queryForList("""
            SELECT l.id,l.payout_id,l.expected,l.allocated,l.receipt_id,a.cents AS bank_allocated,a.id AS allocation_id,a.journal_id
            FROM allocation a JOIN payout_leg l ON l.cell_id=a.cell_id AND l.id=a.leg_id
            WHERE a.cell_id=? AND a.bank_id=? AND
            """ + ACTIVE_ALLOCATION + " ORDER BY l.id,a.id", db.cell, bankId);
        ObjectNode snapshot;
        List<Long> evidence = new ArrayList<>();
        evidence.add(Db.number(bank,"evidence_id"));
        if (legs.isEmpty()) {
            String reason = unmatchedReason == null ? "PENDING_MATCH" : unmatchedReason;
            String state = reason.startsWith("PENDING") ? "PENDING" : "UNDER_REVIEW";
            snapshot = Json.MAPPER.valueToTree(new DepositAmounts(observed, allocated, observed - allocated,
                null,null,null,null,reason,state));
        } else {
            var first = legs.getFirst();
            String payout = Db.text(first,"payout_id");
            var totals = db.one("""
                SELECT p.expected,coalesce(sum(l.allocated),0)::bigint AS allocated
                FROM payout p JOIN payout_leg l ON l.cell_id=p.cell_id AND l.payout_id=p.id
                WHERE p.cell_id=? AND p.id=? GROUP BY p.expected
                """, db.cell, payout);
            long legExpected = legs.stream().collect(java.util.stream.Collectors.toMap(
                row -> Db.text(row,"id"), row -> Db.number(row,"expected"), (left, right) -> left))
                .values().stream().reduce(0L, Math::addExact);
            long legAllocated = legs.stream().collect(java.util.stream.Collectors.toMap(
                row -> Db.text(row,"id"), row -> Db.number(row,"allocated"), (left, right) -> left))
                .values().stream().reduce(0L, Math::addExact);
            DepositAmounts amounts = DepositAmounts.matched(observed, allocated, legExpected, legAllocated,
                Db.number(totals,"expected"), Db.number(totals,"allocated"));
            snapshot = Json.MAPPER.valueToTree(amounts);
            if (amounts.reason().equals("SETTLED")) {
                reviews.autoClose("match:"+bankId,"LEG_SETTLED");
            } else {
                List<Long> bankEvidence = new ArrayList<>(evidence);
                for (var leg : legs) bankEvidence.add(db.count("SELECT evidence_id FROM source_record WHERE id=?", leg.get("receipt_id")));
                reviews.open("match:"+bankId,amounts.reason(),Db.number(bank,"receipt_id"),bankEvidence,
                    legs.stream().map(row -> Db.text(row,"id")).toList());
            }
            snapshot.put("payout_id",payout);
            snapshot.set("allocations",Json.MAPPER.valueToTree(legs));
            var componentRows = db.sql.queryForList("""
                SELECT s.evidence_id,s.source_id,s.namespace,s.canonical->>'kind' AS kind,
                    (s.canonical->>'amount_cents')::bigint AS cents,s.state
                FROM (
                    SELECT s.* FROM source_record s WHERE s.cell_id=? AND s.payout_id=?
                    UNION
                    SELECT s.* FROM payment p JOIN source_record s ON p.cell_id=s.cell_id AND p.id=s.related_payment
                    WHERE p.cell_id=? AND p.payout_id=?
                ) s WHERE s.state IN ('ADMITTED','SUPERSEDED')
                ORDER BY s.namespace,s.source_id
                """,db.cell,payout,db.cell,payout);
            componentRows.forEach(row -> evidence.add(Db.number(row,"evidence_id")));
            snapshot.set("components",Json.MAPPER.valueToTree(componentRows));
            snapshot.set("payout_legs",Json.MAPPER.valueToTree(db.sql.queryForList("""
                SELECT id,expected AS expected_cents,allocated AS allocated_cents,expected-allocated AS residual_cents
                FROM payout_leg WHERE cell_id=? AND payout_id=? ORDER BY id
                """,db.cell,payout)));
        }
        snapshot.put("deposit_id",bankId);
        snapshot.put("currency","USD");
        var openCase = db.one("""
            SELECT reason,evidence_ids::text AS evidence_array,version FROM review_case WHERE cell_id=? AND case_key=? AND state='OPEN'
            """,db.cell,"match:"+bankId);
        if (openCase != null) {
            snapshot.put("review_reason",Db.text(openCase,"reason"));
            String array = Db.text(openCase,"evidence_array");
            if (array.length() > 2) for (String id : array.substring(1,array.length() - 1).split(","))
                evidence.add(Long.parseLong(id));
        }
        String evidenceJson = db.string("""
            SELECT coalesce(jsonb_agg(to_jsonb(locator) ORDER BY locator.evidence_id),'[]'::jsonb)::text FROM (
            """ + ReviewStore.EVIDENCE_JOIN + """
            WHERE e.id IN (SELECT jsonb_array_elements_text(?::jsonb)::bigint)) locator
            """,Json.write(evidence));
        snapshot.set("evidence",Json.read(evidenceJson));
        String body = Json.write(snapshot);
        var previous = db.one("""
            SELECT e.version,(e.snapshot-'version'-'as_of')=?::jsonb AS equivalent
            FROM latest_explanation c JOIN deposit_explanation e USING (cell_id,deposit_id,version)
            WHERE c.cell_id=? AND c.deposit_id=?
            """,body,db.cell,bankId);
        if (previous != null && Boolean.TRUE.equals(previous.get("equivalent"))) return;
        long version = previous == null ? 1 : Math.addExact(Db.number(previous,"version"),1);
        snapshot.put("version",version);
        snapshot.put("as_of",db.clock.instant().toString());
        String versioned = Json.write(snapshot);
        String dispatch = versioned.getBytes(java.nio.charset.StandardCharsets.UTF_8).length<700_000 ? versioned :
            Json.write(Map.of("deposit_id",bankId,"version",version,"snapshot_ref",true));
        db.sql.update("""
            WITH snapshot AS (
                INSERT INTO deposit_explanation(cell_id,deposit_id,version,snapshot,created_at)
                VALUES(?,?,?,?::jsonb,?) RETURNING cell_id,deposit_id,version,snapshot
            ), latest AS (
                INSERT INTO latest_explanation(cell_id,deposit_id,version) SELECT cell_id,deposit_id,version FROM snapshot
                ON CONFLICT(cell_id,deposit_id) DO UPDATE SET version=excluded.version
            )
            INSERT INTO outbox(cell_id,destination,kind,aggregate_id,version,payload)
            SELECT cell_id,'KAFKA','EXPLANATION',deposit_id,version,?::jsonb FROM snapshot
            """,db.cell,bankId,version,versioned,db.now(),dispatch);
    }
}
