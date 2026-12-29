package settlement;

import com.fasterxml.jackson.databind.JsonNode;

import java.util.*;

final class ReviewStore {
    static final String EVIDENCE_JOIN = """
        SELECT e.id AS evidence_id, e.row_number, e.raw_sha AS row_sha256,
               m.bucket, m.object_key, m.object_version, m.raw_sha AS object_sha256, m.byte_length, m.authority
        FROM evidence e JOIN import_manifest m ON m.id=e.manifest_id
        """;
    private final Db db;

    ReviewStore(Db db) { this.db = db; }

    UUID open(String key, String reason, long receipt, Collection<Long> evidence, Collection<String> candidates) {
        List<Long> locators = evidence.stream().distinct().sorted().toList();
        List<String> legs = candidates.stream().distinct().sorted().toList();
        var result = db.one("""
            INSERT INTO review_case(cell_id,case_key,reason,receipt_id,evidence_ids,candidate_legs,created_at,updated_at)
            VALUES(?,?,?,?, ARRAY(SELECT jsonb_array_elements_text(?::jsonb)::bigint),
                ARRAY(SELECT jsonb_array_elements_text(?::jsonb)),?,?)
            ON CONFLICT(cell_id,case_key) DO UPDATE SET
                reason=excluded.reason, state='OPEN', version=review_case.version+1,
                evidence_ids=excluded.evidence_ids, candidate_legs=excluded.candidate_legs, updated_at=excluded.updated_at
            WHERE review_case.reason<>excluded.reason OR review_case.evidence_ids<>excluded.evidence_ids
                OR review_case.candidate_legs<>excluded.candidate_legs
            RETURNING id,version
            """, db.cell, key, reason, receipt, Json.write(locators), Json.write(legs), db.now(), db.now());
        if (result == null) return db.sql.queryForObject(
            "SELECT id FROM review_case WHERE cell_id=? AND case_key=?", UUID.class, db.cell, key);
        UUID id = (UUID) result.get("id");
        long version = Db.number(result, "version");
        audit(id, version, "system", "OPEN", reason, Map.of("evidence_ids",locators,"candidate_legs",legs));
        emit(id, version);
        return id;
    }

    void autoClose(String key, String reason) {
        var row = db.one("""
            UPDATE review_case SET state='RESOLVED', version=version+1, updated_at=?
            WHERE cell_id=? AND case_key=? AND state='OPEN' RETURNING id,version
            """, db.now(), db.cell, key);
        if (row != null) {
            UUID id = (UUID) row.get("id");
            long version = Db.number(row, "version");
            audit(id, version, "system", "AUTO_RESOLVE", reason, Map.of());
            emit(id, version);
        }
    }

    void resolve(UUID id, long expectedVersion, String actor, String action, String reason, Object detail) {
        var row = db.one("""
            UPDATE review_case SET state='RESOLVED', version=version+1, updated_at=?
            WHERE cell_id=? AND id=? AND version=? AND state='OPEN' RETURNING version
            """, db.now(), db.cell, id, expectedVersion);
        if (row == null) throw new DomainError(409,"STALE_CASE","Review case version or state changed");
        long version = Db.number(row, "version");
        audit(id, version, actor, action, reason, detail);
        emit(id, version);
    }

    private void audit(UUID id, long version, String actor, String action, String reason, Object detail) {
        db.sql.update("""
            INSERT INTO review_action(case_id,case_version,actor,action,reason,detail,created_at)
            VALUES(?,?,?,?,?,?::jsonb,?)
            """, id, version, actor, action, reason, Json.write(detail), db.now());
    }

    private void emit(UUID id, long version) {
        db.sql.update("""
            INSERT INTO outbox(cell_id,destination,kind,aggregate_id,version,payload)
            VALUES(?,'REVIEW','REVIEW_CASE',?,?,?::jsonb)
            """, db.cell, id.toString(), version, get(id).toString());
    }

    private static final String DETAIL = """
            SELECT jsonb_build_object('case_id',c.id,'state',c.state,'reason',c.reason,'version',c.version,
                'candidate_legs',c.candidate_legs,'created_at',c.created_at,'updated_at',c.updated_at,'evidence',
                (SELECT coalesce(jsonb_agg(to_jsonb(l) ORDER BY l.evidence_id),'[]'::jsonb) FROM (
            """ + EVIDENCE_JOIN + """
                WHERE e.id=ANY(c.evidence_ids)) l))::text
            """;

    static final String PAGE = """
        WITH page AS MATERIALIZED (
            SELECT * FROM review_case WHERE cell_id=? AND state='OPEN'
            AND id>coalesce(?::uuid,'00000000-0000-0000-0000-000000000000'::uuid)
            ORDER BY id LIMIT ?
        )
        """ + DETAIL + " FROM page c ORDER BY c.id";

    JsonNode get(UUID id) {
        String result = db.sql.query(DETAIL + " FROM review_case c WHERE c.cell_id=? AND c.id=?",
            rs -> rs.next() ? rs.getString(1) : null, db.cell, id);
        if (result == null) throw new DomainError(404,"UNKNOWN_CASE","Review case does not exist");
        return Json.read(result);
    }

    List<JsonNode> list(UUID after, int pageSize) {
        return db.sql.query(PAGE, (rs, row) -> Json.read(rs.getString(1)), db.cell, after, pageSize);
    }
}
