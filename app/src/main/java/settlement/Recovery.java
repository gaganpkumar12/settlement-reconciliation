package settlement;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.nio.file.*;
import java.util.*;

final class Recovery {
    private Recovery() {}

    static void export(Db db, Path destination) throws IOException {
        JsonNode manifest = db.tx(() -> {
            db.sql.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY");
            if (!Boolean.FALSE.equals(db.one("SELECT writes_enabled FROM cell_state WHERE cell_id=?",db.cell).get("writes_enabled")))
                throw new IllegalStateException("Fence the source cell before creating its recovery manifest");
            String batches = db.string("""
                SELECT coalesce(jsonb_agg(to_jsonb(m) ORDER BY m.created_at,m.id),'[]')::text
                FROM import_manifest m WHERE m.cell_id=?
                """,db.cell);
            String resolutions = db.string("""
                SELECT coalesce(jsonb_agg(to_jsonb(a) ORDER BY a.created_at,a.case_id,a.case_version),'[]')::text
                FROM review_action a JOIN review_case c ON c.id=a.case_id WHERE c.cell_id=? AND a.actor<>'system'
                """,db.cell);
            return Json.MAPPER.valueToTree(Map.of("cell",db.cell,"batches",Json.read(batches),"manual_resolutions",Json.read(resolutions),
                "financial_sha256",financialHash(db),"exported_at",db.clock.instant().toString()));
        });
        Files.writeString(destination,manifest.toPrettyString(),StandardOpenOption.CREATE_NEW);
    }

    static void replay(Db db, ImportService imports, Path path) throws IOException {
        JsonNode bundle = Json.read(Files.readString(path));
        if (!db.cell.equals(bundle.path("cell").textValue()) || !bundle.path("batches").isArray() ||
            !bundle.path("manual_resolutions").isArray() || !bundle.path("financial_sha256").asText().matches("[a-f0-9]{64}"))
            throw new IllegalArgumentException("Recovery manifest is invalid or belongs to another cell");
        // Replaying an arbitrary review instruction can target a different case version. Require proof of its durable audit.
        for (JsonNode action : bundle.path("manual_resolutions"))
            if (db.count("SELECT count(*) FROM review_action WHERE case_id=? AND case_version=?",
                UUID.fromString(action.path("case_id").asText()),action.path("case_version").asLong())!=1)
                throw new IllegalStateException("Post-restore manual resolution requires explicit reconciliation before opening writes");
        List<Map<String,Object>> dispositions = new ArrayList<>();
        for (JsonNode batch : bundle.path("batches")) {
            if (!"COMPLETE".equals(batch.path("status").asText()))
                throw new IllegalStateException("Source interval contains an unfinished or rejected evidence object");
            String authority = batch.path("authority").asText();
            String key = batch.path("request_key").asText();
            var ref = new EvidenceStore.Ref(batch.path("bucket").asText(),batch.path("object_key").asText(),
                batch.path("object_version").asText(),batch.path("raw_sha").asText(),batch.path("byte_length").asLong());
            var restored = imports.recover(key,authority,ref);
            imports.process(restored.id(),0);
            var actual = imports.manifest(restored.id());
            if (!"COMPLETE".equals(actual.get("status")) || Db.number(actual,"cursor_row") != batch.path("cursor_row").asLong())
                throw new IllegalStateException("Incomplete restored range for "+key);
            dispositions.add(Map.of("request_key",key,"rows",actual.get("cursor_row"),"object_sha256",ref.sha256()));
        }
        String hash = financialHash(db);
        if (!hash.equals(bundle.path("financial_sha256").asText()))
            throw new IllegalStateException("Financial checksum differs after replay");
        System.out.println(Json.write(Map.of("financial_sha256",hash,"verified_ranges",dispositions,"range_count",dispositions.size())));
    }

    static String financialHash(Db db) {
        return hashRows(db,"""
            SELECT j.economic_effect_key||':'||l.account_code||':'||l.signed_cents
            FROM journal j JOIN journal_line l ON l.journal_id=j.id WHERE j.cell_id=?
            ORDER BY j.economic_effect_key,l.account_code
            """,db.cell);
    }

    static String projectionHash(Db db, String namespace) {
        return hashRows(db,"""
            SELECT deposit_id||':'||snapshot::text FROM reporting_view WHERE namespace=? AND cell_id=?
            ORDER BY deposit_id
            """,namespace,db.cell);
    }

    private static String hashRows(Db db, String query, String... params) {
        return db.tx(() -> {
            java.security.MessageDigest digest;
            try { digest = java.security.MessageDigest.getInstance("SHA-256"); }
            catch (java.security.NoSuchAlgorithmException impossible) { throw new IllegalStateException(impossible); }
            db.sql.query(connection -> {
                var statement = connection.prepareStatement(query);
                statement.setFetchSize(1000);
                for (int i=0;i<params.length;i++) statement.setString(i+1,params[i]);
                return statement;
            },rows -> {
                boolean first = true;
                while (rows.next()) {
                    if (!first) digest.update((byte)'\n');
                    first = false;
                    digest.update(rows.getString(1).getBytes(java.nio.charset.StandardCharsets.UTF_8));
                }
                return null;
            });
            return HexFormat.of().formatHex(digest.digest());
        });
    }
}
