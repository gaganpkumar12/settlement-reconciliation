package settlement;

import java.io.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.nio.ByteBuffer;
import java.nio.charset.*;
import java.util.*;
import java.util.zip.GZIPInputStream;

final class ImportService {
    record Submission(UUID id, boolean replay, String status) {}
    record Intake(String disposition, long receiptId, String state, UUID caseId) {}
    private record Parsed(long row, String raw, Source source, String error) {}
    private record Staged(long row, long evidence, long receipt, long originalEvidence, String disposition) {}
    private static final Set<String> PROCESSABLE = Set.of("QUEUED","RUNNING");
    private final Db db;
    private final EvidenceStore storage;
    private final MatchService match;
    private final ReviewStore reviews;
    private final Ownership ownership;
    private final int chunkSize;

    ImportService(Db db, EvidenceStore storage, MatchService match, ReviewStore reviews, Ownership ownership, int chunkSize) {
        if (chunkSize < 1 || chunkSize > 1000) throw new IllegalArgumentException("Chunk size must be 1–1000");
        this.db = db;
        this.storage = storage;
        this.match = match;
        this.reviews = reviews;
        this.ownership = ownership;
        this.chunkSize = chunkSize;
    }

    Submission submit(String request, String authority, byte[] raw) throws IOException {
        checkUpload(authority,raw);
        return archive(request,authority,raw);
    }

    Submission submitSimulator(String request, byte[] raw) throws IOException {
        if (raw.length == 0 || raw.length > EvidenceStore.MAX_BYTES) throw new IllegalArgumentException("Invalid simulator batch size");
        return archive(request,"SIMULATOR",raw);
    }

    private Submission archive(String request, String authority, byte[] raw) throws IOException {
        checkRequestKey(request);
        var existing = db.one("SELECT id,status,raw_sha,authority FROM import_manifest WHERE cell_id=? AND request_key=?",db.cell,request);
        if (existing != null) return equivalent(existing,authority,Json.sha(raw));
        EvidenceStore.Ref ref = storage.put(db.cell,raw);
        return db.tx(() -> {
            db.fence();
            return register(request,authority,ref);
        });
    }

    Submission submitPointer(String request, String authority, EvidenceStore.Ref ref) throws IOException {
        checkRequestKey(request);
        checkAuthority(authority);
        if (ref.byteLength() <= 0 || ref.byteLength() > EvidenceStore.MAX_BYTES ||
            !ref.sha256().matches("[a-f0-9]{64}") || !ref.key().equals(EvidenceStore.key(db.cell,ref.sha256())))
            throw new IllegalArgumentException("Invalid evidence pointer");
        storage.get(ref);
        return db.tx(() -> {
            db.fence();
            return register(request,authority,ref);
        });
    }

    Submission recover(String key, String authority, EvidenceStore.Ref ref) throws IOException {
        storage.get(ref);
        return db.tx(() -> { db.fence(); return register(key,authority,ref); });
    }

    Intake payment(String payload) throws IOException {
        if (payload.strip().lines().count() != 1) throw new IllegalArgumentException("Send a single JSON line");
        Source source = Source.parse(payload,"PAYMENT");
        byte[] raw = (payload.strip() + "\n").getBytes(StandardCharsets.UTF_8);
        checkUpload("PAYMENT",raw);
        EvidenceStore.Ref ref = storage.put(db.cell,raw);
        return db.tx(() -> {
            db.fence();
            db.lockMerchant(source.merchant());
            var manifest = register("payment-http:"+ref.sha256(),"PAYMENT",ref);
            if (manifest.replay()) {
                var previous = db.one("""
                    SELECT d.disposition,r.id,r.state FROM source_delivery d JOIN source_record r ON r.id=d.source_record_id
                    JOIN evidence e ON e.id=d.evidence_id WHERE e.manifest_id=? AND e.row_number=1
                    """,manifest.id());
                if (previous == null) return new Intake("PARKED",0,"PENDING",null);
                boolean conflict = "CONFLICT".equals(previous.get("disposition"));
                long id = Db.number(previous,"id");
                UUID caseId = conflict ? caseId(conflictKey(id,Json.sha(source.canonical()))) : null;
                return new Intake(conflict ? "CONFLICT" : "DUPLICATE",id,Db.text(previous,"state"),caseId);
            }
            long evidenceId = Db.number(db.one("INSERT INTO evidence(manifest_id,row_number,raw_sha) VALUES(?,1,?) RETURNING id",
                manifest.id(),Json.sha(payload.strip())),"id");
            Intake result = ingest(evidenceId,new Parsed(1,payload.strip(),source,null));
            counters(manifest.id(),1,List.of(result.disposition()),true);
            return result;
        });
    }

    boolean processNext() throws IOException {
        UUID worker = UUID.randomUUID();
        var claim = db.tx(() -> {
            db.fence();
            return db.one("""
                WITH ready AS (
                    SELECT id FROM import_manifest WHERE cell_id=? AND status IN ('QUEUED','RUNNING') AND
                        (scan_lease_until IS NULL OR scan_lease_until<clock_timestamp())
                    ORDER BY created_at,id LIMIT 1 FOR UPDATE SKIP LOCKED
                )
                UPDATE import_manifest m SET scan_owner=?,scan_lease_until=clock_timestamp()+interval '2 minutes'
                FROM ready WHERE m.id=ready.id RETURNING m.id
                """,db.cell,worker);
        });
        if (claim == null) return false;
        UUID id = (UUID) claim.get("id");
        try {
            process(id,4);
            return true;
        } finally {
            db.sql.update("UPDATE import_manifest SET scan_owner=NULL,scan_lease_until=NULL WHERE id=? AND scan_owner=?",id,worker);
        }
    }

    void process(UUID id, int chunkLimit) throws IOException {
        var row = manifest(id);
        if (!PROCESSABLE.contains(row.get("status"))) return;
        long generation = Db.number(row,"resume_generation");
        List<String> lines;
        try {
            lines = decode(storage.get(ref(row)));
        } catch (InvalidObject | EvidenceStore.Corrupt e) {
            db.sql.update("""
                UPDATE import_manifest
                SET status=CASE WHEN cursor_row=0 THEN 'INVALID_OBJECT' ELSE 'BLOCKED' END,
                    failure=?,scan_owner=NULL,scan_lease_until=NULL
                WHERE cell_id=? AND id=? AND status IN ('QUEUED','RUNNING') AND resume_generation=?
                """,e.getMessage(),db.cell,id,generation);
            return;
        }
        String authority = Db.text(row,"authority");
        int chunks = 0;
        while (chunkLimit == 0 || chunks++ < chunkLimit) {
            long started = System.nanoTime();
            boolean finished = db.tx(() -> {
                db.fence();
                // An operator resume fences workers that opened the earlier archive attempt.
                var current = db.one("""
                    SELECT cursor_row FROM import_manifest WHERE cell_id=? AND id=? AND status IN ('QUEUED','RUNNING')
                        AND resume_generation=? FOR UPDATE
                    """,db.cell,id,generation);
                if (current == null) return true;
                int cursor = Math.toIntExact(Db.number(current,"cursor_row"));
                int end = Math.min(cursor+chunkSize,lines.size());
                List<Parsed> rows = new ArrayList<>();
                for (int index = cursor; index < end; index++) rows.add(parse(index+1,lines.get(index),authority));
                db.lockMerchants(rows.stream().filter(parsed -> parsed.source() != null).map(parsed -> parsed.source().merchant())
                    .distinct().sorted().toList());
                List<Staged> staged = stage(id,rows);
                List<String> results = match.inBatch(() -> {
                    List<String> dispositions = new ArrayList<>();
                    for (int i = 0; i < staged.size(); i++) {
                        Staged entry = staged.get(i);
                        Parsed parsed = rows.get(i);
                        if (parsed.row() != entry.row()) throw new IllegalStateException("Staging row ordering changed");
                        if (entry.disposition() == null) {
                            dispositions.add(ingest(entry.evidence(),parsed).disposition());
                        } else {
                            if ("ADMITTED".equals(entry.disposition())) match.match(entry.receipt(),parsed.source());
                            if ("CONFLICT".equals(entry.disposition())) reviewConflict(entry.receipt(),
                                entry.originalEvidence(),entry.evidence(),Json.sha(parsed.source().canonical()));
                            dispositions.add(entry.disposition());
                        }
                    }
                    return dispositions;
                });
                counters(id,end,results,end == lines.size());
                return end == lines.size();
            });
            if ("true".equals(Settings.get("MEASURE_CHUNKS","false"))) System.out.println(Json.write(Map.of(
                "type","chunk_commit","milliseconds",(System.nanoTime()-started)/1e6,"manifest_id",id,"cell",db.cell)));
            if (finished) break;
        }
    }

    long resume(UUID id) throws IOException {
        var row = manifest(id);
        if (!"BLOCKED".equals(row.get("status")))
            throw new DomainError(409,"IMPORT_NOT_BLOCKED","Only blocked imports can be resumed");
        decode(storage.get(ref(row)));
        return db.tx(() -> {
            db.fence();
            var resumed = db.one("""
                UPDATE import_manifest SET status='RUNNING',failure=NULL,resume_generation=resume_generation+1,
                    scan_owner=NULL,scan_lease_until=NULL
                WHERE cell_id=? AND id=? AND status='BLOCKED' AND resume_generation=? RETURNING cursor_row
                """,db.cell,id,Db.number(row,"resume_generation"));
            if (resumed == null) throw new DomainError(409,"IMPORT_CHANGED","The blocked import changed during verification");
            return Db.number(resumed,"cursor_row");
        });
    }

    Map<String,Object> manifest(UUID id) {
        var row = db.one("SELECT * FROM import_manifest WHERE cell_id=? AND id=?",db.cell,id);
        if (row == null) throw new DomainError(404,"UNKNOWN_IMPORT","Import does not exist");
        return row;
    }

    private Map<String,Object> evidenceRow(String owner, long id) {
        var row = db.one("""
            SELECT m.*,e.row_number,e.raw_sha AS row_sha FROM evidence e JOIN import_manifest m ON m.id=e.manifest_id
            WHERE m.cell_id=? AND e.id=?
            """,owner,id);
        if (row == null) throw new DomainError(404,"UNKNOWN_EVIDENCE","Evidence does not exist");
        return row;
    }

    java.net.URI evidenceUrl(long id) throws IOException {
        return storage.objectUrl(ref(evidenceRow(db.cell,id)));
    }

    byte[] evidence(long id) throws IOException { return rowBytes(evidenceRow(db.cell,id)); }

    private byte[] rowBytes(Map<String,Object> row) throws IOException {
        byte[] bytes = storage.get(ref(row));
        List<String> lines = decode(bytes);
        int index = Math.toIntExact(Db.number(row,"row_number")-1);
        if (index >= lines.size() || !Json.sha(lines.get(index)).equals(row.get("row_sha")))
            throw new IOException("Evidence row checksum does not match");
        return lines.get(index).getBytes(StandardCharsets.UTF_8);
    }

    Submission redriveParked(String sourceCell, long evidenceId) throws IOException {
        Source.requireId(sourceCell);
        var parked = db.one("""
            SELECT p.merchant,p.routed_at,m.authority FROM parked_delivery p JOIN evidence e ON e.id=p.evidence_id
            JOIN import_manifest m ON m.id=e.manifest_id WHERE m.cell_id=? AND p.evidence_id=?
            """,sourceCell,evidenceId);
        if (parked == null) throw new DomainError(404,"UNKNOWN_PARKED_EVIDENCE","No parked delivery at that locator");
        if (!ownership.enforced() || !ownership.owns(Db.text(parked,"merchant"),db.cell))
            throw new DomainError(409,"WRONG_OWNER","Load a routing manifest that identifies this cell as the owner");
        byte[] raw = rowBytes(evidenceRow(sourceCell,evidenceId));
        String request = "parked:"+sourceCell+":"+evidenceId;
        String authority = Db.text(parked,"authority");
        Submission submission = "SIMULATOR".equals(authority) ? submitSimulator(request,raw) : submit(request,authority,raw);
        process(submission.id(),0);
        var result = manifest(submission.id());
        if (!"COMPLETE".equals(result.get("status")) || Db.number(result,"cursor_row") != 1 ||
            Db.number(result,"accepted_rows") + Db.number(result,"duplicate_rows") != 1)
            throw new DomainError(409,"REDRIVE_UNRESOLVED","Parked delivery has no accepted owner receipt");
        db.sql.update("UPDATE parked_delivery SET routed_at=coalesce(routed_at,?) WHERE evidence_id=?",db.now(),evidenceId);
        return submission;
    }

    List<EvidenceStore.Ref> orphans() throws IOException {
        return storage.list(db.cell).stream().filter(ref -> db.count("""
            SELECT count(*) FROM import_manifest WHERE cell_id=? AND bucket=? AND object_key=? AND object_version=?
            """,db.cell,ref.bucket(),ref.key(),ref.version()) == 0).toList();
    }

    private List<Staged> stage(UUID manifest, List<Parsed> rows) {
        db.sql.execute("""
            CREATE TEMP TABLE IF NOT EXISTS intake_stage(
                row_number bigint,raw_sha char(64),normalized jsonb,namespace text,source_id text,canonical_sha char(64))
            ON COMMIT DELETE ROWS
            """);
        db.sql.execute((org.springframework.jdbc.core.ConnectionCallback<Long>) connection -> {
            var copy = connection.unwrap(org.postgresql.PGConnection.class).getCopyAPI();
            var input = new StringBuilder();
            for (Parsed row : rows) {
                input.append(row.row()).append(',').append(Json.sha(row.raw())).append(',');
                if (row.source() != null && ownership.owns(row.source().merchant(),db.cell)) {
                    String normalized = row.source().canonical();
                    input.append('"').append(normalized.replace("\"","\"\"")).append('"').append(',')
                        .append(row.source().namespace()).append(',').append(row.source().sourceId()).append(',')
                        .append(Json.sha(normalized));
                } else input.append(",,,");
                input.append('\n');
            }
            try (var reader = new java.io.StringReader(input.toString())) {
                return copy.copyIn("COPY intake_stage FROM STDIN WITH (FORMAT csv)",reader);
            } catch (IOException e) { throw new java.sql.SQLException("Local staging stream failed",e); }
        });
        db.sql.update("""
            INSERT INTO evidence(manifest_id,row_number,raw_sha) SELECT ?,row_number,raw_sha FROM intake_stage ORDER BY row_number
            """,manifest);
        db.sql.update("""
            INSERT INTO source_record(cell_id,namespace,source_id,canonical_sha,canonical,evidence_id,payout_id,related_payment,arrived_at)
            SELECT DISTINCT ON (i.namespace,i.source_id) ?,i.namespace,i.source_id,i.canonical_sha,i.normalized,
                e.id,i.normalized->>'payout_id',i.normalized->>'payment_id',?
            FROM intake_stage i JOIN evidence e USING(row_number) WHERE e.manifest_id=? AND i.namespace IS NOT NULL
            ORDER BY i.namespace,i.source_id,i.row_number
            ON CONFLICT(cell_id,namespace,source_id) DO NOTHING
            """,db.cell,db.now(),manifest);
        return db.sql.query("""
            WITH candidates AS (
                SELECT e.row_number,e.id AS evidence,s.id AS receipt,s.evidence_id AS original_evidence,
                    CASE WHEN s.id IS NULL THEN NULL WHEN s.evidence_id=e.id THEN 'ADMITTED'
                        WHEN s.canonical_sha=i.canonical_sha THEN 'DUPLICATE' ELSE 'CONFLICT' END AS disposition
                FROM intake_stage i JOIN evidence e USING(row_number)
                LEFT JOIN source_record s ON s.cell_id=? AND s.namespace=i.namespace AND s.source_id=i.source_id
                WHERE e.manifest_id=?
            ), deliveries AS (
                INSERT INTO source_delivery(evidence_id,source_record_id,disposition)
                SELECT evidence,receipt,disposition FROM candidates WHERE disposition IS NOT NULL
            )
            SELECT row_number,evidence,receipt,original_evidence,disposition FROM candidates ORDER BY row_number
            """,(rs,i) -> new Staged(rs.getLong(1),rs.getLong(2),rs.getLong(3),rs.getLong(4),rs.getString(5)),db.cell,manifest);
    }

    private Intake ingest(long evidenceId, Parsed row) {
        if (row.error() != null) {
            db.sql.update("INSERT INTO rejected_row(evidence_id,reason) VALUES(?,?)",evidenceId,row.error());
            return new Intake("INVALID",0,"REJECTED",null);
        }
        Source source = row.source();
        if (!ownership.owns(source.merchant(),db.cell)) {
            String ownedBy = ownership.routes().get(source.merchant());
            db.sql.update("INSERT INTO parked_delivery(evidence_id,merchant,expected_cell,reason) VALUES(?,?,?,?)",
                evidenceId,source.merchant(),ownedBy,ownedBy == null ? "OWNER_UNKNOWN" : "WRONG_OWNER");
            return new Intake("PARKED",0,"PENDING",null);
        }
        String fingerprint = Json.sha(source.canonical());
        var inserted = db.one("""
            INSERT INTO source_record(cell_id,namespace,source_id,canonical_sha,canonical,evidence_id,payout_id,related_payment,arrived_at)
            VALUES(?,?,?,?,?::jsonb,?,?,?,?)
            ON CONFLICT(cell_id,namespace,source_id) DO NOTHING RETURNING id
            """,db.cell,source.namespace(),source.sourceId(),fingerprint,source.canonical(),evidenceId,
            source.payoutId(),source.paymentId(),db.now());
        long receipt;
        String disposition;
        UUID caseId = null;
        if (inserted != null) {
            receipt = Db.number(inserted,"id");
            match.match(receipt,source);
            disposition = "ADMITTED";
        } else {
            var existing = db.one("""
                SELECT id,canonical_sha,evidence_id FROM source_record WHERE cell_id=? AND namespace=? AND source_id=?
                """,db.cell,source.namespace(),source.sourceId());
            receipt = Db.number(existing,"id");
            if (fingerprint.equals(existing.get("canonical_sha"))) {
                disposition = "DUPLICATE";
            } else {
                disposition = "CONFLICT";
                caseId = reviewConflict(receipt,Db.number(existing,"evidence_id"),evidenceId,fingerprint);
            }
        }
        db.sql.update("INSERT INTO source_delivery(evidence_id,source_record_id,disposition) VALUES(?,?,?)",evidenceId,receipt,disposition);
        String state = db.string("SELECT state FROM source_record WHERE id=?",receipt);
        return new Intake(disposition,receipt,state,caseId);
    }

    private UUID reviewConflict(long receipt, long originalEvidence, long alternateEvidence, String fingerprint) {
        return reviews.open(conflictKey(receipt,fingerprint),"SOURCE_ID_CONFLICT",receipt,
            List.of(originalEvidence,alternateEvidence),List.of());
    }

    private static String conflictKey(long id, String fingerprint) { return "conflict:" + id + ":" + fingerprint; }
    private UUID caseId(String key) {
        var row = db.one("SELECT id FROM review_case WHERE cell_id=? AND case_key=?",db.cell,key);
        return row == null ? null : (UUID) row.get("id");
    }

    private Submission register(String request, String authority, EvidenceStore.Ref ref) {
        UUID id = UUID.randomUUID();
        int inserted = db.sql.update("""
            INSERT INTO import_manifest(id,cell_id,request_key,authority,bucket,object_key,object_version,raw_sha,byte_length,created_at)
            VALUES(?,?,?,?,?,?,?,?,?,?) ON CONFLICT(cell_id,request_key) DO NOTHING
            """,id,db.cell,request,authority,ref.bucket(),ref.key(),ref.version(),ref.sha256(),ref.byteLength(),db.now());
        if (inserted == 1) return new Submission(id,false,"QUEUED");
        return equivalent(db.one("SELECT id,status,raw_sha,authority FROM import_manifest WHERE cell_id=? AND request_key=?",db.cell,request),
            authority,ref.sha256());
    }

    private Submission equivalent(Map<String,Object> row, String authority, String sha) {
        if (!sha.equals(row.get("raw_sha")) || !authority.equals(row.get("authority")))
            throw new DomainError(409,"IMPORT_KEY_CONFLICT","Import key already refers to different evidence");
        return new Submission((UUID)row.get("id"),true,Db.text(row,"status"));
    }

    private void counters(UUID id, int cursor, List<String> dispositions, boolean complete) {
        Map<String,Long> counts = new HashMap<>();
        dispositions.forEach(disposition -> counts.merge(disposition,1L,Long::sum));
        db.sql.update("""
            UPDATE import_manifest SET cursor_row=?,status=?,accepted_rows=accepted_rows+?,duplicate_rows=duplicate_rows+?,
                conflict_rows=conflict_rows+?,invalid_rows=invalid_rows+?,parked_rows=parked_rows+?
            WHERE cell_id=? AND id=?
            """,cursor,complete ? "COMPLETE" : "RUNNING",counts.getOrDefault("ADMITTED",0L),counts.getOrDefault("DUPLICATE",0L),
            counts.getOrDefault("CONFLICT",0L),counts.getOrDefault("INVALID",0L),counts.getOrDefault("PARKED",0L),db.cell,id);
    }

    private static EvidenceStore.Ref ref(Map<String,Object> row) {
        return new EvidenceStore.Ref(Db.text(row,"bucket"),Db.text(row,"object_key"),Db.text(row,"object_version"),
            Db.text(row,"raw_sha"),Db.number(row,"byte_length"));
    }

    private static Parsed parse(int index, String raw, String authority) {
        try {
            if (raw.length() > 16_384) throw new IllegalArgumentException("Row exceeds 16,384 characters");
            String rowAuthority = authority;
            if ("SIMULATOR".equals(authority)) {
                JsonNode type = Json.read(raw);
                if (type == null || !type.isObject()) throw new IllegalArgumentException("Expected simulator row object");
                rowAuthority = Source.Kind.valueOf(type.path("kind").asText()).authority;
            }
            return new Parsed(index,raw,Source.parse(raw,rowAuthority),null);
        } catch (IllegalArgumentException e) { return new Parsed(index,raw,null,e.getMessage()); }
    }

    private static List<String> decode(byte[] data) throws InvalidObject {
        try {
            if (data.length > 1 && (data[0]&255)==31 && (data[1]&255)==139) {
                try (var gzip = new GZIPInputStream(new ByteArrayInputStream(data))) {
                    data = gzip.readNBytes(64*1024*1024+1);
                    if (data.length > 64*1024*1024) throw new InvalidObject("Expanded input exceeds 64 MiB");
                }
            }
            String text = StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT).decode(ByteBuffer.wrap(data)).toString();
            return text.lines().toList();
        } catch (IOException e) {
            if (e instanceof InvalidObject invalid) throw invalid;
            throw new InvalidObject("Input is not well-formed UTF-8 or gzip");
        }
    }

    private static void checkUpload(String authority, byte[] raw) {
        checkAuthority(authority);
        if (raw.length == 0 || raw.length > EvidenceStore.MAX_BYTES)
            throw new IllegalArgumentException("Expected a file of 1 byte to 32 MiB");
    }
    private static void checkAuthority(String authority) {
        if (!Set.of("PAYMENT","PROCESSOR","BANK").contains(authority))
            throw new IllegalArgumentException("Unknown source authority");
    }
    private static void checkRequestKey(String request) {
        if (request == null || !request.matches("[A-Za-z0-9][A-Za-z0-9_.:-]{0,199}") || request.startsWith("payment-http:"))
            throw new IllegalArgumentException("Invalid import Idempotency-Key");
    }
    private static final class InvalidObject extends IOException { InvalidObject(String message) { super(message); } }
}
