package settlement;

import com.fasterxml.jackson.databind.JsonNode;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.containers.PostgreSQLContainer;

import javax.sql.DataSource;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.sql.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;

import static org.junit.jupiter.api.Assertions.*;

class SettlementIT extends DbRig {
    @Test void postJournal_rollsBackEconomicsAndOutboxOnUnbalancedLines() throws Exception {
        for (boolean empty : List.of(false,true)) {
            try (var session = dataSource.getConnection(); var sql = session.createStatement()) {
                session.setAutoCommit(false);
                sql.execute("UPDATE cell_state SET epoch=2 WHERE cell_id='demo'");
                try (var result = sql.executeQuery("""
                    INSERT INTO journal(cell_id,economic_effect_key,currency) VALUES('demo','invalid','USD') RETURNING id
                    """)) {
                    assertTrue(result.next());
                    long id = result.getLong(1);
                    if (!empty) sql.execute("INSERT INTO journal_line VALUES("+id+",'demo','USD','BANK_CASH',100),("+
                        id+",'demo','USD','UNAPPLIED_BANK_RECEIPT',-99)");
                    sql.execute("INSERT INTO outbox(cell_id,destination,kind,aggregate_id,version,payload,journal_id) "+
                        "VALUES('demo','KAFKA','JOURNAL','invalid',1,'{}',"+id+")");
                }
                assertEquals("23514",assertThrows(SQLException.class,session::commit).getSQLState());
            }
        }
        assertEquals(1,db.count("SELECT epoch FROM cell_state"));
        assertEquals(0,db.count("SELECT count(*) FROM journal"));
        assertEquals(0,db.count("SELECT count(*) FROM journal_line"));
        assertEquals(0,db.count("SELECT count(*) FROM outbox"));
        assertThrows(RuntimeException.class,() -> db.tx(() -> {
            posting.post("rollback",PostingRules.BANK,100);
            throw new IllegalStateException("rollback");
        }));
        assertEquals(0,db.count("SELECT count(*) FROM outbox"));
        var result = db.tx(() -> posting.post("valid",PostingRules.BANK,100));
        assertThrows(RuntimeException.class,() -> db.sql.update("UPDATE journal_line SET signed_cents=2 WHERE journal_id=?",result.journalId()));
        assertThrows(RuntimeException.class,() -> db.sql.update("""
            INSERT INTO journal_line VALUES(?,'demo','USD','PAYOUT_IN_TRANSIT',1)
            """,result.journalId()));
    }

    @Test void migrateFromPreviousSchema() {
        db.sql.execute("DROP SCHEMA public CASCADE");
        db.sql.execute("CREATE SCHEMA public");
        Flyway.configure().dataSource(dataSource).target("4").load().migrate();
        long booked = db.tx(() -> posting.post("pre-upgrade",PostingRules.BANK,100)).journalId();
        Flyway.configure().dataSource(dataSource).load().migrate();
        assertEquals(booked,db.tx(() -> posting.post("pre-upgrade",PostingRules.BANK,100)).journalId());
    }

    @Test void samePostingAndConcurrentRefundsHaveOneWinner() throws Exception {
        race(() -> db.tx(() -> posting.post("same",PostingRules.CAPTURE,100)),
             () -> db.tx(() -> posting.post("same",PostingRules.CAPTURE,100)));
        assertEquals(1,db.count("SELECT count(*) FROM journal WHERE economic_effect_key='same'"));
        imports.payment(payment("CAPTURE","p",100));
        race(() -> imports.payment(payment("REFUND","r1",60)),() -> imports.payment(payment("REFUND","r2",60)));
        assertEquals(60,db.count("SELECT refunded FROM payment WHERE id='p'"));
        assertEquals(1,db.count("SELECT count(*) FROM review_case WHERE reason='REFUND_LIMIT'"));
        assertEquals(1,db.count("SELECT count(*) FROM refund"));
    }

    @Test void importRows_duplicateAndConflictHaveDifferentDisposition() throws Exception {
        String original = payment("CAPTURE","p",100);
        String conflicting = payment("CAPTURE","p",101);
        byte[] input = (original+"\n"+original+"\n"+conflicting+"\n{broken\n").getBytes(StandardCharsets.UTF_8);
        var submission = imports.submit("overlap","PAYMENT",input);
        imports.process(submission.id(),1);
        assertEquals(2,Db.number(imports.manifest(submission.id()),"cursor_row"));
        assertEquals(submission.id(),imports.submit("overlap","PAYMENT",input).id());
        imports.process(submission.id(),0);
        var state = imports.manifest(submission.id());
        assertEquals(1,Db.number(state,"accepted_rows"));
        assertEquals(1,Db.number(state,"duplicate_rows"));
        assertEquals(1,Db.number(state,"conflict_rows"));
        assertEquals(1,Db.number(state,"invalid_rows"));
        assertEquals(1,db.count("SELECT count(*) FROM journal"));
        UUID id = db.sql.queryForObject("SELECT id FROM review_case WHERE reason='SOURCE_ID_CONFLICT'",UUID.class);
        JsonNode evidence = reviews.get(id).get("evidence");
        assertEquals(2,evidence.size());
        assertEquals(original,new String(imports.evidence(evidence.get(0).get("evidence_id").longValue()),StandardCharsets.UTF_8));
        assertEquals(conflicting,new String(imports.evidence(evidence.get(1).get("evidence_id").longValue()),StandardCharsets.UTF_8));
        new EvidenceStore.Local(raw).put("demo","orphan".getBytes(StandardCharsets.UTF_8));
        assertEquals(1,imports.orphans().size());
    }

    @Test void corruptPartialImportBlocksWithoutStarvingNextManifest() throws Exception {
        String capture = payment("CAPTURE","p",100);
        byte[] original = String.join("\n",capture,capture,payment("REFUND","late",30)).getBytes(StandardCharsets.UTF_8);
        UUID oldest = imports.submit("older","PAYMENT",original).id();
        imports.process(oldest,1);
        var committed = imports.manifest(oldest);
        assertEquals("RUNNING",committed.get("status"));
        assertEquals(2,Db.number(committed,"cursor_row"));
        assertEquals(1,Db.number(committed,"accepted_rows"));
        assertEquals(1,Db.number(committed,"duplicate_rows"));
        long firstEvidence = db.count("SELECT id FROM evidence WHERE manifest_id=? AND row_number=1",oldest);

        clock.advance(Duration.ofSeconds(1));
        UUID next = imports.submit("healthy","BANK",bank("healthy",null,100).getBytes(StandardCharsets.UTF_8)).id();
        var file = raw.resolve(Db.text(committed,"object_key"));
        byte[] corrupt = original.clone();
        corrupt[0] ^= 1;
        Files.write(file,corrupt);

        assertTrue(imports.processNext());
        assertTrue(imports.processNext());
        assertFalse(imports.processNext());
        assertEquals("COMPLETE",imports.manifest(next).get("status"));
        var blocked = imports.manifest(oldest);
        assertEquals("BLOCKED",blocked.get("status"));
        assertNotNull(blocked.get("failure"));
        assertNull(blocked.get("scan_owner"));
        for (String field : List.of("cursor_row","accepted_rows","duplicate_rows","conflict_rows","invalid_rows",
                "parked_rows","raw_sha","object_version")) {
            assertEquals(committed.get(field),blocked.get(field),field);
        }
        assertEquals(2,db.count("SELECT count(*) FROM evidence WHERE manifest_id=?",oldest));
        assertEquals(firstEvidence,db.count("SELECT id FROM evidence WHERE manifest_id=? AND row_number=1",oldest));
        assertEquals(0,db.count("SELECT count(*) FROM refund"));

        assertThrows(EvidenceStore.Corrupt.class,() -> imports.resume(oldest));
        assertEquals("BLOCKED",imports.manifest(oldest).get("status"));
        Files.write(file,original);
        assertEquals(2,imports.resume(oldest));
        assertTrue(imports.processNext());
        assertFalse(imports.processNext());
        var complete = imports.manifest(oldest);
        assertEquals("COMPLETE",complete.get("status"));
        assertNull(complete.get("failure"));
        assertEquals(3,Db.number(complete,"cursor_row"));
        assertEquals(2,Db.number(complete,"accepted_rows"));
        assertEquals(1,Db.number(complete,"duplicate_rows"));
        assertEquals(3,db.count("SELECT count(*) FROM evidence WHERE manifest_id=?",oldest));
        assertEquals(firstEvidence,db.count("SELECT id FROM evidence WHERE manifest_id=? AND row_number=1",oldest));
        assertEquals(1,db.count("SELECT count(*) FROM refund"));
        assertEquals(1,db.count("SELECT count(*) FROM journal WHERE economic_effect_key='capture:sim-payment:p:recognized'"));
    }

    @Test void unreadableNewImportRemainsInvalid() throws Exception {
        UUID invalid = imports.submit("invalid-archive","PAYMENT",new byte[]{(byte)0xff}).id();
        assertTrue(imports.processNext());
        var failed = imports.manifest(invalid);
        assertEquals("INVALID_OBJECT",failed.get("status"));
        assertEquals(0,Db.number(failed,"cursor_row"));
        assertNotNull(failed.get("failure"));
        assertFalse(imports.processNext());
    }

    @Test void staleCorruptionCannotBlockResumedImport() throws Exception {
        byte[] original = String.join("\n",payment("CAPTURE","p",100),payment("REFUND","r1",20),
            payment("REFUND","r2",30)).getBytes(StandardCharsets.UTF_8);
        UUID id = imports.submit("archive-race","PAYMENT",original).id();
        imports.process(id,1);
        Path file = raw.resolve(Db.text(imports.manifest(id),"object_key"));
        Files.writeString(file,"corrupt");
        var reading = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var local = new EvidenceStore.Local(raw);
        EvidenceStore delayed = new EvidenceStore() {
            public Ref put(String cell, byte[] data) throws java.io.IOException { return local.put(cell,data); }
            public List<Ref> list(String cell) throws java.io.IOException { return local.list(cell); }
            public byte[] get(Ref ref) throws java.io.IOException {
                try {
                    return local.get(ref);
                } catch (EvidenceStore.Corrupt error) {
                    reading.countDown();
                    try {
                        if (!release.await(10,TimeUnit.SECONDS)) throw new java.io.IOException("Timed out waiting for resume");
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new java.io.IOException(interrupted);
                    }
                    throw error;
                }
            }
        };
        var staleWorker = new ImportService(db,delayed,match,reviews,new Ownership(Map.of(),false),2);
        try (var executor = Executors.newSingleThreadExecutor()) {
            var stale = executor.submit(() -> { staleWorker.process(id,0); return null; });
            try {
                assertTrue(reading.await(10,TimeUnit.SECONDS));
                assertTrue(imports.processNext());
                assertEquals("BLOCKED",imports.manifest(id).get("status"));
                Files.write(file,original);
                assertEquals(2,imports.resume(id));
            } finally {
                release.countDown();
            }
            stale.get(10,TimeUnit.SECONDS);
        }
        assertEquals("RUNNING",imports.manifest(id).get("status"));
        assertTrue(imports.processNext());
        assertEquals("COMPLETE",imports.manifest(id).get("status"));
        assertEquals(2,db.count("SELECT count(*) FROM refund"));
    }

    @Test void tinyLateArrivalAndRestatementKeepEveryCent() throws Exception {
        fixture("BANK");
        fixture("PROCESSOR");
        fixture("PAYMENT");
        var before = snapshot("B-2");
        var expected = Json.MAPPER.readTree(Path.of("fixtures/tiny/expected.json").toFile());
        expected.get("B-2").fields().forEachRemaining(e -> assertEquals(e.getValue(),before.get(e.getKey()),e.getKey()));
        expected.get("balances").fields().forEachRemaining(e -> assertEquals(e.getValue().longValue(),balance(e.getKey())));
        expected.get("journals").fields().forEachRemaining(e -> e.getValue().fields().forEachRemaining(line -> {
            assertEquals(line.getValue().longValue(),db.count("""
                SELECT l.signed_cents FROM journal j JOIN journal_line l ON l.journal_id=j.id
                WHERE j.economic_effect_key=? AND l.account_code=?
                """,e.getKey(),line.getKey()));
        }));
        process("late","BANK",bank("B-3","L-2",100));
        JsonNode closed = snapshot("B-2");
        assertEquals(2600,closed.get("observed_cents").longValue());
        assertEquals(0,closed.get("leg_variance_cents").longValue());
        assertEquals(0,balance("PAYOUT_IN_TRANSIT"));
        process("corrected","BANK",bank("B-2-revised","L-2",2550).replace("}",",\"corrects_source_id\":\"B-2\"}"));
        UUID id = db.sql.queryForObject("SELECT id FROM review_case WHERE reason='CORRECTION_REQUIRES_REVIEW'",UUID.class);
        match.manual(id,1,"reviewer","APPROVE_CORRECTION","Corrected bank statement",null,null);
        assertEquals(7650,balance("BANK_CASH"));
        assertEquals(50,balance("PAYOUT_IN_TRANSIT"));
        assertEquals(2600,snapshot("B-2").get("observed_cents").longValue());
        assertEquals("SOURCE_REVERSED",snapshot("B-2").get("reason").textValue());
        assertEquals(2,db.count("SELECT count(*) FROM journal WHERE reversal_of_journal_id IS NOT NULL"));
        assertThrows(DomainError.class,() -> match.manual(id,1,"reviewer","REJECT","Old version",null,null));
    }

    @Test void allocateConcurrentReceipts_preservesBankAndLegLimits() throws Exception {
        fixture("PROCESSOR");
        race(() -> process("racing-2","BANK",bank("B-2","L-2",2600)),
             () -> process("racing-3","BANK",bank("B-3","L-2",2600)));
        assertEquals(2700,db.count("SELECT allocated FROM payout_leg WHERE id='L-2'"));
        assertEquals(2500,db.count("SELECT sum(observed-allocated)::bigint FROM bank_deposit"));
        assertEquals(2500,-balance("UNAPPLIED_BANK_RECEIPT"));
        assertEquals(0,db.count("""
            SELECT count(*) FROM (SELECT journal_id FROM journal_line GROUP BY journal_id HAVING sum(signed_cents)<>0) bad
            """));
    }

    @Test void ambiguousAndAgedRowsKeepBookedCashUntilReviewed() throws Exception {
        String leg1 = Files.readAllLines(Path.of("fixtures/tiny/processor.jsonl")).get(1);
        process("legs","PROCESSOR",leg1+"\n"+leg1.replace("PL-1","PL-3").replace("L-1","L-3").replace("PO-001","PO-002"));
        process("no-reference","BANK",bank("B-4",null,5000));
        assertEquals("PENDING",snapshot("B-4").get("state").textValue());
        imports.payment(payment("REFUND","early",20));
        clock.advance(Duration.ofHours(25));
        assertEquals(2,match.ageDependencies(100));
        assertEquals("AMBIGUOUS_MATCH",snapshot("B-4").get("reason").textValue());
        assertEquals(0,db.count("SELECT allocated FROM bank_deposit WHERE id='B-4'"));
        UUID id = db.sql.queryForObject("SELECT id FROM review_case WHERE reason='AMBIGUOUS_MATCH'",UUID.class);
        match.manual(id,1,"reviewer","APPROVE_ALLOCATION","Verified deposit reference","L-1",5000L);
        assertEquals("MATCHED",snapshot("B-4").get("state").textValue());
        imports.payment(payment("CAPTURE","p",100));
        assertEquals(20,db.count("SELECT refunded FROM payment WHERE id='p'"));
        assertEquals(0,db.count("SELECT count(*) FROM pending_dependency"));
    }

}
