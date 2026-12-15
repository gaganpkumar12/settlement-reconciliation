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

abstract class DbRig {
    static PostgreSQLContainer<?> container;
    static DataSource dataSource;
    @TempDir Path raw;
    Db db;
    PostingService posting;
    ImportService imports;
    ReviewStore reviews;
    MatchService match;
    MutableClock clock;

    @BeforeAll static void database() {
        String url = System.getenv("TEST_DATABASE_URL");
        String user = System.getenv("TEST_DATABASE_USER");
        String password = System.getenv("TEST_DATABASE_PASSWORD");
        if (url == null) {
            container = new PostgreSQLContainer<>("postgres:18.6-alpine").withDatabaseName("settlement_test");
            container.start();
            url = container.getJdbcUrl();
            user = container.getUsername();
            password = container.getPassword();
        }
        if (!url.matches("jdbc:postgresql://[^/]+/settlement_test([?].*)?"))
            throw new IllegalArgumentException("Integration tests recreate only the dedicated settlement_test schema");
        dataSource = new DriverManagerDataSource(url,user,password);
    }

    @AfterAll static void stopDatabase() { if (container != null) container.stop(); }

    @BeforeEach void setup() {
        clock = new MutableClock();
        db = new Db(dataSource,"demo",clock);
        db.sql.execute("DROP SCHEMA public CASCADE");
        db.sql.execute("CREATE SCHEMA public");
        Flyway.configure().dataSource(dataSource).load().migrate();
        posting = new PostingService(db);
        reviews = new ReviewStore(db);
        var explanations = new Explanations(db,reviews);
        match = new MatchService(db,posting,reviews,explanations);
        imports = new ImportService(db,new EvidenceStore.Local(raw),match,reviews,new Ownership(Map.of(),false),2);
    }

    void fixture(String authority) throws Exception {
        process("fixture:"+authority,authority,Files.readString(Path.of("fixtures/tiny",authority.toLowerCase(Locale.ROOT)+".jsonl")));
    }
    Object process(String key, String authority, String rawInput) throws Exception {
        var result = imports.submit(key,authority,rawInput.getBytes(StandardCharsets.UTF_8));
        imports.process(result.id(),0);
        return result;
    }
    long balance(String account) {
        return db.count("SELECT coalesce(sum(signed_cents),0)::bigint FROM journal_line WHERE account_code=?",account);
    }
    JsonNode snapshot(String id) {
        return Json.read(db.string("""
            SELECT snapshot::text FROM latest_explanation l JOIN deposit_explanation USING(cell_id,deposit_id,version)
            WHERE l.cell_id='demo' AND l.deposit_id=?
            """,id));
    }
    static String payment(String kind, String id, long cents) {
        return """
            {"kind":"%s","source_id":"%s","merchant":"merchant-A","payment_id":"p","amount_cents":%d,
             "currency":"USD","occurred_at":"2026-01-02T00:00:00Z"}
            """.formatted(kind,id,cents).replace("\n","");
    }
    static String bank(String id, String leg, long cents) {
        return """
            {"kind":"BANK","source_id":"%s","merchant":"merchant-A","destination":"bank-A","amount_cents":%d,
             "currency":"USD","occurred_at":"2026-01-03T09:00:00Z"%s}
            """.formatted(id,cents,leg == null ? "" : ",\"leg_id\":\""+leg+"\"").replace("\n","");
    }
    static void race(Callable<?> a, Callable<?> b) throws Exception {
        var barrier = new CyclicBarrier(2);
        try (var pool = Executors.newFixedThreadPool(2)) {
            var first = pool.submit(() -> { barrier.await(); return a.call(); });
            var second = pool.submit(() -> { barrier.await(); return b.call(); });
            first.get(20,TimeUnit.SECONDS);
            second.get(20,TimeUnit.SECONDS);
        }
    }
    static final class MutableClock extends Clock {
        private Instant time = Instant.parse("2026-01-03T10:00:00Z");
        void advance(Duration duration) { time = time.plus(duration); }
        @Override public Instant instant() { return time; }
        @Override public ZoneId getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(ZoneId zone) { return this; }
    }
}
