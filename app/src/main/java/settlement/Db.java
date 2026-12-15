package settlement;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import javax.sql.DataSource;
import java.time.*;
import java.util.*;
import java.util.function.Supplier;

final class Db {
    final JdbcTemplate sql;
    final TransactionTemplate transaction;
    final String cell;
    final Clock clock;

    Db(DataSource dataSource, String cell, Clock clock) {
        this.sql = new JdbcTemplate(dataSource);
        this.transaction = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
        this.cell = Source.requireId(cell);
        this.clock = clock;
    }

    <T> T tx(Supplier<T> body) { return transaction.execute(status -> body.get()); }
    void fence() {
        if (!Boolean.TRUE.equals(sql.queryForObject("SELECT cell_write_gate(?)",Boolean.class,cell)))
            throw new DomainError(503, "CELL_FENCED", "Financial writes are paused for this cell");
    }
    void lockMerchant(String merchant) {
        sql.query("SELECT pg_advisory_xact_lock(hashtextextended(?, 0))", rs -> {}, cell + ":" + merchant);
    }
    void lockMerchants(List<String> sortedMerchants) {
        if (sortedMerchants.isEmpty()) return;
        sql.query("""
            SELECT pg_advisory_xact_lock(hashtextextended(?||':'||merchant,0))
            FROM (SELECT jsonb_array_elements_text(?::jsonb) AS merchant ORDER BY 1) AS ordered
            """,rs -> {},cell,Json.write(sortedMerchants));
    }
    Map<String, Object> one(String query, Object... args) {
        return sql.query(query, rs -> rs.next() ? new org.springframework.jdbc.core.ColumnMapRowMapper().mapRow(rs, 0) : null, args);
    }
    long count(String query, Object... args) { return sql.queryForObject(query, Long.class, args); }
    String string(String query, Object... args) { return sql.queryForObject(query, String.class, args); }
    OffsetDateTime now() { return clock.instant().atOffset(ZoneOffset.UTC); }
    static long number(Map<String, Object> row, String field) { return ((Number) row.get(field)).longValue(); }
    static String text(Map<String, Object> row, String field) { return (String) row.get(field); }
    static OffsetDateTime time(Map<String, Object> row, String field) {
        Object value = row.get(field);
        return value instanceof java.sql.Timestamp timestamp ? timestamp.toInstant().atOffset(ZoneOffset.UTC) : (OffsetDateTime) value;
    }
}
