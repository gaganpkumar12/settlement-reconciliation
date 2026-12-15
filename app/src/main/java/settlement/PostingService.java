package settlement;

import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.*;

final class PostingService {
    record PostingCommand(String effect, Map<PostingRules.Account, Long> lines, Long reversalOf, String actor, String reason) {}
    record Result(long journalId, boolean replay) {}
    private final Db db;

    PostingService(Db db) { this.db = db; }

    Result post(String key, PostingRules rule, long cents) {
        return post(new PostingCommand(key, rule.lines(cents), null, null, null));
    }

    Result reverse(String key, String originalKey, String actor, String reason) {
        Long original = db.sql.queryForObject("SELECT id FROM journal WHERE cell_id=? AND economic_effect_key=?", Long.class,
            db.cell, originalKey);
        Map<PostingRules.Account, Long> lines = new EnumMap<>(PostingRules.Account.class);
        db.sql.query("SELECT account_code,signed_cents FROM journal_line WHERE journal_id=?", rs -> {
            lines.put(PostingRules.Account.valueOf(rs.getString("account_code")), Math.negateExact(rs.getLong("signed_cents")));
        }, original);
        return post(new PostingCommand(key, lines, original, actor, reason));
    }

    Result post(PostingCommand command) {
        if (!TransactionSynchronizationManager.isActualTransactionActive())
            throw new IllegalStateException("Posting requires the caller's transaction");
        return db.sql.execute((ConnectionCallback<Result>) connection -> {
            String[] accounts = command.lines().keySet().stream().map(Enum::name).toArray(String[]::new);
            Long[] cents = command.lines().values().toArray(Long[]::new);
            var accountArray = connection.createArrayOf("text", accounts);
            var centArray = connection.createArrayOf("bigint", cents);
            try (var statement = connection.prepareStatement("SELECT * FROM post_journal(?,?,?,?,?,?,?)")) {
                statement.setString(1, db.cell);
                statement.setString(2, command.effect());
                statement.setArray(3, accountArray);
                statement.setArray(4, centArray);
                statement.setObject(5, command.reversalOf(), java.sql.Types.BIGINT);
                statement.setString(6, command.actor());
                statement.setString(7, command.reason());
                try (var row = statement.executeQuery()) {
                    if (!row.next()) throw new IllegalStateException("Posting did not return a result");
                    return new Result(row.getLong(1), row.getBoolean(2));
                }
            } finally {
                accountArray.free();
                centArray.free();
            }
        });
    }
}
