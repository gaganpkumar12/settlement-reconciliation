package settlement;

import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;

import static org.junit.jupiter.api.Assertions.*;

class PermutationIT extends DbRig {
    @Test void tinyEconomicsAndVarianceAreStableAcross100SeededArrivalOrders() throws Exception {
        var lines = new ArrayList<String>();
        for (String source : List.of("payment","processor","bank"))
            lines.addAll(Files.readAllLines(Path.of("fixtures/tiny",source+".jsonl")));
        JsonNode expected = Json.MAPPER.readTree(Path.of("fixtures/tiny/expected.json").toFile());
        try (var pooled = new com.zaxxer.hikari.HikariDataSource()) {
            var base = (org.springframework.jdbc.datasource.DriverManagerDataSource)dataSource;
            pooled.setJdbcUrl(base.getUrl());
            pooled.setUsername(base.getUsername());
            pooled.setPassword(base.getPassword());
            pooled.setMaximumPoolSize(3);
            for (int seed=0; seed<100; seed++) {
                var rows = new ArrayList<>(lines);
                Collections.shuffle(rows,new Random(4217L+seed));
                String cell = "seed-"+seed;
                Db test = new Db(pooled,cell,clock);
                test.sql.update("INSERT INTO cell_state(cell_id) VALUES(?)",cell);
                test.sql.update("INSERT INTO account(cell_id,code,currency) SELECT ?,code,currency FROM account WHERE cell_id='demo'",cell);
                var simulator = Settings.imports(test,new EvidenceStore.Local(raw),new Ownership(Map.of(),false));
                var manifest = simulator.submitSimulator("permutation",String.join("\n",rows).getBytes(StandardCharsets.UTF_8));
                simulator.process(manifest.id(),0);
                for (var balance : expected.get("balances").properties())
                    assertEquals(balance.getValue().longValue(),test.count("""
                        SELECT coalesce(sum(signed_cents),0)::bigint FROM journal_line WHERE cell_id=? AND account_code=?
                        """,cell,balance.getKey()),cell+" "+balance.getKey());
                JsonNode last = Json.read(test.string("""
                    SELECT snapshot::text FROM latest_explanation JOIN deposit_explanation USING(cell_id,deposit_id,version)
                    WHERE cell_id=? AND deposit_id='B-2'
                    """,cell));
                assertEquals(-100,last.path("leg_variance_cents").longValue(),cell);
                assertEquals(1,test.count("SELECT count(*) FROM review_case WHERE cell_id=? AND reason='SHORT_RECEIPT' AND state='OPEN'",cell),cell);
            }
        }
    }
}
