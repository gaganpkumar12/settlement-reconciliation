package settlement;

import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;

import java.lang.reflect.*;
import java.nio.file.*;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

class ReviewPageIT extends DbRig {
    static final String IDS = """
        SELECT id FROM review_case WHERE cell_id=? AND state='OPEN'
        AND id>coalesce(?::uuid,'00000000-0000-0000-0000-000000000000'::uuid) ORDER BY id LIMIT ?
        """;

    private List<JsonNode> original(Db store, ReviewStore reader, UUID after, int n) {
        return store.sql.query(IDS, (rs, row) -> rs.getObject(1,UUID.class),store.cell,after,n)
            .stream().map(reader::get).toList();
    }

    private void seed() throws Exception {
        fixture("PAYMENT");
        fixture("PROCESSOR");
        fixture("BANK");
        db.sql.update("UPDATE review_case SET state='RESOLVED'");
        db.sql.update("INSERT INTO cell_state(cell_id) VALUES('other')");
        db.sql.update("""
            INSERT INTO review_case(id,cell_id,case_key,reason,version,receipt_id,evidence_ids,candidate_legs)
            SELECT ('00000000-0000-0000-0000-'||lpad(n::text,12,'0'))::uuid,
                CASE WHEN n=3 THEN 'other' ELSE 'demo' END, 'case-'||n,'TEST',n,
                (SELECT max(id) FROM source_record),
                CASE WHEN n=1 OR n=3 THEN '{}'::bigint[] ELSE ARRAY(SELECT id FROM evidence ORDER BY id DESC LIMIT 3) END,
                ARRAY['L-2','L-3']
            FROM generate_series(1,103) n
            """);
    }

    @Test void compare() throws Exception {
        seed();
        var calls = new AtomicInteger();
        try (Connection real = dataSource.getConnection()) {
            Connection counted = (Connection) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[]{Connection.class}, (obj, method, args) -> {
                    if (method.getName().equals("prepareStatement")) calls.incrementAndGet();
                    try { return method.invoke(real,args); }
                    catch (InvocationTargetException e) { throw e.getCause(); }
                });
            var source = new SingleConnectionDataSource(counted,true);
            var store = new Db(source,"demo",clock);
            var reader = new ReviewStore(store);
            var page = reader.list(null,100);
            assertEquals(100,page.size());
            assertTrue(page.getFirst().path("evidence").isEmpty());
            var items = page.get(1).path("evidence");
            assertEquals(3,items.size());
            assertTrue(items.get(0).path("evidence_id").asLong() < items.get(1).path("evidence_id").asLong());
            var next = UUID.fromString(page.getLast().path("case_id").asText());
            var rest = reader.list(next,100);
            assertEquals(2,rest.size());
            assertEquals(original(store,reader,next,100),rest);
            assertTrue(reader.list(UUID.fromString(rest.getLast().path("case_id").asText()),100).isEmpty());
            assertEquals(1,new ReviewStore(new Db(source,"other",clock)).list(null,100).size());
            var output = new ArrayList<Map<String,Object>>();
            int trials = Integer.getInteger("page.trials", 2);
            for (int size : new int[]{10,50,100}) {
                var expected = original(store,reader,null,size);
                int bytes = Json.write(expected).getBytes(StandardCharsets.UTF_8).length;
                List<List<Long>> times = List.of(new ArrayList<>(),new ArrayList<>());
                for (int run=-4; run<trials; run++) {
                    for (int j=0;j<2;j++) {
                        int variant=(run+j)&1;
                        calls.set(0);
                        long start=System.nanoTime();
                        var rows=variant==0 ? original(store,reader,null,size) : reader.list(null,size);
                        long micros=(System.nanoTime()-start)/1000;
                        assertEquals(variant==0 ? size+1 : 1,calls.get());
                        assertEquals(expected,rows);
                        assertEquals(Json.write(expected),Json.write(rows));
                        if (run>=0) times.get(variant).add(micros);
                    }
                }
                for (int v=0;v<2;v++) {
                    var samples=times.get(v);
                    var sorted=samples.stream().sorted().toList();
                    output.add(Map.of("size",size,"variant",v==0?"original":"page_first","reads",v==0?size+1:1,
                        "bytes",bytes,"samples_us",samples,"p50_us",sorted.get((trials-1)/2),
                        "p95_us",sorted.get((int)Math.ceil(.95*trials)-1)));
                }
            }
            Files.writeString(Path.of("target/review-page.json"),Json.write(output)+"\n");
            var plans=new ArrayList<String>();
            for (String sql : List.of(IDS,ReviewStore.PAGE)) {
                plans.addAll(store.sql.queryForList("EXPLAIN (ANALYZE, BUFFERS) "+sql,String.class,"demo",null,100));
            }
            Files.write(Path.of("target/review-page-plan.txt"),plans);
        }
    }
}
