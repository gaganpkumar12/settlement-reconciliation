package settlement;

import org.junit.jupiter.api.Test;
import java.nio.charset.StandardCharsets;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class RoutingIT extends DbRig {
    @Test void wrongOwnerParksAndOnlyCurrentOwnerCanRedrive() throws Exception {
        db.sql.update("INSERT INTO cell_state(cell_id,writes_enabled) VALUES('cell-B',false)");
        db.sql.update("INSERT INTO account(cell_id,code,currency) SELECT 'cell-B',code,currency FROM account WHERE cell_id='demo'");
        var routes = new Ownership(Map.of("merchant-A","cell-B"),true);
        var archive = new EvidenceStore.Local(raw);
        var source = Settings.imports(db,archive,routes);
        String payload = payment("CAPTURE","p",100);
        var result = source.submit("misrouted","PAYMENT",payload.getBytes(StandardCharsets.UTF_8));
        source.process(result.id(),0);
        assertEquals(1,Db.number(source.manifest(result.id()),"parked_rows"));
        assertEquals(0,db.count("SELECT count(*) FROM journal"));
        long parked = db.count("SELECT evidence_id FROM parked_delivery");
        assertThrows(DomainError.class,() -> source.redriveParked("demo",parked));
        Db owner = new Db(dataSource,"cell-B",clock);
        var destination = Settings.imports(owner,archive,routes);
        assertEquals("CELL_FENCED",assertThrows(DomainError.class,
            () -> destination.redriveParked("demo",parked)).code);
        db.sql.update("UPDATE cell_state SET writes_enabled=true,epoch=epoch+1 WHERE cell_id='cell-B'");
        var admitted = destination.redriveParked("demo",parked);
        assertEquals(admitted.id(),destination.redriveParked("demo",parked).id());
        assertEquals(1,db.count("SELECT count(*) FROM journal WHERE cell_id='cell-B'"));
        assertEquals(1,db.count("SELECT count(*) FROM parked_delivery WHERE routed_at IS NOT NULL"));

        var unknown = source.submit("unknown","PAYMENT",payload.replace("merchant-A","other").getBytes(StandardCharsets.UTF_8));
        source.process(unknown.id(),0);
        assertEquals(1,db.count("SELECT count(*) FROM parked_delivery WHERE reason='OWNER_UNKNOWN'"));
    }
}
