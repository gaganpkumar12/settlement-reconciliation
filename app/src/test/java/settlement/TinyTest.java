package settlement;

import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

class TinyTest {
    @Test void handbookBalancesAndExplanation() throws Exception {
        JsonNode expected = Json.MAPPER.readTree(Path.of("fixtures/tiny/expected.json").toFile());
        JsonNode actual = TinyDemo.run(Path.of("fixtures/tiny"));
        for (String field : new String[]{"journals", "balances", "leg_residual_cents", "review_reasons"}) {
            assertEquals(expected.get(field), actual.get(field), field);
        }
        expected.get("B-2").fields().forEachRemaining(field ->
            assertEquals(field.getValue(), actual.at("/B-2/" + field.getKey()), field.getKey()));
        assertEquals(-100, actual.at("/B-2/leg_variance_cents").longValue());
    }

    @Test void rejectsFractionalCentsForeignCurrencyAndOverflow() {
        assertThrows(IllegalArgumentException.class, () -> new Money(0, "USD"));
        assertThrows(IllegalArgumentException.class, () -> new Money(1, "CAD"));
        assertThrows(IllegalArgumentException.class, () -> new Money(Long.MAX_VALUE, "USD"));
        assertThrows(IllegalArgumentException.class, () -> Source.parse("""
            {"kind":"BANK","source_id":"B","amount_cents":10.1,"currency":"USD","merchant":"m","destination":"d","occurred_at":"2026-01-03T00:00:00Z"}
            """, "BANK"));
    }
}
