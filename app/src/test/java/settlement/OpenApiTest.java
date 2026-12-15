package settlement;

import org.junit.jupiter.api.Test;
import org.yaml.snakeyaml.Yaml;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class OpenApiTest {
    @Test void packagedContractIncludesAccountingAndReviewRoutes() throws Exception {
        try (var spec = getClass().getResourceAsStream("/openapi.yaml")) {
            assertNotNull(spec);
            Map<String,Object> contract = new Yaml().load(spec);
            assertTrue(contract.get("openapi").toString().startsWith("3.1"));
            Map<?,?> paths = (Map<?,?>) contract.get("paths");
            assertTrue(((Map<?,?>) paths.get("/v1/deposits/{id}/explanation")).containsKey("get"));
            assertTrue(((Map<?,?>) paths.get("/v1/review/{id}/resolutions")).containsKey("post"));
        }
    }
}
