package settlement;

import com.fasterxml.jackson.databind.JsonNode;

import java.io.IOException;
import java.nio.file.*;
import java.util.*;

record Ownership(Map<String,String> routes, boolean enforced) {
    static Ownership read(Path file) throws IOException {
        if (file == null) return new Ownership(Map.of(),false);
        JsonNode nodes = Json.read(Files.readString(file));
        if (!nodes.isObject()) throw new IllegalArgumentException("Ownership manifest must map merchants to cells");
        Map<String,String> routes = new TreeMap<>();
        nodes.fields().forEachRemaining(entry -> routes.put(Source.requireId(entry.getKey()),Source.requireId(entry.getValue().textValue())));
        return new Ownership(Map.copyOf(routes),true);
    }
    boolean owns(String merchant, String cell) { return !enforced || cell.equals(routes.get(merchant)); }
}
