package settlement;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.context.annotation.Profile;
import org.springframework.http.*;
import org.springframework.web.bind.annotation.*;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.*;

@RestController
@Profile("api")
@RequestMapping("/v1")
final class Api {
    private final Db db;
    private final ImportService imports;
    private final ReviewStore reviews;
    private final MatchService match;
    private final Map<String,String> tokens;

    Api(Db db, ImportService imports, ReviewStore reviews, MatchService match) {
        this.db = db;
        this.imports = imports;
        this.reviews = reviews;
        this.match = match;
        tokens = Map.of("writer",token("WRITE_TOKEN"),"finance",token("READ_TOKEN"),"reviewer",token("REVIEW_TOKEN"));
        if (new HashSet<>(tokens.values()).size() != tokens.size())
            throw new IllegalStateException("API roles require distinct bearer tokens");
    }

    @PostMapping(value = "/payment-events", consumes = "application/json")
    ResponseEntity<?> payment(@RequestHeader(value="Authorization",required=false) String bearer, HttpServletRequest request) throws IOException {
        authorize(bearer,"writer");
        var result = imports.payment(new String(bytes(request,16_384),StandardCharsets.UTF_8));
        int status = switch (result.disposition()) {
            case "CONFLICT" -> 409;
            case "PARKED" -> 202;
            default -> 200;
        };
        return ResponseEntity.status(status).body(Json.read(Json.write(result)));
    }

    @PostMapping("/imports")
    ResponseEntity<?> submit(@RequestHeader(value="Authorization",required=false) String bearer,
        @RequestHeader("Idempotency-Key") String key,@RequestParam String authority,HttpServletRequest request) throws IOException {
        authorize(bearer,"writer");
        ImportService.Submission submission;
        if (request.getContentType() != null &&
            MediaType.parseMediaType(request.getContentType()).isCompatibleWith(MediaType.valueOf("application/vnd.settlement.evidence+json"))) {
            JsonNode pointer = Json.read(new String(bytes(request,16_384),StandardCharsets.UTF_8));
            if (pointer == null || !pointer.isObject() || !pointer.path("byte_length").isIntegralNumber() ||
                !pointer.path("byte_length").canConvertToLong()) throw new IllegalArgumentException("Invalid evidence pointer");
            submission = imports.submitPointer(key,authority,new EvidenceStore.Ref(pointer.path("bucket").asText(),
                pointer.path("key").asText(),pointer.path("version").asText(),pointer.path("sha256").asText(),
                pointer.path("byte_length").asLong()));
        } else {
            submission = imports.submit(key,authority,bytes(request,EvidenceStore.MAX_BYTES));
        }
        String queue = Settings.get("IMPORT_QUEUE","");
        if (!queue.isBlank() && !submission.replay()) {
            try (var sqs = Settings.sqs()) {
                sqs.sendMessage(r -> r.queueUrl(queue).messageBody(Json.write(Map.of("manifest_id",submission.id()))));
            } catch (RuntimeException failure) {
                org.slf4j.LoggerFactory.getLogger(Api.class).warn("Import {} was committed. Manifest sweep will retry delivery.",submission.id());
            }
        }
        int status = submission.replay() ? 200 : 202;
        return ResponseEntity.status(status).location(java.net.URI.create("/v1/imports/"+submission.id()))
            .body(Json.read(Json.write(submission)));
    }

    @GetMapping("/imports/{id}")
    Object manifest(@RequestHeader(value="Authorization",required=false) String bearer,@PathVariable UUID id) {
        authorize(bearer,"writer","finance","reviewer");
        var result = new LinkedHashMap<>(imports.manifest(id));
        result.remove("request_key");
        result.put("rejected_rows",db.sql.queryForList("""
            SELECT e.id AS evidence_id,e.row_number,r.reason,e.raw_sha AS row_sha
            FROM rejected_row r JOIN evidence e ON r.evidence_id=e.id WHERE e.manifest_id=? ORDER BY e.row_number LIMIT 100
            """,id));
        return result;
    }

    @GetMapping("/deposits/{id}/explanation")
    ResponseEntity<?> explanation(@RequestHeader(value="Authorization",required=false) String bearer,
        @PathVariable String id,@RequestParam(required=false) Long version) {
        authorize(bearer,"finance","reviewer");
        Source.requireId(id);
        if (version != null && version < 1) throw new IllegalArgumentException("Version must be positive");
        var authoritative = db.one("SELECT version FROM latest_explanation WHERE cell_id=? AND deposit_id=?",db.cell,id);
        if (authoritative == null) throw new DomainError(404,"UNKNOWN_DEPOSIT","Deposit does not exist");
        long expected = Db.number(authoritative,"version");
        if (version != null) {
            var row = db.one("""
                SELECT snapshot::text FROM deposit_explanation WHERE cell_id=? AND deposit_id=? AND version=?
                """,db.cell,id,version);
            if (row == null) throw new DomainError(404,"UNKNOWN_VERSION","Explanation version does not exist");
            return ResponseEntity.ok().eTag("\""+version+"\"").body(Json.read(Db.text(row,"snapshot")));
        }
        var projection = db.one("""
            SELECT version,snapshot::text,projected_at FROM reporting_view WHERE namespace=? AND cell_id=? AND deposit_id=?
            """,Settings.reportNamespace(),db.cell,id);
        ObjectNode freshness = Json.MAPPER.createObjectNode();
        freshness.put("authoritative_version",expected);
        freshness.set("partition_offsets",Json.MAPPER.valueToTree(db.sql.queryForList("""
            SELECT topic,partition_id,next_offset,updated_at FROM reporting_watermark WHERE namespace=? AND topic=?
            ORDER BY partition_id
            """,Settings.reportNamespace(),Settings.topic())));
        if (projection == null) {
            freshness.put("status","AWAITING_PROJECTION");
            return ResponseEntity.status(202).header("Retry-After","1").body(Map.of("deposit_id",id,"freshness",freshness));
        }
        long projected = Db.number(projection,"version");
        freshness.put("projected_version",projected);
        freshness.put("projected_at",Db.time(projection,"projected_at").toInstant().toString());
        freshness.put("status",projected >= expected ? "CURRENT" : "LAGGING");
        ObjectNode snapshot = (ObjectNode)Json.read(Db.text(projection,"snapshot"));
        snapshot.set("freshness",freshness);
        return ResponseEntity.ok().eTag("\""+projected+"\"").body(snapshot);
    }

    @GetMapping("/review")
    Object review(@RequestHeader(value="Authorization",required=false) String bearer,
        @RequestParam(required=false) UUID after,@RequestParam(defaultValue="50") int limit) {
        authorize(bearer,"reviewer");
        if (limit < 1 || limit > 100) throw new IllegalArgumentException("limit must be 1–100");
        var cases = reviews.list(after,limit);
        var result = new LinkedHashMap<String,Object>();
        result.put("cases",cases);
        if (cases.size() == limit) result.put("next_after",cases.getLast().get("case_id"));
        return result;
    }

    @GetMapping("/review/{id}")
    ResponseEntity<?> reviewCase(@RequestHeader(value="Authorization",required=false) String bearer,@PathVariable UUID id) {
        authorize(bearer,"reviewer");
        JsonNode body = reviews.get(id);
        return ResponseEntity.ok().eTag("\""+body.get("version").asLong()+"\"").body(body);
    }

    @PostMapping(value = "/review/{id}/resolutions",consumes = "application/json")
    ResponseEntity<?> resolve(@RequestHeader(value="Authorization",required=false) String bearer,
        @RequestHeader(value="If-Match",required=false) String matchHeader,@PathVariable UUID id,HttpServletRequest request) throws IOException {
        String actor = authorize(bearer,"reviewer");
        JsonNode body = Json.read(new String(bytes(request,16_384),StandardCharsets.UTF_8));
        if (body == null || !body.isObject()) throw new IllegalArgumentException("Expected a resolution object");
        long version;
        if (matchHeader != null && matchHeader.matches("\"[0-9]{1,18}\""))
            version = Long.parseLong(matchHeader.substring(1,matchHeader.length()-1));
        else if (matchHeader == null && body.path("expected_version").isIntegralNumber() && body.path("expected_version").canConvertToLong())
            version = body.path("expected_version").asLong();
        else throw new IllegalArgumentException("Supply If-Match or expected_version");
        String reason = body.path("reason").asText("");
        String action = body.path("action").asText("");
        String leg = body.path("leg_id").textValue();
        JsonNode centsNode = body.get("cents");
        if (reason.isBlank() || reason.length() > 500 || version < 1 ||
            (centsNode != null && (!centsNode.isIntegralNumber() || !centsNode.canConvertToLong())))
            throw new IllegalArgumentException("Invalid reason, version or amount");
        match.manual(id,version,actor,action,reason,leg,centsNode == null ? null : centsNode.asLong());
        return reviewCase(bearer,id);
    }

    @GetMapping("/evidence/{id}")
    ResponseEntity<?> evidence(@RequestHeader(value="Authorization",required=false) String bearer,@PathVariable long id,
        @RequestParam(defaultValue="false") boolean object) throws IOException {
        authorize(bearer,"reviewer");
        if (object) return ResponseEntity.status(303).location(imports.evidenceUrl(id)).header("Cache-Control","private, no-store").build();
        return ResponseEntity.ok().contentType(MediaType.APPLICATION_OCTET_STREAM)
            .header("Content-Disposition","attachment; filename=\"evidence-"+id+".json\"")
            .header("Cache-Control","private, no-store").body(imports.evidence(id));
    }

    @ExceptionHandler(DomainError.class)
    ResponseEntity<?> domainError(DomainError error) {
        return ResponseEntity.status(error.status).body(Map.of("code",error.code,"message",error.getMessage()));
    }
    @ExceptionHandler({IllegalArgumentException.class,org.springframework.web.bind.ServletRequestBindingException.class})
    ResponseEntity<?> validation(Exception error) {
        return ResponseEntity.unprocessableEntity().body(Map.of("code","VALIDATION","message",error.getMessage()));
    }
    @ExceptionHandler(IOException.class)
    ResponseEntity<?> unavailable(IOException error) {
        return ResponseEntity.status(503).body(Map.of("code","EVIDENCE_UNAVAILABLE","message","Evidence could not be read or archived"));
    }

    private String authorize(String bearer, String... allowed) {
        if (bearer == null || !bearer.startsWith("Bearer "))
            throw new DomainError(401,"AUTH_REQUIRED","A bearer token is required");
        byte[] presented = bearer.substring(7).getBytes(StandardCharsets.UTF_8);
        String actor = null;
        for (var entry : tokens.entrySet()) if (MessageDigest.isEqual(presented,entry.getValue().getBytes(StandardCharsets.UTF_8))) actor = entry.getKey();
        if (actor == null) throw new DomainError(401,"AUTH_REQUIRED","Bearer token was not recognized");
        if (!Arrays.asList(allowed).contains(actor)) throw new DomainError(403,"FORBIDDEN","This role cannot access the resource");
        return actor;
    }
    private static String token(String name) {
        String token = Settings.get(name,"");
        if (token.length() < 24) throw new IllegalStateException("SETTLEMENT_"+name+" must contain at least 24 characters");
        return token;
    }
    private static byte[] bytes(HttpServletRequest request,int limit) throws IOException {
        byte[] body = request.getInputStream().readNBytes(limit+1);
        if (body.length > limit) throw new IllegalArgumentException("Request exceeds "+limit+" bytes");
        return body;
    }
}
