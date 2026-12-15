package settlement;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.Set;
import java.util.regex.Pattern;

record Source(Kind kind, String sourceId, String merchant, String paymentId, String payoutId, String legId,
              String destination, long amountCents, Long payoutCents, String currency,
              Instant occurredAt, String correctsSourceId, String referenceId, int schemaVersion) {
    private static final Pattern ID = Pattern.compile("[A-Za-z0-9][A-Za-z0-9_.-]{0,99}");
    private static final Instant EARLIEST = Instant.parse("2000-01-01T00:00:00Z");
    private static final Instant LATEST = Instant.parse("2100-01-01T00:00:00Z");
    enum Kind {
        CAPTURE("PAYMENT", "sim-payment"), REFUND("PAYMENT", "sim-payment"),
        FEE("PROCESSOR", "sim-processor"), PAYOUT("PROCESSOR", "sim-processor"),
        CONFIRM_CAPTURE("PROCESSOR", "sim-processor"), CONFIRM_REFUND("PROCESSOR", "sim-processor"),
        BANK("BANK", "sim-bank");
        final String authority;
        final String namespace;
        Kind(String authority, String namespace) { this.authority = authority; this.namespace = namespace; }
    }

    static Source parse(String raw, String authority) {
        JsonNode root = Json.read(raw);
        if (!(root instanceof ObjectNode node)) throw new IllegalArgumentException("Expected an object");
        Set<String> allowed = Set.of("kind", "source_id", "merchant", "payment_id", "payout_id", "leg_id",
            "destination", "amount_cents", "payout_cents", "currency", "occurred_at", "corrects_source_id",
            "reference_id", "schema_version", "organization");
        node.fieldNames().forEachRemaining(key -> {
            if (!allowed.contains(key)) throw new IllegalArgumentException("Unknown field " + key);
        });
        Kind kind = Kind.valueOf(required(node, "kind"));
        if (!kind.authority.equals(authority)) throw new IllegalArgumentException("Wrong source authority");
        if (node.has("organization") && !"demo-finance".equals(required(node, "organization")))
            throw new IllegalArgumentException("Wrong organization");
        long schemaVersion = node.has("schema_version") ? cents(node, "schema_version") : 1;
        if (schemaVersion != 1) throw new IllegalArgumentException("Unsupported schema_version");
        String currency = required(node, "currency");
        long amount = new Money(cents(node, "amount_cents"), currency).cents();
        Long total = node.has("payout_cents") ? new Money(cents(node, "payout_cents"), currency).cents() : null;
        String payment = id(node, "payment_id", kind == Kind.CAPTURE || kind == Kind.REFUND);
        String payout = id(node, "payout_id", kind == Kind.PAYOUT || kind == Kind.FEE);
        String leg = id(node, "leg_id", kind == Kind.PAYOUT);
        String destination = id(node, "destination", kind == Kind.PAYOUT || kind == Kind.BANK);
        String reference = id(node, "reference_id", kind == Kind.CONFIRM_CAPTURE || kind == Kind.CONFIRM_REFUND);
        if (kind == Kind.PAYOUT && (total == null || total < amount))
            throw new IllegalArgumentException("payout_cents must cover the leg");
        if (total != null && kind != Kind.PAYOUT) throw new IllegalArgumentException("Unexpected payout_cents");
        Instant time;
        try { time = Instant.parse(required(node, "occurred_at")); }
        catch (DateTimeParseException e) { throw new IllegalArgumentException("Invalid occurred_at", e); }
        if (time.isBefore(EARLIEST) || !time.isBefore(LATEST))
            throw new IllegalArgumentException("occurred_at falls outside the supported interval");
        return new Source(kind, id(node, "source_id", true), id(node, "merchant", true), payment, payout, leg,
            destination, amount, total, currency, time, id(node, "corrects_source_id", false), reference, 1);
    }

    String canonical() { return Json.write(this); }
    String namespace() { return kind.namespace; }
    String effect() { return kind.name().toLowerCase(java.util.Locale.ROOT) + ":" + namespace() + ":" + sourceId + ":recognized"; }
    String bankId() { return sourceId; }
    static String requireId(String id) {
        if (id == null || !ID.matcher(id).matches()) throw new IllegalArgumentException("Invalid identifier");
        return id;
    }
    private static String id(JsonNode node, String name, boolean required) {
        if (!required && !node.hasNonNull(name)) return null;
        return requireId(required(node, name));
    }
    private static String required(JsonNode node, String name) {
        JsonNode value = node.get(name);
        if (value == null || !value.isTextual() || value.textValue().isBlank())
            throw new IllegalArgumentException("Expected text in " + name);
        return value.textValue();
    }
    private static long cents(JsonNode node, String name) {
        JsonNode value = node.get(name);
        if (value == null || !value.isIntegralNumber() || !value.canConvertToLong())
            throw new IllegalArgumentException("Expected integer in " + name);
        return value.longValue();
    }
}
