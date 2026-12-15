package settlement;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.nio.file.*;
import java.time.Instant;
import java.util.*;

final class TinyDemo {
    static JsonNode run(Path fixture) throws java.io.IOException {
        Map<String, Map<PostingRules.Account, Long>> journals = new LinkedHashMap<>();
        Map<String, Source> legs = new LinkedHashMap<>();
        Map<String, Long> residual = new LinkedHashMap<>();
        Map<String, Source> deposits = new LinkedHashMap<>();
        Map<String, Long> allocations = new LinkedHashMap<>();
        Map<String, List<String>> evidence = new LinkedHashMap<>();
        for (String authority : List.of("PAYMENT", "PROCESSOR", "BANK")) {
            String file = authority.toLowerCase(Locale.ROOT) + ".jsonl";
            List<String> rows = Files.readAllLines(fixture.resolve(file));
            for (int row = 0; row < rows.size(); row++) {
                String raw = rows.get(row);
                Source source = Source.parse(raw, authority);
                String pointer = file + "#" + (row + 1) + "@sha256:" + Json.sha(raw);
                evidence.computeIfAbsent(authority, key -> new ArrayList<>()).add(pointer);
                if (source.kind() == Source.Kind.PAYOUT) {
                    legs.put(source.legId(), source);
                    residual.put(source.legId(), source.amountCents());
                    journals.putIfAbsent("payout:" + source.payoutId() + ":transit", PostingRules.PAYOUT.lines(source.payoutCents()));
                    continue;
                }
                journals.put(source.effect(), PostingRules.valueOf(source.kind().name()).lines(source.amountCents()));
                if (source.kind() == Source.Kind.BANK) {
                    long allocated = Math.min(source.amountCents(), residual.get(source.legId()));
                    deposits.put(source.bankId(), source);
                    allocations.put(source.bankId(), allocated);
                    residual.compute(source.legId(), (key, previous) -> Math.subtractExact(previous, allocated));
                    journals.put("allocation:" + source.bankId() + ":" + source.legId(), PostingRules.ALLOCATION.lines(allocated));
                }
            }
        }
        Map<PostingRules.Account, Long> balances = new EnumMap<>(PostingRules.Account.class);
        for (PostingRules.Account account : PostingRules.Account.values()) balances.put(account, 0L);
        journals.values().forEach(lines -> lines.forEach((account, amount) -> balances.merge(account, amount, Math::addExact)));
        long totalAllocated = allocations.values().stream().reduce(0L, Math::addExact);
        ObjectNode result = Json.MAPPER.createObjectNode();
        result.set("journals", Json.MAPPER.valueToTree(journals));
        result.set("balances", Json.MAPPER.valueToTree(balances));
        result.set("leg_residual_cents", Json.MAPPER.valueToTree(residual));
        Set<String> reviews = new TreeSet<>();
        deposits.forEach((bankId, bank) -> {
            Source leg = legs.get(bank.legId());
            DepositAmounts amount = DepositAmounts.matched(bank.amountCents(), allocations.get(bankId), leg.amountCents(),
                leg.amountCents() - residual.get(bank.legId()), leg.payoutCents(), totalAllocated);
            ObjectNode explanation = Json.MAPPER.valueToTree(amount);
            explanation.set("evidence", Json.MAPPER.valueToTree(evidence));
            explanation.put("as_of", Instant.now().toString());
            result.set(bankId, explanation);
            if (!amount.reason().equals("SETTLED")) reviews.add(amount.reason());
        });
        result.set("review_reasons", Json.MAPPER.valueToTree(reviews));
        return Json.read(Json.write(result));
    }

    public static void main(String[] args) throws Exception {
        Path fixture = Path.of(args.length == 0 ? "fixtures/tiny" : args[0]);
        JsonNode actual = run(fixture);
        JsonNode expected = Json.MAPPER.readTree(fixture.resolve("expected.json").toFile());
        for (String field : List.of("balances", "journals", "leg_residual_cents", "review_reasons"))
            if (!expected.get(field).equals(actual.get(field))) throw new IllegalStateException("Fixture differs at " + field);
        expected.get("B-2").fields().forEachRemaining(field -> {
            if (!field.getValue().equals(actual.at("/B-2/" + field.getKey())))
                throw new IllegalStateException("B-2 differs at " + field.getKey());
        });
        System.out.println(actual.toPrettyString());
    }
}
