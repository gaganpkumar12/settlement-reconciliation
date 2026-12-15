package settlement;

import java.time.temporal.ChronoUnit;
import java.util.*;

final class MatchService {
    private final Db db;
    private final PostingService posting;
    private final ReviewStore reviews;
    private final Explanations explanations;

    MatchService(Db db, PostingService posting, ReviewStore reviews, Explanations explanations) {
        this.db = db;
        this.posting = posting;
        this.reviews = reviews;
        this.explanations = explanations;
    }

    <T> T inBatch(java.util.function.Supplier<T> body) { return explanations.inBatch(body); }

    void match(long receipt, Source source) { match(receipt, source, false, false); }

    private void match(long receipt, Source source, boolean aged, boolean authorizedCorrection) {
        if (source.correctsSourceId() != null && !authorizedCorrection) {
            var previous = receipt(source.namespace(), source.correctsSourceId());
            List<Long> evidence = new ArrayList<>(List.of(evidence(receipt)));
            if (previous != null) evidence.add(Db.number(previous, "evidence_id"));
            reviews.open("correction:" + receipt, "CORRECTION_REQUIRES_REVIEW", receipt, evidence, List.of());
            state(receipt, "REVIEW");
            return;
        }
        switch (source.kind()) {
            case CAPTURE, REFUND -> payment(receipt,source);
            case FEE -> {
                posting.post(source.effect(), PostingRules.FEE, source.amountCents());
                admitted(receipt);
                explanations.refreshFamily(source.payoutId());
            }
            case PAYOUT -> payout(receipt, source);
            case BANK -> bank(receipt, source, aged);
            case CONFIRM_CAPTURE, CONFIRM_REFUND -> confirm(receipt, source);
        }
    }

    private void payment(long receipt, Source source) {
        var result = db.one("SELECT * FROM recognize_payment(?,?,?,?,?,?,?,?)",
            db.cell,source.kind().name(),receipt,source.paymentId(),source.merchant(),source.payoutId(),source.amountCents(),source.effect());
        switch (Db.text(result,"outcome")) {
            case "ADMITTED" -> {
                if (Boolean.TRUE.equals(result.get("aged"))) reviews.autoClose("dependency:"+receipt,"PREREQUISITE_ARRIVED");
                if (Boolean.TRUE.equals(result.get("recheck"))) {
                    if (source.kind() == Source.Kind.CAPTURE) revisit("PAYMENT",source.paymentId());
                    revisit("PAYMENT_SOURCE",source.sourceId());
                }
                if (result.get("family_id") != null) explanations.refreshFamily(Db.text(result,"family_id"));
            }
            case "WAIT" -> pending("PAYMENT",source.paymentId(),receipt);
            default -> reviewSource(receipt,Db.text(result,"outcome"),List.of(evidence(Db.number(result,"related_receipt"))));
        }
    }

    private void confirm(long receipt, Source source) {
        var primary = receipt("sim-payment",source.referenceId());
        if (primary == null || "PENDING".equals(primary.get("state"))) {
            pending("PAYMENT_SOURCE",source.referenceId(),receipt);
            return;
        }
        Source original = canonical(primary);
        boolean detailAgrees = source.amountCents() == original.amountCents() &&
            source.merchant().equals(original.merchant()) &&
            (source.paymentId() == null || source.paymentId().equals(original.paymentId())) &&
            (source.kind() == Source.Kind.CONFIRM_CAPTURE ? original.kind() == Source.Kind.CAPTURE : original.kind() == Source.Kind.REFUND);
        if (!detailAgrees || !"ADMITTED".equals(primary.get("state"))) {
            reviewSource(receipt,"CONFIRMATION_MISMATCH",List.of(Db.number(primary,"evidence_id")));
            return;
        }
        String payout = original.payoutId();
        if (payout == null && original.paymentId() != null)
            payout = db.sql.query("SELECT payout_id FROM payment WHERE cell_id=? AND id=?",
                rs -> rs.next() ? rs.getString(1) : null,db.cell,original.paymentId());
        if (source.payoutId() != null && !source.payoutId().equals(payout)) {
            reviewSource(receipt,"CONFIRMATION_MISMATCH",List.of(Db.number(primary,"evidence_id")));
            return;
        }
        db.sql.update("UPDATE source_record SET related_payment=?,payout_id=? WHERE id=?",
            original.paymentId(),payout,receipt);
        admitted(receipt);
        if (payout != null) explanations.refreshFamily(payout);
    }

    private void payout(long receipt, Source source) {
        var existingLeg = db.one("SELECT receipt_id FROM payout_leg WHERE cell_id=? AND id=?",db.cell,source.legId());
        if (existingLeg != null) {
            reviewSource(receipt,"PAYOUT_LEG_CONFLICT",List.of(evidence(Db.number(existingLeg,"receipt_id"))));
            return;
        }
        db.sql.update("""
            INSERT INTO payout(cell_id,id,merchant,expected,current_effect) VALUES(?,?,?,?,?)
            ON CONFLICT(cell_id,id) DO NOTHING
            """,db.cell,source.payoutId(),source.merchant(),source.payoutCents(),"payout:"+source.payoutId()+":transit");
        var family = db.one("SELECT * FROM payout WHERE cell_id=? AND id=? FOR UPDATE",db.cell,source.payoutId());
        if (!source.merchant().equals(family.get("merchant")) || source.payoutCents() != Db.number(family,"expected") ||
            Db.number(family,"leg_total") + source.amountCents() > source.payoutCents()) {
            reviewSource(receipt,"PAYOUT_TERMS_CONFLICT",List.of());
            return;
        }
        long previousLegTotal = Db.number(family,"leg_total");
        db.sql.update("UPDATE payout SET leg_total=leg_total+?,version=version+1 WHERE cell_id=? AND id=?",
            source.amountCents(),db.cell,source.payoutId());
        db.sql.update("""
            INSERT INTO payout_leg(cell_id,id,payout_id,merchant,destination,expected,event_at,receipt_id)
            VALUES(?,?,?,?,?,?,?,?)
            """,db.cell,source.legId(),source.payoutId(),source.merchant(),source.destination(),
            source.amountCents(),source.occurredAt().atOffset(java.time.ZoneOffset.UTC),receipt);
        if (previousLegTotal == 0)
            posting.post("payout:"+source.payoutId()+":transit",PostingRules.PAYOUT,source.payoutCents());
        admitted(receipt);
        revisit("LEG",source.legId());
        explanations.refreshFamily(source.payoutId());
    }

    private void bank(long receipt, Source source, boolean aged) {
        String id = source.bankId();
        var inserted = db.one("""
            INSERT INTO bank_deposit(cell_id,id,merchant,destination,leg_ref,observed,event_at,receipt_id)
            VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(cell_id,id) DO NOTHING RETURNING id
            """,db.cell,id,source.merchant(),source.destination(),source.legId(),source.amountCents(),
            source.occurredAt().atOffset(java.time.ZoneOffset.UTC),receipt);
        if (inserted != null) posting.post(source.effect(),PostingRules.BANK,source.amountCents());
        if (source.legId() != null) {
            var leg = leg(source.legId());
            if (leg == null) {
                pending("LEG",source.legId(),receipt);
                explanations.refresh(id,"PENDING_LEG");
                return;
            }
            if (!compatible(source,leg) || (source.payoutId() != null && !source.payoutId().equals(leg.get("payout_id")))) {
                reviewBank(receipt,source,"REFERENCE_MISMATCH",List.of(leg));
                return;
            }
            if (!withinWindow(source,leg)) {
                reviewBank(receipt,source,"DATE_MISMATCH",List.of(leg));
                return;
            }
            long cents = Math.min(source.amountCents(),Db.number(leg,"expected") - Db.number(leg,"allocated"));
            if (cents <= 0) {
                reviewBank(receipt,source,"OVER_RECEIPT",List.of(leg));
                return;
            }
            allocate(id,source.legId(),cents,"allocation:"+id+":"+source.legId());
            admitted(receipt);
            explanations.refreshFamily(Db.text(leg,"payout_id"));
            return;
        }
        if (!aged) {
            pending("CANDIDATES",source.merchant(),receipt);
            explanations.refresh(id,"PENDING_CANDIDATE_WINDOW");
            return;
        }
        var candidates = db.sql.queryForList("""
            SELECT * FROM payout_leg WHERE cell_id=? AND merchant=? AND destination=?
                AND event_at BETWEEN ? AND ? AND (?::text IS NULL OR payout_id=?)
            ORDER BY id
            """,db.cell,source.merchant(),source.destination(),
            source.occurredAt().minus(7,ChronoUnit.DAYS).atOffset(java.time.ZoneOffset.UTC),
            source.occurredAt().plus(1,ChronoUnit.DAYS).atOffset(java.time.ZoneOffset.UTC),source.payoutId(),source.payoutId());
        var exact = candidates.stream().filter(candidate -> Db.number(candidate,"expected") -
            Db.number(candidate,"allocated") == source.amountCents()).toList();
        if (exact.size() != 1) {
            reviewBank(receipt,source,exact.size() > 1 ? "AMBIGUOUS_MATCH" :
                candidates.isEmpty() ? "NO_CANDIDATE" : "AMOUNT_MISMATCH",exact.isEmpty() ? candidates : exact);
            return;
        }
        var chosen = exact.getFirst();
        String legId = Db.text(chosen,"id");
        allocate(id,legId,source.amountCents(),"allocation:"+id+":"+legId);
        admitted(receipt);
        explanations.refreshFamily(Db.text(chosen,"payout_id"));
    }

    void allocate(String bank, String leg, long cents, String key) {
        new Money(cents,"USD");
        var bankRow = db.one("SELECT * FROM bank_deposit WHERE cell_id=? AND id=? FOR UPDATE",db.cell,bank);
        var legRow = leg(leg);
        if (bankRow == null || legRow == null || Boolean.TRUE.equals(bankRow.get("reversed")) ||
            !Objects.equals(bankRow.get("merchant"),legRow.get("merchant")) ||
            !Objects.equals(bankRow.get("destination"),legRow.get("destination")))
            throw new DomainError(422,"INVALID_ALLOCATION","Bank and payout leg do not have compatible ownership");
        if (db.one("SELECT id FROM allocation WHERE cell_id=? AND id=?",db.cell,key) != null) return;
        var otherPayout = db.one("""
            SELECT 1 AS different FROM allocation a JOIN payout_leg l ON l.cell_id=a.cell_id AND l.id=a.leg_id
            WHERE a.cell_id=? AND a.bank_id=? AND l.payout_id<>? AND
            """ + Explanations.ACTIVE_ALLOCATION + " LIMIT 1",db.cell,bank,legRow.get("payout_id"));
        if (otherPayout != null)
            throw new DomainError(422,"PAYOUT_MISMATCH","One deposit must remain in one payout family");
        int bankChanged = db.sql.update("""
            UPDATE bank_deposit SET allocated=allocated+? WHERE cell_id=? AND id=? AND allocated+?<=observed
            """,cents,db.cell,bank,cents);
        int legChanged = db.sql.update("""
            UPDATE payout_leg SET allocated=allocated+? WHERE cell_id=? AND id=? AND allocated+?<=expected
            """,cents,db.cell,leg,cents);
        if (bankChanged != 1 || legChanged != 1)
            throw new DomainError(409,"ALLOCATION_LIMIT","Bank balance or leg residual changed");
        long journal = posting.post(key,PostingRules.ALLOCATION,cents).journalId();
        db.sql.update("INSERT INTO allocation(cell_id,id,bank_id,leg_id,cents,journal_id) VALUES(?,?,?,?,?,?)",
            db.cell,key,bank,leg,cents,journal);
        db.sql.update("UPDATE payout SET version=version+1 WHERE cell_id=? AND id=?",db.cell,legRow.get("payout_id"));
    }

    int ageDependencies(int limit) {
        var candidates = db.sql.queryForList("""
            SELECT d.required_type,d.required_id,d.child_id,s.canonical::text AS canonical FROM pending_dependency d
            JOIN source_record s ON s.id=d.child_id WHERE d.cell_id=? AND NOT d.aged AND d.expires_at<=?
            ORDER BY d.expires_at,d.child_id LIMIT ?
            """,db.cell,db.now(),limit);
        for (var row : candidates) db.tx(() -> {
            Source source = canonical(row);
            db.fence();
            db.lockMerchant(source.merchant());
            long id = Db.number(row,"child_id");
            int changed = db.sql.update("""
                UPDATE pending_dependency SET aged=true WHERE cell_id=? AND child_id=? AND required_type=?
                    AND required_id=? AND NOT aged AND expires_at<=?
                """,db.cell,id,row.get("required_type"),row.get("required_id"),db.now());
            if (changed == 0) return null;
            if ("CANDIDATES".equals(row.get("required_type"))) {
                match(id,source,true,false);
                db.sql.update("DELETE FROM pending_dependency WHERE cell_id=? AND child_id=?",db.cell,id);
            } else if (source.kind() == Source.Kind.BANK) {
                reviewBank(id,source,"DEPENDENCY_EXPIRED",List.of());
            } else {
                reviewSource(id,"DEPENDENCY_EXPIRED",List.of());
            }
            return null;
        });
        return candidates.size();
    }

    private void revisit(String type, String key) {
        var pending = db.sql.queryForList("""
            SELECT d.child_id,s.canonical::text AS canonical FROM pending_dependency d JOIN source_record s ON s.id=d.child_id
            WHERE d.cell_id=? AND d.required_type=? AND d.required_id=? ORDER BY s.source_id
            """,db.cell,type,key);
        pending.forEach(row -> match(Db.number(row,"child_id"),canonical(row)));
    }
    private void pending(String type, String key, long id) {
        db.sql.update("""
            INSERT INTO pending_dependency(cell_id,required_type,required_id,child_id,expires_at)
            VALUES(?,?,?,?,?) ON CONFLICT DO NOTHING
            """,db.cell,type,key,id,db.now().plusHours(24));
    }
    private void admitted(long id) {
        var aged = db.one("""
            WITH removed AS (
                DELETE FROM pending_dependency WHERE cell_id=? AND child_id=? RETURNING aged
            )
            UPDATE source_record SET state='ADMITTED' WHERE cell_id=? AND id=?
            RETURNING EXISTS(SELECT 1 FROM removed WHERE aged) AS aged
            """,db.cell,id,db.cell,id);
        if (Boolean.TRUE.equals(aged.get("aged"))) reviews.autoClose("dependency:"+id,"PREREQUISITE_ARRIVED");
    }
    private void state(long id, String state) {
        db.sql.update("UPDATE source_record SET state=? WHERE id=? AND cell_id=?",state,id,db.cell);
    }
    private void reviewBank(long receipt, Source source, String reason, List<Map<String,Object>> legs) {
        List<Long> evidence = new ArrayList<>(List.of(evidence(receipt)));
        List<String> ids = new ArrayList<>();
        legs.forEach(leg -> { evidence.add(evidence(Db.number(leg,"receipt_id"))); ids.add(Db.text(leg,"id")); });
        reviews.open("match:"+source.bankId(),reason,receipt,evidence,ids);
        state(receipt,"REVIEW");
        if (!reason.equals("DEPENDENCY_EXPIRED"))
            db.sql.update("DELETE FROM pending_dependency WHERE cell_id=? AND child_id=?",db.cell,receipt);
        explanations.refresh(source.bankId(),reason);
    }
    private void reviewSource(long id, String reason, Collection<Long> extras) {
        List<Long> evidence = new ArrayList<>(extras);
        evidence.add(evidence(id));
        reviews.open("dependency:"+id,reason,id,evidence,List.of());
        state(id,"REVIEW");
        if (!reason.equals("DEPENDENCY_EXPIRED"))
            db.sql.update("DELETE FROM pending_dependency WHERE cell_id=? AND child_id=?",db.cell,id);
    }
    Map<String,Object> receipt(String namespace, String id) {
        return db.one("SELECT id,evidence_id,canonical::text,state FROM source_record WHERE cell_id=? AND namespace=? AND source_id=?",
            db.cell,namespace,id);
    }
    static Source canonical(Map<String,Object> row) {
        String canonical = Db.text(row,"canonical");
        return Source.parse(canonical,Source.Kind.valueOf(Json.read(canonical).get("kind").asText()).authority);
    }
    long evidence(long receipt) { return db.count("SELECT evidence_id FROM source_record WHERE cell_id=? AND id=?",db.cell,receipt); }
    Map<String,Object> leg(String id) {
        return db.one("SELECT * FROM payout_leg WHERE cell_id=? AND id=? FOR UPDATE",db.cell,id);
    }
    private static boolean compatible(Source source, Map<String,Object> leg) {
        return source.merchant().equals(leg.get("merchant")) && source.destination().equals(leg.get("destination"));
    }
    private static boolean withinWindow(Source source, Map<String,Object> leg) {
        var start = Db.time(leg,"event_at").toInstant();
        return !source.occurredAt().isBefore(start.minus(1,ChronoUnit.DAYS)) &&
            !source.occurredAt().isAfter(start.plus(7,ChronoUnit.DAYS));
    }

    void manual(UUID id, long version, String actor, String action, String reason, String legId, Long cents) {
        db.tx(() -> {
            db.fence();
            var before = db.one("""
                SELECT c.case_key,c.receipt_id,s.canonical::text AS canonical
                FROM review_case c JOIN source_record s ON s.id=c.receipt_id WHERE c.cell_id=? AND c.id=?
                """,db.cell,id);
            if (before == null) throw new DomainError(404,"UNKNOWN_CASE","Review case does not exist");
            Source source = canonical(before);
            db.lockMerchant(source.merchant());
            long receipt = Db.number(before,"receipt_id");
            String key = Db.text(before,"case_key");
            Map<String,Object> detail = new LinkedHashMap<>();
            if (legId != null) detail.put("leg_id",legId);
            if (cents != null) detail.put("cents",cents);
            reviews.resolve(id,version,actor,action,reason,detail);
            switch (action) {
                case "REJECT" -> {
                    db.sql.update("DELETE FROM pending_dependency WHERE cell_id=? AND child_id=?",db.cell,receipt);
                    if (key.startsWith("match:")) {
                        long allocated = db.count("SELECT allocated FROM bank_deposit WHERE cell_id=? AND id=?",db.cell,source.bankId());
                        if (allocated == 0) explanations.refresh(source.bankId(),"REJECTED_BY_REVIEW");
                        else explanations.refresh(source.bankId(),null);
                    }
                }
                case "APPROVE_ALLOCATION" -> {
                    if (!key.startsWith("match:") || source.kind() != Source.Kind.BANK || cents == null)
                        throw new DomainError(422,"INVALID_RESOLUTION","Select a bank match case and a positive allocation");
                    Source.requireId(legId);
                    allocate(source.bankId(),legId,cents,"allocation:"+source.bankId()+":"+legId+":review:"+id+":"+version);
                    admitted(receipt);
                    explanations.refreshFamily(Db.text(leg(legId),"payout_id"));
                }
                case "APPROVE_CORRECTION" -> {
                    if (!key.startsWith("correction:")) throw new DomainError(422,"INVALID_RESOLUTION","Select a correction case");
                    correct(receipt,source,actor,reason);
                }
                default -> throw new DomainError(422,"INVALID_RESOLUTION","Unknown review action");
            }
            return null;
        });
    }

    private void correct(long replacementReceipt, Source replacement, String actor, String reason) {
        var prior = receipt(replacement.namespace(),replacement.correctsSourceId());
        if (prior == null || !"ADMITTED".equals(prior.get("state")))
            throw new DomainError(422,"INVALID_CORRECTION","Find an active original source record");
        Source original = canonical(prior);
        if (original.kind() != replacement.kind() || !original.merchant().equals(replacement.merchant()) ||
            !Objects.equals(original.paymentId(),replacement.paymentId()) ||
            !Objects.equals(original.payoutId(),replacement.payoutId()) ||
            !Objects.equals(original.legId(),replacement.legId()) ||
            !Objects.equals(original.destination(),replacement.destination()))
            throw new DomainError(422,"INVALID_CORRECTION","The revision must retain the original economic ownership");
        long priorReceipt = Db.number(prior,"id");
        String reverse = "revision:"+replacement.effect()+":reverse";
        switch (original.kind()) {
            case CAPTURE -> {
                int changed = db.sql.update("""
                    UPDATE payment SET captured=?,receipt_id=?,version=version+1
                    WHERE cell_id=? AND id=? AND receipt_id=? AND refunded<=?
                    """,replacement.amountCents(),replacementReceipt,db.cell,original.paymentId(),priorReceipt,replacement.amountCents());
                if (changed != 1) throw new DomainError(409,"REFUND_LIMIT","Replacement cannot cover refunds already booked");
                posting.reverse(reverse,original.effect(),actor,reason);
                posting.post(replacement.effect(),PostingRules.CAPTURE,replacement.amountCents());
                state(priorReceipt,"SUPERSEDED");
                admitted(replacementReceipt);
                revisit("PAYMENT_SOURCE",replacement.sourceId());
                if (replacement.payoutId() != null) explanations.refreshFamily(replacement.payoutId());
            }
            case REFUND -> {
                db.sql.update("UPDATE payment SET refunded=refunded-?,version=version+1 WHERE cell_id=? AND id=?",
                    original.amountCents(),db.cell,original.paymentId());
                posting.reverse(reverse,original.effect(),actor,reason);
                state(priorReceipt,"SUPERSEDED");
                match(replacementReceipt,replacement,false,true);
                if (!"ADMITTED".equals(receipt(replacement.namespace(),replacement.sourceId()).get("state")))
                    throw new DomainError(409,"REFUND_LIMIT","Replacement exceeds the refundable amount");
            }
            case FEE -> {
                posting.reverse(reverse,original.effect(),actor,reason);
                state(priorReceipt,"SUPERSEDED");
                match(replacementReceipt,replacement,false,true);
            }
            case BANK -> {
                var effects = db.sql.queryForList("""
                    SELECT a.*,l.payout_id FROM allocation a JOIN payout_leg l ON l.cell_id=a.cell_id AND l.id=a.leg_id
                    WHERE a.cell_id=? AND a.bank_id=? AND
                    """ + Explanations.ACTIVE_ALLOCATION + " ORDER BY a.leg_id,a.id",db.cell,original.bankId());
                Set<String> payouts = new TreeSet<>();
                for (var effect : effects) {
                    String effectId = Db.text(effect,"id");
                    String reversal = reverse+":"+effectId;
                    String legId = Db.text(effect,"leg_id");
                    long amount = Db.number(effect,"cents");
                    long journal = posting.reverse(reversal,effectId,actor,reason).journalId();
                    db.sql.update("""
                        INSERT INTO allocation(cell_id,id,bank_id,leg_id,cents,journal_id,reversal_of)
                        VALUES(?,?,?,?,?,?,?)
                        """,db.cell,reversal,original.bankId(),legId,amount,journal,effectId);
                    db.sql.update("UPDATE payout_leg SET allocated=allocated-? WHERE cell_id=? AND id=?",amount,db.cell,legId);
                    payouts.add(Db.text(effect,"payout_id"));
                }
                db.sql.update("UPDATE bank_deposit SET allocated=0,reversed=true WHERE cell_id=? AND id=?",db.cell,original.bankId());
                posting.reverse(reverse,original.effect(),actor,reason);
                state(priorReceipt,"SUPERSEDED");
                reviews.autoClose("match:"+original.bankId(),"SOURCE_REVERSED");
                explanations.refresh(original.bankId(),"SOURCE_REVERSED");
                match(replacementReceipt,replacement,false,true);
                payouts.forEach(explanations::refreshFamily);
            }
            case PAYOUT -> {
                var family = db.one("SELECT * FROM payout WHERE cell_id=? AND id=? FOR UPDATE",db.cell,original.payoutId());
                var leg = leg(original.legId());
                long nextTotal = Math.addExact(Math.subtractExact(Db.number(family,"leg_total"),original.amountCents()),
                    replacement.amountCents());
                if (Db.number(leg,"receipt_id") != priorReceipt || nextTotal > replacement.payoutCents() ||
                    Db.number(leg,"allocated") > replacement.amountCents())
                    throw new DomainError(409,"PAYOUT_LIMIT","Replacement conflicts with booked allocations or payout terms");
                String replacementEffect = "revision:"+replacement.effect()+":transit";
                posting.reverse(reverse,Db.text(family,"current_effect"),actor,reason);
                posting.post(replacementEffect,PostingRules.PAYOUT,replacement.payoutCents());
                db.sql.update("""
                    UPDATE payout SET expected=?,leg_total=?,current_effect=?,version=version+1 WHERE cell_id=? AND id=?
                    """,replacement.payoutCents(),nextTotal,replacementEffect,db.cell,original.payoutId());
                db.sql.update("UPDATE payout_leg SET expected=?,event_at=?,receipt_id=? WHERE cell_id=? AND id=?",
                    replacement.amountCents(),replacement.occurredAt().atOffset(java.time.ZoneOffset.UTC),
                    replacementReceipt,db.cell,original.legId());
                state(priorReceipt,"SUPERSEDED");
                admitted(replacementReceipt);
                explanations.refreshFamily(original.payoutId());
            }
            case CONFIRM_CAPTURE, CONFIRM_REFUND -> {
                match(replacementReceipt,replacement,false,true);
                if (!"ADMITTED".equals(receipt(replacement.namespace(),replacement.sourceId()).get("state")))
                    throw new DomainError(409,"CONFIRMATION_MISMATCH","Replacement conflicts with the authoritative payment evidence");
                state(priorReceipt,"SUPERSEDED");
                if (replacement.payoutId() != null) explanations.refreshFamily(replacement.payoutId());
            }
        }
    }
}
