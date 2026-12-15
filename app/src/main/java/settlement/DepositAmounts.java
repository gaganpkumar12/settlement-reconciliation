package settlement;

record DepositAmounts(long observedCents, long allocatedCents, long unallocatedCents,
                      Long expectedLegCents, Long legVarianceCents,
                      Long totalPayoutExpectedCents, Long totalPayoutAllocatedCents,
                      String reason, String state) {
    static DepositAmounts matched(long observed, long allocated, long expectedLeg, long legAllocated,
                                  long payoutExpected, long payoutAllocated) {
        long unapplied = Math.subtractExact(observed, allocated);
        long variance = Math.subtractExact(legAllocated, expectedLeg);
        if (allocated < 0 || unapplied < 0 || variance > 0 || payoutAllocated > payoutExpected)
            throw new IllegalArgumentException("Invalid deposit amounts");
        String reason = unapplied > 0 ? "OVER_RECEIPT" : variance < 0 ? "SHORT_RECEIPT" : "SETTLED";
        return new DepositAmounts(observed, allocated, unapplied, expectedLeg, variance, payoutExpected,
            payoutAllocated, reason, "SETTLED".equals(reason) ? "MATCHED" : "PARTIAL");
    }
}
