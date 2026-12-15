package settlement;

/** The simulator books positive source amounts in USD minor units. */
record Money(long cents, String currency) {
    static final long MAX_CENTS = 9_000_000_000_000L;
    Money {
        if (!"USD".equals(currency) || cents <= 0 || cents > MAX_CENTS)
            throw new IllegalArgumentException("Expected positive integer USD cents within the supported range");
    }
}
