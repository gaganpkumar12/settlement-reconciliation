package settlement;

import java.util.Map;

enum PostingRules {
    CAPTURE(Account.PROCESSOR_RECEIVABLE, Account.MERCHANT_PAYABLE),
    REFUND(Account.MERCHANT_PAYABLE, Account.PROCESSOR_RECEIVABLE),
    FEE(Account.MERCHANT_PAYABLE, Account.PROCESSOR_RECEIVABLE),
    PAYOUT(Account.PAYOUT_IN_TRANSIT, Account.PROCESSOR_RECEIVABLE),
    BANK(Account.BANK_CASH, Account.UNAPPLIED_BANK_RECEIPT),
    ALLOCATION(Account.UNAPPLIED_BANK_RECEIPT, Account.PAYOUT_IN_TRANSIT);

    enum Account { PROCESSOR_RECEIVABLE, MERCHANT_PAYABLE, PAYOUT_IN_TRANSIT, BANK_CASH, UNAPPLIED_BANK_RECEIPT }
    final Account debit;
    final Account credit;
    PostingRules(Account debit, Account credit) { this.debit = debit; this.credit = credit; }
    Map<Account, Long> lines(long cents) {
        new Money(cents, "USD");
        return Map.of(debit, cents, credit, Math.negateExact(cents));
    }
}
