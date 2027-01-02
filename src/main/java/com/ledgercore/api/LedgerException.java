package com.ledgercore.api;

import java.util.UUID;
import org.springframework.http.HttpStatus;

/** A request the ledger refuses. Thrown inside a transaction, so it also rolls it back. */
public class LedgerException extends RuntimeException {

    private final HttpStatus status;
    private final String code;

    private LedgerException(HttpStatus status, String code, String detail) {
        super(detail);
        this.status = status;
        this.code = code;
    }

    public HttpStatus status() {
        return status;
    }

    public String code() {
        return code;
    }

    public static LedgerException invalidRequest(String detail) {
        return new LedgerException(HttpStatus.BAD_REQUEST, "invalid-request", detail);
    }

    public static LedgerException accountNotFound(UUID id) {
        return new LedgerException(HttpStatus.NOT_FOUND, "account-not-found", "No account " + id);
    }

    public static LedgerException entryNotFound(UUID id) {
        return new LedgerException(HttpStatus.NOT_FOUND, "journal-entry-not-found", "No journal entry " + id);
    }

    public static LedgerException duplicateAccountCode(String accountCode) {
        return new LedgerException(HttpStatus.CONFLICT, "duplicate-account-code",
                "Account code already exists: " + accountCode);
    }

    public static LedgerException unbalanced(String detail) {
        return rule("unbalanced-entry", detail);
    }

    public static LedgerException currencyMismatch(UUID account, String accountCurrency, String entryCurrency) {
        return rule("currency-mismatch",
                "Account " + account + " is " + accountCurrency + " but the entry is " + entryCurrency);
    }

    public static LedgerException insufficientFunds(UUID account) {
        return rule("insufficient-funds", "Account " + account + " does not have sufficient funds");
    }

    public static LedgerException duplicateReversal(UUID entry) {
        return rule("duplicate-reversal", "Journal entry " + entry + " has already been reversed");
    }

    public static LedgerException amountOverflow() {
        return rule("amount-overflow", "Amounts exceed the supported range");
    }

    private static LedgerException rule(String code, String detail) {
        return new LedgerException(HttpStatus.UNPROCESSABLE_CONTENT, code, detail);
    }
}
