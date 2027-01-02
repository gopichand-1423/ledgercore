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

    public static LedgerException reconciliationRunNotFound(UUID id) {
        return new LedgerException(HttpStatus.NOT_FOUND, "reconciliation-run-not-found",
                "No reconciliation run " + id);
    }

    public static LedgerException noReconciliationRuns() {
        return new LedgerException(HttpStatus.NOT_FOUND, "reconciliation-run-not-found",
                "No reconciliation has run yet");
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

    public static LedgerException idempotencyKeyRequired() {
        return new LedgerException(HttpStatus.BAD_REQUEST, "idempotency-key-required",
                "The Idempotency-Key header is required");
    }

    public static LedgerException invalidIdempotencyKey() {
        return new LedgerException(HttpStatus.BAD_REQUEST, "invalid-idempotency-key",
                "Idempotency-Key must be 1 to 255 visible ASCII characters");
    }

    public static LedgerException idempotencyKeyReuse() {
        return rule("idempotency-key-reuse", "This Idempotency-Key was used for a different request");
    }

    public static LedgerException requestInProgress() {
        return new LedgerException(HttpStatus.CONFLICT, "idempotency-request-in-progress",
                "A request with this Idempotency-Key is still being processed; retry shortly");
    }

    public static LedgerException idempotencyUnavailable() {
        return new LedgerException(HttpStatus.SERVICE_UNAVAILABLE, "idempotency-unavailable",
                "The request cannot be accepted right now; retry with the same Idempotency-Key");
    }

    private static LedgerException rule(String code, String detail) {
        return new LedgerException(HttpStatus.UNPROCESSABLE_CONTENT, code, detail);
    }
}
