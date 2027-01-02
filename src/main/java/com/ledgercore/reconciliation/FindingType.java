package com.ledgercore.reconciliation;

public enum FindingType {
    TRIAL_BALANCE_DRIFT,
    ENTRY_IMBALANCE,
    ACCOUNT_BALANCE_DRIFT,
    NEGATIVE_BALANCE_VIOLATION,
    OUTBOX_FAILED,
    SETTLEMENT_MISSING
}
