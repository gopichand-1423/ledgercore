-- Append-only audit trail of reconciliation runs and their findings.
-- expected_value / actual_value are NUMERIC because they hold sums of BIGINT
-- minor units, which can exceed the BIGINT range.

CREATE TABLE public.reconciliation_runs (
    id               UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    started_at       TIMESTAMPTZ NOT NULL,
    completed_at     TIMESTAMPTZ NOT NULL,
    status           VARCHAR(16) NOT NULL,
    accounts_checked BIGINT      NOT NULL,
    entries_checked  BIGINT      NOT NULL,
    drift_count      BIGINT      NOT NULL,
    summary          JSONB       NOT NULL,
    CONSTRAINT ck_reconciliation_runs_status CHECK (status IN ('PASSED', 'DRIFT_DETECTED')),
    CONSTRAINT ck_reconciliation_runs_counts
        CHECK (accounts_checked >= 0 AND entries_checked >= 0 AND drift_count >= 0),
    CONSTRAINT ck_reconciliation_runs_outcome CHECK ((status = 'PASSED') = (drift_count = 0))
);

CREATE INDEX ix_reconciliation_runs_started ON public.reconciliation_runs (started_at DESC);

CREATE TABLE public.reconciliation_findings (
    id             UUID          PRIMARY KEY DEFAULT gen_random_uuid(),
    run_id         UUID          NOT NULL REFERENCES public.reconciliation_runs (id),
    finding_type   VARCHAR(32)   NOT NULL,
    entity_id      UUID,
    currency       VARCHAR(3),
    expected_value NUMERIC(38, 0),
    actual_value   NUMERIC(38, 0),
    details        TEXT          NOT NULL,
    created_at     TIMESTAMPTZ   NOT NULL DEFAULT now(),
    CONSTRAINT ck_reconciliation_findings_type CHECK (finding_type IN (
        'TRIAL_BALANCE_DRIFT', 'ENTRY_IMBALANCE', 'ACCOUNT_BALANCE_DRIFT',
        'NEGATIVE_BALANCE_VIOLATION', 'OUTBOX_FAILED', 'SETTLEMENT_MISSING'))
);

CREATE INDEX ix_reconciliation_findings_run ON public.reconciliation_findings (run_id);

CREATE TRIGGER trg_reconciliation_runs_immutable
    BEFORE UPDATE OR DELETE OR TRUNCATE ON public.reconciliation_runs
    FOR EACH STATEMENT EXECUTE FUNCTION public.reject_ledger_mutation();

CREATE TRIGGER trg_reconciliation_findings_immutable
    BEFORE UPDATE OR DELETE OR TRUNCATE ON public.reconciliation_findings
    FOR EACH STATEMENT EXECUTE FUNCTION public.reject_ledger_mutation();

ALTER TABLE public.reconciliation_runs ENABLE ALWAYS TRIGGER trg_reconciliation_runs_immutable;
ALTER TABLE public.reconciliation_findings ENABLE ALWAYS TRIGGER trg_reconciliation_findings_immutable;
