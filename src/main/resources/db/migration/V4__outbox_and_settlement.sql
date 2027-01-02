-- Transactional outbox and the settlement consumer's idempotent record.
--
-- Neither table has a foreign key to journal_entries. The outbox row is written
-- by PostingService in the entry's own transaction, and a foreign key would also
-- change how TRUNCATE on the ledger tables is refused (0A000 instead of LC003).

CREATE TABLE public.outbox_events (
    id              UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    aggregate_type  VARCHAR(64) NOT NULL,
    aggregate_id    UUID        NOT NULL,
    event_type      VARCHAR(64) NOT NULL,
    payload         JSONB       NOT NULL,
    status          VARCHAR(16) NOT NULL DEFAULT 'PENDING',
    attempts        INTEGER     NOT NULL DEFAULT 0,
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at    TIMESTAMPTZ,
    CONSTRAINT ck_outbox_events_status CHECK (status IN ('PENDING', 'PUBLISHED', 'FAILED')),
    CONSTRAINT ck_outbox_events_attempts CHECK (attempts >= 0),
    CONSTRAINT ck_outbox_events_published_at CHECK ((status = 'PUBLISHED') = (published_at IS NOT NULL))
);

CREATE INDEX ix_outbox_events_pending
    ON public.outbox_events (next_attempt_at, created_at)
    WHERE status = 'PENDING';

-- One row per settled entry. No row means PENDING.
CREATE TABLE public.settlement_records (
    event_id         UUID        PRIMARY KEY,
    journal_entry_id UUID        NOT NULL,
    event_type       VARCHAR(64) NOT NULL,
    status           VARCHAR(16) NOT NULL DEFAULT 'SETTLED',
    settled_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT uq_settlement_records_entry UNIQUE (journal_entry_id),
    CONSTRAINT ck_settlement_records_status CHECK (status = 'SETTLED')
);

CREATE TRIGGER trg_settlement_records_immutable
    BEFORE UPDATE OR DELETE OR TRUNCATE ON public.settlement_records
    FOR EACH STATEMENT EXECUTE FUNCTION public.reject_ledger_mutation();

ALTER TABLE public.settlement_records ENABLE ALWAYS TRIGGER trg_settlement_records_immutable;
