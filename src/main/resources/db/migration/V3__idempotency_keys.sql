-- Durable record of which Idempotency-Key produced which journal entry.
-- Written in the same transaction as the entry, so a lost, expired or evicted
-- Redis key can never lead to a second posting. Rows are append-only.

CREATE TABLE public.idempotency_keys (
    idempotency_key     VARCHAR(255) PRIMARY KEY,
    request_fingerprint CHAR(64)     NOT NULL CHECK (request_fingerprint ~ '^[0-9a-f]{64}$'),
    journal_entry_id    UUID         NOT NULL UNIQUE REFERENCES public.journal_entries (id),
    created_at          TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE TRIGGER trg_idempotency_keys_immutable
    BEFORE UPDATE OR DELETE OR TRUNCATE ON public.idempotency_keys
    FOR EACH STATEMENT EXECUTE FUNCTION public.reject_ledger_mutation();

ALTER TABLE public.idempotency_keys ENABLE ALWAYS TRIGGER trg_idempotency_keys_immutable;
