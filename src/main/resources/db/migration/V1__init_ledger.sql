-- LedgerCore V1: double-entry schema and database-enforced invariants.
--
-- Custom SQLSTATEs raised by the triggers:
--   LC001  journal entry is not balanced
--   LC002  journal entry has fewer than 2 lines
--   LC003  UPDATE / DELETE / TRUNCATE on an immutable ledger table
--   LC004  line added to a journal entry not created by this transaction
--
-- Trigger functions schema-qualify every table so that a session's temporary
-- table cannot shadow the real one.

CREATE TABLE public.accounts (
    id             UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    code           VARCHAR(64)  NOT NULL,
    name           VARCHAR(200) NOT NULL,
    account_type   VARCHAR(16)  NOT NULL,
    currency       VARCHAR(3)   NOT NULL,
    allow_negative BOOLEAN      NOT NULL DEFAULT FALSE,
    created_at     TIMESTAMPTZ  NOT NULL DEFAULT now(),
    CONSTRAINT uq_accounts_code UNIQUE (code),
    -- Target of the composite FK that pins a line to its account's currency.
    CONSTRAINT uq_accounts_id_currency UNIQUE (id, currency),
    CONSTRAINT ck_accounts_type
        CHECK (account_type IN ('ASSET', 'LIABILITY', 'EQUITY', 'REVENUE', 'EXPENSE')),
    CONSTRAINT ck_accounts_currency CHECK (currency ~ '^[A-Z]{3}$')
);

CREATE TABLE public.journal_entries (
    id                UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    currency          VARCHAR(3)   NOT NULL,
    description       VARCHAR(500) NOT NULL,
    reverses_entry_id UUID,
    created_at        TIMESTAMPTZ  NOT NULL DEFAULT now(),
    -- Top-level id of the inserting transaction. Set by trigger, never by the client.
    created_xid       XID8         NOT NULL DEFAULT pg_current_xact_id(),
    CONSTRAINT uq_journal_entries_id_currency UNIQUE (id, currency),
    -- An entry can be reversed at most once.
    CONSTRAINT uq_journal_entries_reverses UNIQUE (reverses_entry_id),
    CONSTRAINT ck_journal_entries_currency CHECK (currency ~ '^[A-Z]{3}$'),
    CONSTRAINT ck_journal_entries_not_self_reversal CHECK (reverses_entry_id <> id),
    -- A reversal must use the same currency as the entry it reverses.
    CONSTRAINT fk_journal_entries_reverses
        FOREIGN KEY (reverses_entry_id, currency)
        REFERENCES public.journal_entries (id, currency)
);

CREATE TABLE public.ledger_lines (
    id               UUID       PRIMARY KEY DEFAULT gen_random_uuid(),
    journal_entry_id UUID       NOT NULL,
    account_id       UUID       NOT NULL,
    currency         VARCHAR(3) NOT NULL,
    direction        VARCHAR(6) NOT NULL,
    amount           BIGINT     NOT NULL,
    CONSTRAINT ck_ledger_lines_direction CHECK (direction IN ('DEBIT', 'CREDIT')),
    CONSTRAINT ck_ledger_lines_amount_positive CHECK (amount > 0),
    -- Together these force line currency = entry currency = account currency.
    -- The second also stops an account's currency changing once it has lines.
    CONSTRAINT fk_ledger_lines_entry_currency
        FOREIGN KEY (journal_entry_id, currency)
        REFERENCES public.journal_entries (id, currency),
    CONSTRAINT fk_ledger_lines_account_currency
        FOREIGN KEY (account_id, currency)
        REFERENCES public.accounts (id, currency)
);

CREATE INDEX ix_ledger_lines_journal_entry ON public.ledger_lines (journal_entry_id);
CREATE INDEX ix_ledger_lines_account ON public.ledger_lines (account_id);

-- ---------------------------------------------------------------------------
-- Stamp the creating transaction on every entry (overrides client values).
-- ---------------------------------------------------------------------------
CREATE FUNCTION public.stamp_journal_entry() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    NEW.created_at := transaction_timestamp();
    NEW.created_xid := pg_current_xact_id();
    RETURN NEW;
END;
$$;

CREATE TRIGGER trg_journal_entries_stamp
    BEFORE INSERT ON public.journal_entries
    FOR EACH ROW EXECUTE FUNCTION public.stamp_journal_entry();

-- ---------------------------------------------------------------------------
-- Seal committed entries: lines may only be added by the creating transaction.
-- Both xid and timestamp must match, so an xid reused after a dump/restore
-- into a new cluster cannot reopen an old entry. Savepoints are unaffected
-- because pg_current_xact_id() returns the top-level transaction id.
-- ---------------------------------------------------------------------------
CREATE FUNCTION public.guard_ledger_line_insert() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    -- Fails closed: an entry that is missing or not yet visible is also refused.
    PERFORM 1
       FROM public.journal_entries e
      WHERE e.id = NEW.journal_entry_id
        AND e.created_xid = pg_current_xact_id()
        AND e.created_at = transaction_timestamp();

    IF NOT FOUND THEN
        RAISE EXCEPTION 'journal entry % was not created by this transaction; lines cannot be added',
            NEW.journal_entry_id
            USING ERRCODE = 'LC004';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER trg_ledger_lines_guard_insert
    BEFORE INSERT ON public.ledger_lines
    FOR EACH ROW EXECUTE FUNCTION public.guard_ledger_line_insert();

-- ---------------------------------------------------------------------------
-- Deferred check at COMMIT: at least 2 lines, and debits = credits.
-- Attached to BOTH tables: the entry trigger catches entries with no lines;
-- the line trigger re-checks lines added after an early
-- SET CONSTRAINTS ... IMMEDIATE.
-- No cross-transaction race: only the creating transaction can add lines.
-- ---------------------------------------------------------------------------
CREATE FUNCTION public.assert_journal_entry_balanced() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    v_entry_id UUID;
    v_lines    BIGINT;
    v_debits   NUMERIC;
    v_credits  NUMERIC;
BEGIN
    IF TG_TABLE_NAME = 'journal_entries' THEN
        v_entry_id := NEW.id;
    ELSE
        v_entry_id := NEW.journal_entry_id;
    END IF;

    SELECT count(*),
           COALESCE(sum(amount) FILTER (WHERE direction = 'DEBIT'), 0),
           COALESCE(sum(amount) FILTER (WHERE direction = 'CREDIT'), 0)
      INTO v_lines, v_debits, v_credits
      FROM public.ledger_lines
     WHERE journal_entry_id = v_entry_id;

    IF v_lines < 2 THEN
        RAISE EXCEPTION 'journal entry % has % line(s); at least 2 are required', v_entry_id, v_lines
            USING ERRCODE = 'LC002';
    END IF;

    IF v_debits <> v_credits THEN
        RAISE EXCEPTION 'journal entry % is unbalanced: debits=% credits=%',
            v_entry_id, v_debits, v_credits
            USING ERRCODE = 'LC001';
    END IF;
    RETURN NULL;
END;
$$;

CREATE CONSTRAINT TRIGGER trg_journal_entries_balanced
    AFTER INSERT ON public.journal_entries
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION public.assert_journal_entry_balanced();

CREATE CONSTRAINT TRIGGER trg_ledger_lines_balanced
    AFTER INSERT ON public.ledger_lines
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION public.assert_journal_entry_balanced();

-- ---------------------------------------------------------------------------
-- Immutability. Statement-level, so even a statement matching no rows fails.
-- ---------------------------------------------------------------------------
CREATE FUNCTION public.reject_ledger_mutation() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION '% on % is forbidden: the ledger is append-only', TG_OP, TG_TABLE_NAME
        USING ERRCODE = 'LC003';
END;
$$;

CREATE TRIGGER trg_journal_entries_immutable
    BEFORE UPDATE OR DELETE OR TRUNCATE ON public.journal_entries
    FOR EACH STATEMENT EXECUTE FUNCTION public.reject_ledger_mutation();

CREATE TRIGGER trg_ledger_lines_immutable
    BEFORE UPDATE OR DELETE OR TRUNCATE ON public.ledger_lines
    FOR EACH STATEMENT EXECUTE FUNCTION public.reject_ledger_mutation();

CREATE TRIGGER trg_accounts_no_truncate
    BEFORE TRUNCATE ON public.accounts
    FOR EACH STATEMENT EXECUTE FUNCTION public.reject_ledger_mutation();

-- Keep the mutation blockers active under session_replication_role = replica.
ALTER TABLE public.journal_entries ENABLE ALWAYS TRIGGER trg_journal_entries_immutable;
ALTER TABLE public.ledger_lines ENABLE ALWAYS TRIGGER trg_ledger_lines_immutable;
ALTER TABLE public.accounts ENABLE ALWAYS TRIGGER trg_accounts_no_truncate;
