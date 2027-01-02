-- Tracked balance per account, on its normal side, maintained by the database.
--   ASSET, EXPENSE:              debits - credits
--   LIABILITY, EQUITY, REVENUE:  credits - debits
-- New SQLSTATE: LC005  balance would be negative on an allow_negative = false account.

ALTER TABLE public.accounts ADD COLUMN balance BIGINT NOT NULL DEFAULT 0;

-- Backfill from existing lines (runs before the guard trigger exists).
UPDATE public.accounts a
   SET balance = COALESCE((
       SELECT sum(CASE WHEN (l.direction = 'DEBIT') = (a.account_type IN ('ASSET', 'EXPENSE'))
                       THEN l.amount ELSE -l.amount END)
         FROM public.ledger_lines l
        WHERE l.account_id = a.id), 0);

CREATE FUNCTION public.apply_line_to_balance() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    UPDATE public.accounts
       SET balance = balance + CASE
               WHEN (NEW.direction = 'DEBIT') = (account_type IN ('ASSET', 'EXPENSE'))
               THEN NEW.amount ELSE -NEW.amount END
     WHERE id = NEW.account_id;
    RETURN NULL;
END;
$$;

CREATE TRIGGER trg_ledger_lines_apply_balance
    AFTER INSERT ON public.ledger_lines
    FOR EACH ROW EXECUTE FUNCTION public.apply_line_to_balance();

-- Checked at COMMIT, so only the entry's net effect matters, not line order.
-- The balance update above holds the account row lock, so no write skew.
CREATE FUNCTION public.assert_balance_floor() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM 1 FROM public.accounts
     WHERE id = NEW.account_id AND NOT allow_negative AND balance < 0;
    IF FOUND THEN
        RAISE EXCEPTION 'account % cannot have a negative balance', NEW.account_id
            USING ERRCODE = 'LC005';
    END IF;
    RETURN NULL;
END;
$$;

CREATE CONSTRAINT TRIGGER trg_ledger_lines_balance_floor
    AFTER INSERT ON public.ledger_lines
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION public.assert_balance_floor();

CREATE FUNCTION public.guard_account() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.balance <> 0 THEN
            RAISE EXCEPTION 'a new account must have a zero balance' USING ERRCODE = 'LC003';
        END IF;
        RETURN NEW;
    END IF;

    -- Depth 1 is a direct UPDATE; the balance trigger arrives at depth 2.
    IF NEW.balance <> OLD.balance AND pg_trigger_depth() < 2 THEN
        RAISE EXCEPTION 'account balance is maintained from ledger lines only'
            USING ERRCODE = 'LC003';
    END IF;
    -- Changing the type would flip the meaning of the stored balance.
    IF NEW.account_type <> OLD.account_type THEN
        RAISE EXCEPTION 'account type is immutable' USING ERRCODE = 'LC003';
    END IF;
    IF OLD.allow_negative AND NOT NEW.allow_negative AND NEW.balance < 0 THEN
        RAISE EXCEPTION 'account % is negative; allow_negative cannot be turned off', NEW.id
            USING ERRCODE = 'LC005';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER trg_accounts_guard
    BEFORE INSERT OR UPDATE ON public.accounts
    FOR EACH ROW EXECUTE FUNCTION public.guard_account();
