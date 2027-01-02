package com.ledgercore.journal;

import com.ledgercore.account.AccountType;
import com.ledgercore.api.LedgerException;
import com.ledgercore.outbox.OutboxWriter;
import java.time.OffsetDateTime;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.UUID;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

/**
 * The only write path into the ledger. Order within one transaction:
 * lock accounts (ascending id), validate under the locks, insert, commit.
 * PostgreSQL re-checks every invariant; the checks here give clean API errors.
 * The outbox event is written in the same transaction as the entry.
 */
@Service
public class PostingService {

    /** Canonical string order equals PostgreSQL's uuid order. UUID.compareTo does not. */
    private static final Comparator<UUID> LOCK_ORDER = Comparator.comparing(UUID::toString);

    private record LockedAccount(String currency, AccountType type, boolean allowNegative, long balance) {
    }

    private final JdbcClient jdbc;

    private final OutboxWriter outbox;

    public PostingService(JdbcClient jdbc, OutboxWriter outbox) {
        this.jdbc = jdbc;
        this.outbox = outbox;
    }

    // READ COMMITTED matters: a waiter on FOR UPDATE must then see the new balance.
    @Transactional(isolation = Isolation.READ_COMMITTED)
    public EntryResponse post(PostEntryRequest request) {
        requireBalanced(request.lines());
        return write(request.currency(), request.description(), null, request.lines());
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public EntryResponse reverse(UUID originalId, String description) {
        EntryResponse original = get(originalId);
        List<LineDto> swapped = original.lines().stream()
                .map(line -> new LineDto(line.accountId(), line.direction().opposite(), line.amount()))
                .toList();
        String text = description == null || description.isBlank() ? "Reversal of " + originalId : description;
        return write(original.currency(), text, originalId, swapped);
    }

    @Transactional(readOnly = true)
    public EntryResponse get(UUID id) {
        List<LineDto> lines = jdbc.sql("""
                SELECT account_id, direction, amount FROM ledger_lines
                 WHERE journal_entry_id = ?
                 ORDER BY direction DESC, account_id, id
                """)
                .param(id)
                .query((rs, row) -> new LineDto(
                        rs.getObject("account_id", UUID.class),
                        Direction.valueOf(rs.getString("direction")),
                        rs.getLong("amount")))
                .list();
        return jdbc.sql("""
                SELECT currency, description, reverses_entry_id, created_at
                  FROM journal_entries WHERE id = ?
                """)
                .param(id)
                .query((rs, row) -> new EntryResponse(
                        id,
                        rs.getString("currency"),
                        rs.getString("description"),
                        rs.getObject("reverses_entry_id", UUID.class),
                        rs.getObject("created_at", OffsetDateTime.class).toInstant(),
                        lines))
                .optional()
                .orElseThrow(() -> LedgerException.entryNotFound(id));
    }

    private EntryResponse write(String currency, String description, UUID reverses, List<LineDto> lines) {
        Map<UUID, LockedAccount> accounts = lockAccounts(lines);

        // Checked after locking: a concurrent reversal of the same entry uses the
        // same accounts, so it has committed by now and is visible.
        if (reverses != null && isReversed(reverses)) {
            throw LedgerException.duplicateReversal(reverses);
        }
        requireCurrency(currency, accounts);
        requireSufficientFunds(lines, accounts);

        UUID id = UUID.randomUUID();
        try {
            jdbc.sql("""
                    INSERT INTO journal_entries (id, currency, description, reverses_entry_id)
                    VALUES (?, ?, ?, ?)
                    """)
                    .param(id)
                    .param(currency)
                    .param(description)
                    .param(reverses)
                    .update();
        } catch (DuplicateKeyException e) {
            if (reverses != null) {
                throw LedgerException.duplicateReversal(reverses);
            }
            throw e;
        }
        for (LineDto line : lines) {
            jdbc.sql("""
                    INSERT INTO ledger_lines (journal_entry_id, account_id, currency, direction, amount)
                    VALUES (?, ?, ?, ?, ?)
                    """)
                    .param(id)
                    .param(line.accountId())
                    .param(currency)
                    .param(line.direction().name())
                    .param(line.amount())
                    .update();
        }
        EntryResponse entry = get(id);
        outbox.append(entry);
        return entry;
    }

    /** One statement per account, so the lock order is exactly the loop order. */
    private Map<UUID, LockedAccount> lockAccounts(List<LineDto> lines) {
        SortedSet<UUID> ids = new TreeSet<>(LOCK_ORDER);
        lines.forEach(line -> ids.add(line.accountId()));

        Map<UUID, LockedAccount> locked = new LinkedHashMap<>();
        for (UUID id : ids) {
            LockedAccount account = jdbc.sql("""
                    SELECT currency, account_type, allow_negative, balance
                      FROM accounts WHERE id = ? FOR UPDATE
                    """)
                    .param(id)
                    .query((rs, row) -> new LockedAccount(
                            rs.getString("currency"),
                            AccountType.valueOf(rs.getString("account_type")),
                            rs.getBoolean("allow_negative"),
                            rs.getLong("balance")))
                    .optional()
                    .orElseThrow(() -> LedgerException.accountNotFound(id));
            locked.put(id, account);
        }
        return locked;
    }

    private boolean isReversed(UUID entryId) {
        return jdbc.sql("SELECT EXISTS (SELECT 1 FROM journal_entries WHERE reverses_entry_id = ?)")
                .param(entryId)
                .query(Boolean.class)
                .single();
    }

    private static void requireBalanced(List<LineDto> lines) {
        long debits = 0;
        long credits = 0;
        try {
            for (LineDto line : lines) {
                if (line.direction() == Direction.DEBIT) {
                    debits = Math.addExact(debits, line.amount());
                } else {
                    credits = Math.addExact(credits, line.amount());
                }
            }
        } catch (ArithmeticException e) {
            throw LedgerException.amountOverflow();
        }
        if (debits != credits) {
            throw LedgerException.unbalanced("Debits " + debits + " do not equal credits " + credits);
        }
    }

    private static void requireCurrency(String currency, Map<UUID, LockedAccount> accounts) {
        accounts.forEach((id, account) -> {
            if (!account.currency().equals(currency)) {
                throw LedgerException.currencyMismatch(id, account.currency(), currency);
            }
        });
    }

    /** Applies the entry's net effect per account, so line order within an entry is irrelevant. */
    private static void requireSufficientFunds(List<LineDto> lines, Map<UUID, LockedAccount> accounts) {
        accounts.forEach((id, account) -> {
            long net = 0;
            long result;
            try {
                for (LineDto line : lines) {
                    if (line.accountId().equals(id)) {
                        boolean increases = (line.direction() == Direction.DEBIT) == account.type().debitNormal();
                        net = Math.addExact(net, increases ? line.amount() : -line.amount());
                    }
                }
                result = Math.addExact(account.balance(), net);
            } catch (ArithmeticException e) {
                throw LedgerException.amountOverflow();
            }
            if (result < 0 && !account.allowNegative()) {
                throw LedgerException.insufficientFunds(id);
            }
        });
    }
}
