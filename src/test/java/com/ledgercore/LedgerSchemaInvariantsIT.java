package com.ledgercore;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.UUID;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;

/**
 * Talks raw JDBC so that transaction boundaries are explicit and nothing in the
 * application layer can mask what PostgreSQL itself accepts or rejects.
 * Tests are deliberately not {@code @Transactional}: deferred triggers only fire
 * on a real COMMIT. Rows cannot be cleaned up, so each test creates its own.
 */
@SpringBootTest
@Import(TestcontainersConfiguration.class)
class LedgerSchemaInvariantsIT {

    private static final String UNBALANCED = "LC001";
    private static final String TOO_FEW_LINES = "LC002";
    private static final String IMMUTABLE = "LC003";
    private static final String SEALED = "LC004";
    private static final String FOREIGN_KEY = "23503";
    private static final String UNIQUE = "23505";
    private static final String CHECK = "23514";

    @Autowired
    DataSource dataSource;

    private UUID cash;
    private UUID wallet;
    private UUID fees;
    private UUID usdAccount;

    @BeforeEach
    void createAccounts() throws SQLException {
        cash = account("ASSET", "INR");
        wallet = account("LIABILITY", "INR");
        fees = account("REVENUE", "INR");
        usdAccount = account("ASSET", "USD");
    }

    // ---- valid postings ------------------------------------------------

    @Test
    void balancedMultiLineEntryCommits() throws SQLException {
        UUID entry = UUID.randomUUID();
        inTransaction(c -> {
            insertEntry(c, entry, "INR", null);
            insertLine(c, entry, cash, "INR", "DEBIT", 10_000);
            insertLine(c, entry, wallet, "INR", "CREDIT", 9_750);
            insertLine(c, entry, fees, "INR", "CREDIT", 250);
        });
        assertThat(lineCount(entry)).isEqualTo(3);
    }

    @Test
    void linesAddedAfterASavepointStillBelongToTheCreatingTransaction() throws SQLException {
        UUID entry = UUID.randomUUID();
        inTransaction(c -> {
            c.setSavepoint();
            insertEntry(c, entry, "INR", null);
            c.setSavepoint();
            insertLine(c, entry, cash, "INR", "DEBIT", 100);
            insertLine(c, entry, wallet, "INR", "CREDIT", 100);
        });
        assertThat(lineCount(entry)).isEqualTo(2);
    }

    // ---- balance and minimum lines -------------------------------------

    @Test
    void unbalancedEntryIsRejectedAtCommit() throws SQLException {
        UUID entry = UUID.randomUUID();
        SQLException error = commitFailure(c -> {
            insertEntry(c, entry, "INR", null);
            insertLine(c, entry, cash, "INR", "DEBIT", 100);
            insertLine(c, entry, wallet, "INR", "CREDIT", 99);
        });
        assertThat(error.getSQLState()).isEqualTo(UNBALANCED);
        assertThat(entryExists(entry)).isFalse();
    }

    @Test
    void entryWithNoLinesIsRejectedAtCommit() throws SQLException {
        UUID entry = UUID.randomUUID();
        SQLException error = commitFailure(c -> insertEntry(c, entry, "INR", null));
        assertThat(error.getSQLState()).isEqualTo(TOO_FEW_LINES);
        assertThat(entryExists(entry)).isFalse();
    }

    @Test
    void entryWithOneLineIsRejectedAtCommit() throws SQLException {
        UUID entry = UUID.randomUUID();
        SQLException error = commitFailure(c -> {
            insertEntry(c, entry, "INR", null);
            insertLine(c, entry, cash, "INR", "DEBIT", 100);
        });
        assertThat(error.getSQLState()).isEqualTo(TOO_FEW_LINES);
        assertThat(entryExists(entry)).isFalse();
    }

    @Test
    void forcingConstraintsEarlyDoesNotAllowALaterUnbalancedLine() throws SQLException {
        UUID entry = UUID.randomUUID();
        SQLException error = commitFailure(c -> {
            insertEntry(c, entry, "INR", null);
            insertLine(c, entry, cash, "INR", "DEBIT", 100);
            insertLine(c, entry, wallet, "INR", "CREDIT", 100);
            execute(c, "SET CONSTRAINTS ALL IMMEDIATE");
            execute(c, "SET CONSTRAINTS ALL DEFERRED");
            insertLine(c, entry, cash, "INR", "DEBIT", 1);
        });
        assertThat(error.getSQLState()).isEqualTo(UNBALANCED);
    }

    @Test
    void temporaryTableCannotShadowTheLedgerDuringTheBalanceCheck() throws SQLException {
        UUID entry = UUID.randomUUID();
        SQLException error = commitFailure(c -> {
            execute(c, "CREATE TEMP TABLE ledger_lines "
                    + "(journal_entry_id uuid, direction text, amount bigint) ON COMMIT DROP");
            execute(c, "INSERT INTO pg_temp.ledger_lines VALUES "
                    + "('" + entry + "', 'DEBIT', 1), ('" + entry + "', 'CREDIT', 1)");
            insertEntry(c, entry, "INR", null);
        });
        assertThat(error.getSQLState()).isEqualTo(TOO_FEW_LINES);
    }

    @ParameterizedTest
    @ValueSource(longs = {0, -1})
    void nonPositiveAmountIsRejected(long amount) throws SQLException {
        UUID entry = UUID.randomUUID();
        SQLException error = commitFailure(c -> {
            insertEntry(c, entry, "INR", null);
            insertLine(c, entry, cash, "INR", "DEBIT", amount);
        });
        assertThat(error.getSQLState()).isEqualTo(CHECK);
        assertThat(error.getMessage()).contains("ck_ledger_lines_amount_positive");
    }

    @Test
    void unknownDirectionIsRejected() throws SQLException {
        UUID entry = UUID.randomUUID();
        SQLException error = commitFailure(c -> {
            insertEntry(c, entry, "INR", null);
            insertLine(c, entry, cash, "INR", "DEBT", 100);
        });
        assertThat(error.getSQLState()).isEqualTo(CHECK);
    }

    // ---- immutability ---------------------------------------------------

    @ParameterizedTest
    @ValueSource(strings = {
        "UPDATE journal_entries SET description = 'tampered'",
        "DELETE FROM journal_entries",
        "UPDATE ledger_lines SET amount = amount + 1",
        "DELETE FROM ledger_lines",
        // Would match no rows; statement-level triggers still reject it.
        "DELETE FROM ledger_lines WHERE false"
    })
    void updateAndDeleteAreRejected(String sql) throws SQLException {
        UUID entry = postBalancedEntry();
        assertThat(autoCommitFailure(sql).getSQLState()).isEqualTo(IMMUTABLE);
        assertThat(lineCount(entry)).isEqualTo(2);
    }

    // A bare "TRUNCATE journal_entries" is refused by the foreign key before any
    // trigger runs, so CASCADE and multi-table forms are what exercise the guard.
    @ParameterizedTest
    @ValueSource(strings = {
        "TRUNCATE ledger_lines",
        "TRUNCATE journal_entries CASCADE",
        "TRUNCATE journal_entries, ledger_lines, idempotency_keys",
        "TRUNCATE accounts CASCADE"
    })
    void truncateIsRejected(String sql) throws SQLException {
        UUID entry = postBalancedEntry();
        assertThat(autoCommitFailure(sql).getSQLState()).isEqualTo(IMMUTABLE);
        assertThat(lineCount(entry)).isEqualTo(2);
    }

    @Test
    void replicaModeDoesNotDisableImmutability() throws SQLException {
        postBalancedEntry();
        SQLException error = commitFailure(c -> {
            execute(c, "SET LOCAL session_replication_role = replica");
            execute(c, "DELETE FROM ledger_lines");
        });
        assertThat(error.getSQLState()).isEqualTo(IMMUTABLE);
    }

    // ---- sealing committed entries --------------------------------------

    @Test
    void appendingToACommittedEntryIsRejectedEvenWhenTheAppendBalances() throws SQLException {
        UUID entry = postBalancedEntry();
        SQLException error = commitFailure(c -> {
            insertLine(c, entry, cash, "INR", "DEBIT", 50);
            insertLine(c, entry, wallet, "INR", "CREDIT", 50);
        });
        assertThat(error.getSQLState()).isEqualTo(SEALED);
        assertThat(lineCount(entry)).isEqualTo(2);
    }

    @Test
    void clientCannotForgeTheCreatingTransactionId() throws SQLException {
        UUID entry = UUID.randomUUID();
        inTransaction(c -> {
            execute(c, "INSERT INTO journal_entries (id, currency, description, created_xid) "
                    + "VALUES ('" + entry + "', 'INR', 'forged', '999999999'::xid8)");
            insertLine(c, entry, cash, "INR", "DEBIT", 100);
            insertLine(c, entry, wallet, "INR", "CREDIT", 100);
        });
        assertThat(lineCount(entry)).isEqualTo(2);
    }

    // ---- currency consistency -------------------------------------------

    @Test
    void accountInADifferentCurrencyFromTheEntryIsRejected() throws SQLException {
        UUID entry = UUID.randomUUID();
        SQLException error = commitFailure(c -> {
            insertEntry(c, entry, "INR", null);
            insertLine(c, entry, usdAccount, "INR", "DEBIT", 100);
        });
        assertThat(error.getSQLState()).isEqualTo(FOREIGN_KEY);
        assertThat(error.getMessage()).contains("fk_ledger_lines_account_currency");
    }

    @Test
    void lineInADifferentCurrencyFromTheEntryIsRejected() throws SQLException {
        UUID entry = UUID.randomUUID();
        SQLException error = commitFailure(c -> {
            insertEntry(c, entry, "INR", null);
            insertLine(c, entry, usdAccount, "USD", "DEBIT", 100);
        });
        assertThat(error.getSQLState()).isEqualTo(FOREIGN_KEY);
        assertThat(error.getMessage()).contains("fk_ledger_lines_entry_currency");
    }

    @Test
    void currencyOfAnAccountWithLinesCannotChange() throws SQLException {
        postBalancedEntry();
        SQLException error = autoCommitFailure(
                "UPDATE accounts SET currency = 'USD' WHERE id = '" + cash + "'");
        assertThat(error.getSQLState()).isEqualTo(FOREIGN_KEY);
    }

    // ---- reversals ------------------------------------------------------

    @Test
    void anEntryCanBeReversedOnlyOnce() throws SQLException {
        UUID original = postBalancedEntry();
        inTransaction(c -> reverse(c, original));

        SQLException error = commitFailure(c -> reverse(c, original));
        assertThat(error.getSQLState()).isEqualTo(UNIQUE);
    }

    // ---- helpers --------------------------------------------------------

    @FunctionalInterface
    private interface SqlWork {
        void run(Connection connection) throws SQLException;
    }

    private void inTransaction(SqlWork work) throws SQLException {
        try (Connection c = dataSource.getConnection()) {
            c.setAutoCommit(false);
            try {
                work.run(c);
                c.commit();
            } catch (SQLException e) {
                c.rollback();
                throw e;
            }
        }
    }

    private SQLException commitFailure(SqlWork work) throws SQLException {
        try {
            inTransaction(work);
        } catch (SQLException e) {
            return e;
        }
        throw new AssertionError("Expected PostgreSQL to reject the transaction, but it committed");
    }

    private SQLException autoCommitFailure(String sql) throws SQLException {
        try (Connection c = dataSource.getConnection()) {
            execute(c, sql);
        } catch (SQLException e) {
            return e;
        }
        throw new AssertionError("Expected PostgreSQL to reject: " + sql);
    }

    private static void execute(Connection c, String sql) throws SQLException {
        try (Statement s = c.createStatement()) {
            s.execute(sql);
        }
    }

    private UUID account(String type, String currency) throws SQLException {
        UUID id = UUID.randomUUID();
        inTransaction(c -> {
            try (PreparedStatement s = c.prepareStatement(
                    "INSERT INTO accounts (id, code, name, account_type, currency) VALUES (?, ?, ?, ?, ?)")) {
                s.setObject(1, id);
                s.setString(2, id.toString());
                s.setString(3, "test account");
                s.setString(4, type);
                s.setString(5, currency);
                s.executeUpdate();
            }
        });
        return id;
    }

    private static void insertEntry(Connection c, UUID id, String currency, UUID reverses) throws SQLException {
        try (PreparedStatement s = c.prepareStatement(
                "INSERT INTO journal_entries (id, currency, description, reverses_entry_id) VALUES (?, ?, ?, ?)")) {
            s.setObject(1, id);
            s.setString(2, currency);
            s.setString(3, "test entry");
            s.setObject(4, reverses);
            s.executeUpdate();
        }
    }

    private static void insertLine(Connection c, UUID entry, UUID account, String currency,
            String direction, long amount) throws SQLException {
        try (PreparedStatement s = c.prepareStatement(
                "INSERT INTO ledger_lines (journal_entry_id, account_id, currency, direction, amount) "
                        + "VALUES (?, ?, ?, ?, ?)")) {
            s.setObject(1, entry);
            s.setObject(2, account);
            s.setString(3, currency);
            s.setString(4, direction);
            s.setLong(5, amount);
            s.executeUpdate();
        }
    }

    private UUID postBalancedEntry() throws SQLException {
        UUID entry = UUID.randomUUID();
        inTransaction(c -> {
            insertEntry(c, entry, "INR", null);
            insertLine(c, entry, cash, "INR", "DEBIT", 100);
            insertLine(c, entry, wallet, "INR", "CREDIT", 100);
        });
        return entry;
    }

    private void reverse(Connection c, UUID original) throws SQLException {
        UUID reversal = UUID.randomUUID();
        insertEntry(c, reversal, "INR", original);
        insertLine(c, reversal, cash, "INR", "CREDIT", 100);
        insertLine(c, reversal, wallet, "INR", "DEBIT", 100);
    }

    private long count(String sql, UUID id) throws SQLException {
        try (Connection c = dataSource.getConnection();
                PreparedStatement s = c.prepareStatement(sql)) {
            s.setObject(1, id);
            try (ResultSet rs = s.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            }
        }
    }

    private long lineCount(UUID entry) throws SQLException {
        return count("SELECT count(*) FROM ledger_lines WHERE journal_entry_id = ?", entry);
    }

    private boolean entryExists(UUID entry) throws SQLException {
        return count("SELECT count(*) FROM journal_entries WHERE id = ?", entry) == 1;
    }
}
