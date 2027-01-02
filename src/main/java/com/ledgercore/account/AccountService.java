package com.ledgercore.account;

import com.ledgercore.api.LedgerException;
import java.time.OffsetDateTime;
import java.util.Currency;
import java.util.UUID;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class AccountService {

    private final JdbcClient jdbc;

    public AccountService(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    @Transactional
    public AccountResponse create(CreateAccountRequest request) {
        requireIsoCurrency(request.currency());
        UUID id = UUID.randomUUID();
        String code = request.code() != null ? request.code() : "ACC-" + id;
        try {
            jdbc.sql("""
                    INSERT INTO accounts (id, code, name, account_type, currency, allow_negative)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """)
                    .param(id)
                    .param(code)
                    .param(request.name())
                    .param(request.type().name())
                    .param(request.currency())
                    .param(Boolean.TRUE.equals(request.allowNegative()))
                    .update();
        } catch (DuplicateKeyException e) {
            throw LedgerException.duplicateAccountCode(code);
        }
        return get(id);
    }

    @Transactional(readOnly = true)
    public AccountResponse get(UUID id) {
        return jdbc.sql("""
                SELECT id, code, name, account_type, currency, allow_negative, balance, created_at
                  FROM accounts WHERE id = ?
                """)
                .param(id)
                .query((rs, row) -> new AccountResponse(
                        rs.getObject("id", UUID.class),
                        rs.getString("code"),
                        rs.getString("name"),
                        AccountType.valueOf(rs.getString("account_type")),
                        rs.getString("currency"),
                        rs.getBoolean("allow_negative"),
                        rs.getLong("balance"),
                        rs.getObject("created_at", OffsetDateTime.class).toInstant()))
                .optional()
                .orElseThrow(() -> LedgerException.accountNotFound(id));
    }

    private static void requireIsoCurrency(String code) {
        try {
            Currency.getInstance(code);
        } catch (IllegalArgumentException e) {
            throw LedgerException.invalidRequest("Not an ISO 4217 currency code: " + code);
        }
    }
}
