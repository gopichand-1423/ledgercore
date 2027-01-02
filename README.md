# LedgerCore

Phase 1: account provisioning, posting and reversal API on the Phase 0 ledger schema.

    mvn -B verify          # needs Docker
    docker compose up -d   # then: mvn spring-boot:run

Engineering rules: `CLAUDE.md`.

## Trust boundary
Triggers cannot stop a superuser or the table owner, who can disable or drop them.
Before any real deployment, run Flyway as an owner role and the application as a
separate role granted only SELECT and INSERT on the ledger tables.
