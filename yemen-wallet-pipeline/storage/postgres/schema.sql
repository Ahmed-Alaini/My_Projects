-- ════════════════════════════════════════════════════════
--  Yemen Wallet Platform — PostgreSQL OLTP Schema
--  Database : wallet_db
--  Compatible: postgres:13
-- ════════════════════════════════════════════════════════

CREATE TABLE IF NOT EXISTS users (
    user_id     SERIAL       PRIMARY KEY,
    name        VARCHAR(100) NOT NULL,
    city        VARCHAR(50)  NOT NULL,
    phone       VARCHAR(25),
    created_at  DATE         DEFAULT CURRENT_DATE,
    is_active   BOOLEAN      DEFAULT TRUE
);

CREATE TABLE IF NOT EXISTS agents (
    agent_id     SERIAL       PRIMARY KEY,
    name         VARCHAR(100) NOT NULL,
    city         VARCHAR(50)  NOT NULL,
    cash_balance BIGINT       DEFAULT 0,
    is_active    BOOLEAN      DEFAULT TRUE,
    created_at   DATE         DEFAULT CURRENT_DATE
);

CREATE TABLE IF NOT EXISTS transactions (
    transaction_id            VARCHAR(20)  PRIMARY KEY,
    sender_id                 INTEGER      REFERENCES users(user_id),
    receiver_id               INTEGER      REFERENCES users(user_id),
    agent_id                  INTEGER      REFERENCES agents(agent_id),
    amount                    BIGINT       NOT NULL,
    transaction_type          VARCHAR(30)  NOT NULL,
    city                      VARCHAR(50)  NOT NULL,
    event_time                TIMESTAMP    NOT NULL,
    processing_delay_minutes  INTEGER      DEFAULT 0,
    peak_season_flag          BOOLEAN      DEFAULT FALSE,
    status                    VARCHAR(20)  DEFAULT 'SUCCESS',
    created_at                TIMESTAMP    DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_txn_city       ON transactions(city);
CREATE INDEX IF NOT EXISTS idx_txn_event_time ON transactions(event_time);
CREATE INDEX IF NOT EXISTS idx_txn_type       ON transactions(transaction_type);
CREATE INDEX IF NOT EXISTS idx_txn_sender_id  ON transactions(sender_id);
CREATE INDEX IF NOT EXISTS idx_txn_status     ON transactions(status);
CREATE INDEX IF NOT EXISTS idx_txn_peak       ON transactions(peak_season_flag);

SELECT table_name FROM information_schema.tables
WHERE table_schema = 'public'
ORDER BY table_name;
