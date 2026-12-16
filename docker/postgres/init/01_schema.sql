-- Trigger function: whenever a row is UPDATEd, stamp it with the current time.
CREATE OR REPLACE FUNCTION set_updated_at() RETURNS trigger AS $$
BEGIN
    NEW.updated_at := now();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TABLE branches (
    branch_id    TEXT PRIMARY KEY,
    branch_name  TEXT NOT NULL,
    province     TEXT,
    region       TEXT,
    opened_date  DATE,
    is_active    BOOLEAN,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE merchant_categories (
    merchant_category_code TEXT PRIMARY KEY,       -- text, not a number: codes are labels
    merchant_category_name TEXT NOT NULL,
    risk_category          TEXT,
    updated_at             TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE transaction_types (
    transaction_type_code TEXT PRIMARY KEY,
    transaction_type_name TEXT NOT NULL,
    balance_direction     TEXT,
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE customers (
    customer_id    TEXT PRIMARY KEY,
    customer_name  TEXT NOT NULL,
    segment        TEXT,
    age_band       TEXT,
    province       TEXT,
    risk_band      TEXT,
    created_date   DATE,
    snapshot_date  DATE,
    is_active      BOOLEAN,
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE accounts (
    account_id      TEXT PRIMARY KEY,
    customer_id     TEXT NOT NULL REFERENCES customers (customer_id),
    branch_id       TEXT NOT NULL REFERENCES branches (branch_id),
    account_type    TEXT,
    account_status  TEXT,
    opened_date     DATE,
    currency        TEXT,
    snapshot_date   DATE,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Indexes so "WHERE updated_at > …" doesn't scan the whole table.
CREATE INDEX idx_customers_updated_at ON customers (updated_at);
CREATE INDEX idx_accounts_updated_at  ON accounts  (updated_at);

-- One trigger per table.
CREATE TRIGGER trg_branches_updated_at            BEFORE UPDATE ON branches            FOR EACH ROW EXECUTE FUNCTION set_updated_at();
CREATE TRIGGER trg_merchant_categories_updated_at BEFORE UPDATE ON merchant_categories FOR EACH ROW EXECUTE FUNCTION set_updated_at();
CREATE TRIGGER trg_transaction_types_updated_at   BEFORE UPDATE ON transaction_types   FOR EACH ROW EXECUTE FUNCTION set_updated_at();
CREATE TRIGGER trg_customers_updated_at           BEFORE UPDATE ON customers           FOR EACH ROW EXECUTE FUNCTION set_updated_at();
CREATE TRIGGER trg_accounts_updated_at            BEFORE UPDATE ON accounts            FOR EACH ROW EXECUTE FUNCTION set_updated_at();