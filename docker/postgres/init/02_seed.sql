-- The accounts file uses month/day/year dates (e.g. 3/30/2023); tell Postgres the order.
SET datestyle = 'ISO, MDY';

-- Reference tables first, because accounts point to branches and customers.
COPY branches (branch_id, branch_name, province, region, opened_date, is_active)
  FROM '/seed/reference/branches.csv' WITH (FORMAT csv, HEADER true);

COPY merchant_categories (merchant_category_code, merchant_category_name, risk_category)
  FROM '/seed/reference/merchant_categories.csv' WITH (FORMAT csv, HEADER true);

COPY transaction_types (transaction_type_code, transaction_type_name, balance_direction)
  FROM '/seed/reference/transaction_types.csv' WITH (FORMAT csv, HEADER true);

COPY customers (customer_id, customer_name, segment, age_band, province, risk_band,
                created_date, snapshot_date, is_active)
  FROM '/seed/batch/customers/customer_snapshot_2026-01-01.csv' WITH (FORMAT csv, HEADER true);

COPY accounts (account_id, customer_id, branch_id, account_type, account_status,
               opened_date, currency, snapshot_date)
  FROM '/seed/batch/accounts/account_snapshot_2026-01-01.csv' WITH (FORMAT csv, HEADER true);