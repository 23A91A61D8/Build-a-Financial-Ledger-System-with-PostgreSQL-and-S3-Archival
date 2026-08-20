-- Seed initial test accounts for processing transactions
INSERT INTO accounts (account_id, account_name, balance) VALUES
(101, 'Checking Account A', 500.00),
(102, 'Checking Account B', 100.00),
(103, 'Savings Account C', 0.00)
ON CONFLICT (account_id) DO NOTHING;
