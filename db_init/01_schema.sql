-- Database Schema Setup for Financial Ledger System

-- Drop tables if they already exist
DROP TABLE IF EXISTS ledger_transactions CASCADE;
DROP TABLE IF EXISTS accounts CASCADE;

-- Create accounts table with balance check constraint (preventing negative balances/overdrafts)
CREATE TABLE accounts (
    account_id INT PRIMARY KEY,
    account_name VARCHAR(255) NOT NULL,
    balance DECIMAL(15, 2) NOT NULL,
    CONSTRAINT chk_positive_balance CHECK (balance >= 0)
);

-- Create ledger transactions table with foreign key constraints, positive amount constraint, and default timestamp
CREATE TABLE ledger_transactions (
    tx_id VARCHAR(255) PRIMARY KEY,
    from_account_id INT NOT NULL,
    to_account_id INT NOT NULL,
    amount DECIMAL(15, 2) NOT NULL,
    status VARCHAR(50) NOT NULL,
    processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT fk_from_account FOREIGN KEY (from_account_id) REFERENCES accounts(account_id),
    CONSTRAINT fk_to_account FOREIGN KEY (to_account_id) REFERENCES accounts(account_id),
    CONSTRAINT chk_positive_amount CHECK (amount > 0),
    CONSTRAINT chk_status CHECK (status IN ('SUCCESS', 'FAILED'))
);
