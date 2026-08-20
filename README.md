# Financial Ledger System with PostgreSQL and S3 Archival

A robust, fault-tolerant financial transaction processor that manages account balances using a PostgreSQL database (ensuring atomic transactions and schema-level data integrity) and archives daily batch files to a MinIO S3-compatible data lake using Hive-style partitioning.

## System Architecture

The pipeline consists of the following components:
1. **Local File Ingestion**: Reads pending transactions from a CSV file (`data/pending_transactions.csv`).
2. **Python Ledger ETL Processor (`processor.py`)**: Validates transaction records, executes SQL statements within explicit transaction blocks, handles database constraints violations gracefully, and logs execution status.
3. **Operational Database (PostgreSQL)**: Enforces ACID properties and data integrity checks directly at the storage level.
4. **Data Lake Storage (MinIO S3)**: Hosts the processed transaction archives, organized in a Hive-style partition directory hierarchy (`processed/year=YYYY/month=MM/day=DD/`).

---

## Technical Deep-Dive

### 1. ACID Properties & Transactional Integrity
Financial systems require absolute consistency. If an error occurs halfway through a multi-step operation (e.g. deducting money from Sender but failing to credit Receiver), the system must rollback the changes to prevent money from "disappearing".
In this processor, we enforce **Atomicity** and **Isolation** through psycopg2's transaction management:
- We disable auto-commit and explicitly start transaction blocks using `BEGIN`.
- We use row-level locking with `SELECT FOR UPDATE` to secure the sender and receiver accounts. This prevents race conditions and ensures **Isolation** when concurrent processors try to update the same balances.
- If all steps (deduction, credit, logging) succeed, we execute `COMMIT`.
- If a constraint is violated (e.g., overdraft), we catch the exception and immediately execute `ROLLBACK` to restore the accounts to their pre-transaction state.
- After rolling back, we open a new transaction to record a `FAILED` entry for that transaction ID in the ledger.

### 2. Data Integrity Enforced at Database Level
Rather than relying solely on application-level checks (which are prone to race conditions and bugs), we implement strict constraints directly in the PostgreSQL schema:
- **Foreign Keys**: `from_account_id` and `to_account_id` strictly reference valid accounts in the `accounts` table, preventing transfers to non-existent accounts.
- **Check Constraints**: 
  - `accounts.balance CHECK (balance >= 0)`: Ensures no account can ever have a negative balance, throwing a check constraint violation on overdraft attempts.
  - `ledger_transactions.amount CHECK (amount > 0)`: Restricts transfers to positive values.
  - `ledger_transactions.status CHECK (status IN ('SUCCESS', 'FAILED'))`: Validates status labels.

### 3. Hive-Style Partitioning
Storing thousands of daily batch files in a single flat directory makes querying slow and expensive. We apply **Hive-style partitioning** to the archived CSV files in the MinIO bucket:
- When a CSV batch is processed, the processor extracts the system date (e.g., `2026-08-20`).
- It constructs the key path dynamically: `processed/year=2026/month=08/day=20/pending_transactions.csv`.
- Big Data query engines (such as AWS Athena or Apache Spark) interpret these folder names as virtual columns, enabling partition pruning and significantly reducing scan costs.

---

## Setup & Running Guide

### Prerequisites
- Docker & Docker Compose installed.
- Python 3.x installed locally.

### Step 1: Start the Infrastructure
Launch PostgreSQL and MinIO containers using Docker Compose:
```bash
docker-compose up -d --build
```
Verify that the services are up and running:
```bash
docker-compose ps
```
- PostgreSQL will start on port `5432` and automatically run the initialization scripts located in `db_init/` (`01_schema.sql` and `02_seed.sql`).
- MinIO API will be available at `http://localhost:9000` and its Console UI at `http://localhost:9001`.

### Step 2: Install Python Dependencies
Install the required packages using pip:
```bash
pip install -r requirements.txt
```

### Step 3: Configure Environment Variables
Verify your environment variables match your local settings. A `.env` file should be created in the root directory (based on `.env.example`):
```ini
DB_HOST=localhost
DB_PORT=5432
DB_USER=ledger_admin
DB_PASSWORD=ledger_password
DB_NAME=financial_ledger

AWS_ACCESS_KEY_ID=minioadmin
AWS_SECRET_ACCESS_KEY=minioadmin
AWS_ENDPOINT_URL=http://localhost:9000
S3_BUCKET_NAME=ledger-archive
```

### Step 4: Run the Transaction Processor
Execute the script against the sample transactions file:
```bash
python processor.py data/pending_transactions.csv
```
You can also omit the file path argument to run against the default path:
```bash
python processor.py
```

### Step 5: Verify Results
1. **MinIO Console**:
   - Access `http://localhost:9001` in your browser.
   - Log in using credentials: User = `minioadmin`, Password = `minioadmin`.
   - Go to Object Browser and select the `ledger-archive` bucket to view the uploaded CSV file organized in year, month, and day directories.
2. **Database State**:
   - Log in to your PostgreSQL instance and query the tables:
     ```sql
     SELECT * FROM accounts;
     SELECT * FROM ledger_transactions;
     ```
   - You will see that valid transactions changed the balances, while overdrafts were successfully rolled back and recorded as `FAILED` in the transaction history.
