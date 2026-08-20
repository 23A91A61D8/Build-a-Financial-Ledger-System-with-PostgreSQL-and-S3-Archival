#!/usr/bin/env python3
import os
import sys
import csv
import datetime
import logging
import psycopg2
from psycopg2.errors import CheckViolation, ForeignKeyViolation
import boto3
from botocore.exceptions import ClientError
from dotenv import load_dotenv

# Setup basic logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Load environment variables
load_dotenv()

def get_db_connection():
    """Establishes and returns a connection to the PostgreSQL database."""
    host = os.environ.get("DB_HOST", "localhost")
    port = os.environ.get("DB_PORT", "5432")
    user = os.environ.get("DB_USER", "ledger_admin")
    password = os.environ.get("DB_PASSWORD", "ledger_password")
    dbname = os.environ.get("DB_NAME", "financial_ledger")
    
    return psycopg2.connect(
        host=host,
        port=port,
        user=user,
        password=password,
        dbname=dbname
    )

def parse_transactions_csv(file_path):
    """
    Parses the CSV file and maps columns dynamically.
    Returns a list of standardized transaction dictionaries.
    """
    transactions = []
    if not os.path.exists(file_path):
        raise FileNotFoundError(f"Source CSV file not found at: {file_path}")
        
    with open(file_path, mode='r', newline='', encoding='utf-8') as f:
        reader = csv.reader(f)
        try:
            headers = next(reader)
        except StopIteration:
            raise ValueError("CSV file is empty")
            
        # Standardize header names to identify key fields
        header_map = {}
        for idx, header in enumerate(headers):
            clean_header = header.strip().lower().replace(" ", "_")
            header_map[clean_header] = idx
            
        # Identify column indices
        tx_id_idx = header_map.get("tx_id") or header_map.get("transaction_id") or header_map.get("id")
        from_idx = header_map.get("from_account") or header_map.get("from_account_id") or header_map.get("sender")
        to_idx = header_map.get("to_account") or header_map.get("to_account_id") or header_map.get("receiver")
        amount_idx = header_map.get("amount")
        
        # Validation checks
        if any(idx is None for idx in [tx_id_idx, from_idx, to_idx, amount_idx]):
            logger.warning("Could not map all headers by name. Falling back to positional mapping: [0: tx_id, 1: from_account, 2: to_account, 3: amount]")
            tx_id_idx = 0
            from_idx = 1
            to_idx = 2
            amount_idx = 3

        for row_num, row in enumerate(reader, start=2):
            if not row or all(val.strip() == "" for val in row):
                continue # Skip empty rows
                
            try:
                tx_id = row[tx_id_idx].strip()
                from_acc = int(row[from_idx].strip())
                to_acc = int(row[to_idx].strip())
                amount = float(row[amount_idx].strip())
                
                transactions.append({
                    "tx_id": tx_id,
                    "from_account": from_acc,
                    "to_account": to_acc,
                    "amount": amount,
                    "row_number": row_num
                })
            except Exception as e:
                logger.error(f"Error parsing row {row_num}: {row}. Error: {e}")
                
    return transactions

def process_ledger_transactions(transactions):
    """
    Iterates over transactions and executes each in an atomic SQL block.
    Commits valid transfers and rolls back failures, logging appropriate status.
    """
    conn = None
    try:
        conn = get_db_connection()
    except Exception as e:
        logger.critical(f"Failed to connect to the database: {e}")
        sys.exit(1)
        
    cur = conn.cursor()
    
    for tx in transactions:
        tx_id = tx["tx_id"]
        from_acc = tx["from_account"]
        to_acc = tx["to_account"]
        amount = tx["amount"]
        
        logger.info(f"Processing transaction {tx_id}: Account {from_acc} -> Account {to_acc} (Amount: {amount})")
        
        # Flag to track if we successfully verified account existence
        try:
            # Explicitly start the transaction block
            cur.execute("BEGIN;")
            
            # 1. Verify and deduct from sender
            # Using SELECT FOR UPDATE to prevent race conditions and lock rows during modification
            cur.execute("SELECT balance FROM accounts WHERE account_id = %s FOR UPDATE;", (from_acc,))
            sender_res = cur.fetchone()
            if not sender_res:
                raise ValueError(f"Sender account {from_acc} does not exist.")
                
            # Deduct the amount
            cur.execute(
                "UPDATE accounts SET balance = balance - %s WHERE account_id = %s;",
                (amount, from_acc)
            )
            
            # 2. Verify and credit receiver
            cur.execute("SELECT balance FROM accounts WHERE account_id = %s FOR UPDATE;", (to_acc,))
            receiver_res = cur.fetchone()
            if not receiver_res:
                raise ValueError(f"Receiver account {to_acc} does not exist.")
                
            # Credit the amount
            cur.execute(
                "UPDATE accounts SET balance = balance + %s WHERE account_id = %s;",
                (amount, to_acc)
            )
            
            # 3. Log the successful transaction in the ledger
            cur.execute(
                "INSERT INTO ledger_transactions (tx_id, from_account_id, to_account_id, amount, status) VALUES (%s, %s, %s, %s, 'SUCCESS');",
                (tx_id, from_acc, to_acc, amount)
            )
            
            # Commit the atomic transaction block
            conn.commit()
            logger.info(f"Transaction {tx_id} committed successfully (SUCCESS).")
            
        except (CheckViolation, ForeignKeyViolation, ValueError, Exception) as e:
            # Rollback current transaction to keep database consistent
            conn.rollback()
            logger.warning(f"Transaction {tx_id} failed: {e}. Executing rollback...")
            
            # Log failure to database under a new transaction block
            try:
                cur.execute("BEGIN;")
                
                # Check if the foreign key accounts exist in the database to avoid violating our own log FK constraint
                cur.execute("SELECT 1 FROM accounts WHERE account_id = %s;", (from_acc,))
                sender_exists = cur.fetchone() is not None
                
                cur.execute("SELECT 1 FROM accounts WHERE account_id = %s;", (to_acc,))
                receiver_exists = cur.fetchone() is not None
                
                if sender_exists and receiver_exists:
                    cur.execute(
                        "INSERT INTO ledger_transactions (tx_id, from_account_id, to_account_id, amount, status) VALUES (%s, %s, %s, %s, 'FAILED');",
                        (tx_id, from_acc, to_acc, amount)
                    )
                    conn.commit()
                    logger.info(f"Transaction {tx_id} failure recorded in database ledger (FAILED).")
                else:
                    logger.error(f"Cannot write transaction {tx_id} to database log table: one or both accounts ({from_acc}, {to_acc}) do not exist. Logging to standard error output.")
                    conn.rollback()
            except Exception as log_error:
                conn.rollback()
                logger.error(f"Failed to record failure status for transaction {tx_id} in DB: {log_error}")

    cur.close()
    conn.close()

def archive_csv_to_s3(file_path):
    """
    Uploads the processed CSV file into the MinIO / S3 bucket
    using Hive-style partitioning layout: processed/year=YYYY/month=MM/day=DD/<filename>
    """
    bucket_name = os.environ.get("S3_BUCKET_NAME", "ledger-archive")
    endpoint_url = os.environ.get("AWS_ENDPOINT_URL", "http://localhost:9000")
    access_key = os.environ.get("AWS_ACCESS_KEY_ID", "minioadmin")
    secret_key = os.environ.get("AWS_SECRET_ACCESS_KEY", "minioadmin")
    
    logger.info(f"Connecting to MinIO/S3 object storage at {endpoint_url}...")
    
    try:
        s3_client = boto3.client(
            's3',
            endpoint_url=endpoint_url,
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key
        )
        
        # Verify if the bucket exists; if not, create it
        try:
            s3_client.head_bucket(Bucket=bucket_name)
        except ClientError as ce:
            error_code = ce.response.get('Error', {}).get('Code')
            if error_code == '404' or error_code == 'NoSuchBucket':
                logger.info(f"Bucket '{bucket_name}' not found. Creating bucket...")
                s3_client.create_bucket(Bucket=bucket_name)
            else:
                raise ce
                
        # Generate Hive-style partition folders based on current execution date
        now = datetime.datetime.now()
        year = now.strftime("%Y")
        month = now.strftime("%m")
        day = now.strftime("%d")
        
        filename = os.path.basename(file_path)
        s3_key = f"processed/year={year}/month={month}/day={day}/{filename}"
        
        logger.info(f"Archiving file to S3: s3://{bucket_name}/{s3_key}")
        s3_client.upload_file(file_path, bucket_name, s3_key)
        logger.info("Archival upload completed successfully.")
        
    except Exception as e:
        logger.error(f"Failed to archive file to MinIO/S3: {e}")
        raise e

def main():
    if len(sys.argv) > 1:
        csv_path = sys.argv[1]
    else:
        csv_path = os.path.join("data", "pending_transactions.csv")
        
    logger.info(f"Starting transaction ledger processor using file: {csv_path}")
    
    try:
        # Step 1: Parse input transaction records
        transactions = parse_transactions_csv(csv_path)
        logger.info(f"Successfully parsed {len(transactions)} transaction records.")
        
        # Step 2: Run transaction processor with ACID checks
        process_ledger_transactions(transactions)
        logger.info("Database updates completed.")
        
        # Step 3: Archive CSV to MinIO S3 object storage
        archive_csv_to_s3(csv_path)
        logger.info("ETL batch job run successful.")
        
    except Exception as e:
        logger.error(f"Ledger processing job failed: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()
