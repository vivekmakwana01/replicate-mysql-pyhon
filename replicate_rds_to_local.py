import os
import json
import mysql.connector
from mysql.connector import errors
from datetime import datetime
import time

CONFIG_FILE = 'replication_config.json'
BATCH_SIZE = 1000
RECONNECT_ATTEMPTS = 3
RECONNECT_DELAY = 5  # seconds

def ensure_log_dirs(dest_db=None):
    # Create logs/<dest_db>/success and logs/<dest_db>/error
    if dest_db:
        os.makedirs(f"logs/{dest_db}/success", exist_ok=True)
        os.makedirs(f"logs/{dest_db}/error", exist_ok=True)
    else:
        os.makedirs("logs", exist_ok=True)

def load_config():
    with open(CONFIG_FILE, 'r') as f:
        return json.load(f)

def get_logger(table_name, had_error=False, failed_sql=None):
    if had_error:
        base_dir = f"logs/{dest_db}/error"
    else:
        base_dir = f"logs/{dest_db}/success"
    os.makedirs(base_dir, exist_ok=True)
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S_%f")
    path = f"{base_dir}/{table_name}_{stamp}.log"
    def log(msg):
        with open(path, 'a') as lf:
            lf.write(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] {msg}\n")
    if had_error and failed_sql:
        log(f"ERROR_SQL: {failed_sql}")
    return log

def connect_db(cfg):
    return mysql.connector.connect(
        host=cfg['host'],
        port=cfg.get('port', 3306),
        user=cfg['user'],
        password=cfg['password'],
        database=cfg['database'],
        autocommit=False
    )

def safe_execute_cnx(conn, func, *args, **kwargs):
    """Wrap execution with reconnect logic."""
    for attempt in range(RECONNECT_ATTEMPTS):
        try:
            return func(*args, **kwargs)
        except errors.OperationalError as e:
            if attempt < RECONNECT_ATTEMPTS - 1:
                time.sleep(RECONNECT_DELAY)
                conn.reconnect(attempts=1, delay=0)
            else:
                raise

def fetch_all_tables(src_cursor):
    src_cursor.execute("SHOW TABLES")
    return [row[0] for row in src_cursor.fetchall()]

def get_table_ddl(src_cursor, table):
    src_cursor.execute(f"SHOW CREATE TABLE `{table}`")
    return src_cursor.fetchone()[1]

def drop_table(dst_cursor, table):
    dst_cursor.execute(f"DROP TABLE IF EXISTS `{table}`")

def copy_table_data(src_conn, src_cursor, dst_cursor, table, log):
    try:
        query = f"SELECT * FROM `{table}`"
        src_cursor.execute(query)
        cols = [d[0] for d in src_cursor.description]
        placeholders = ", ".join(["%s"] * len(cols))
        col_names = ", ".join(f"`{c}`" for c in cols)
        insert = f"INSERT INTO `{table}` ({col_names}) VALUES ({placeholders})"
        total = 0

        while True:
            batch = src_cursor.fetchmany(BATCH_SIZE)
            if not batch:
                break
            dst_cursor.executemany(insert, batch)
            total += len(batch)
            dst_cursor.connection.commit()
        log(f"SUCCESS: Inserted {total} rows into `{table}`")
    except Exception as e:
        log(f"ERROR: Data copy failed for `{table}`: {e}")
        raise

def replicate():
    config = load_config()
    aws, local = config['aws'], config['local']
    tables_with_data = set(config.get('tables_with_data', []))
    global dest_db
    dest_db = local['database']

    ensure_log_dirs(dest_db)

    src_conn = connect_db(aws)
    dst_conn = connect_db(local)
    src_cursor = src_conn.cursor()
    dst_cursor = dst_conn.cursor()

    try:
        safe_execute_cnx(dst_conn, dst_cursor.execute, "SET FOREIGN_KEY_CHECKS = 0")

        tables = safe_execute_cnx(src_conn, fetch_all_tables, src_cursor)

        for table in tables:
            had_error = False
            # Skip table if any log (success or error) already exists
            for status in ("success", "error"):
                ld = f"logs/{dest_db}/{status}"
                if os.path.isdir(ld) and any(fn.startswith(f"{table}_") for fn in os.listdir(ld) if fn.endswith(".log")):
                    print(f"Skipping table `{table}` (log already exists in `{dest_db}/{status}`)")  # optional console note
                    continue
            log = get_logger(table, had_error=False)
            try:
                # DDL
                ddl = safe_execute_cnx(src_conn, get_table_ddl, src_cursor, table)
                current_sql = ddl
                safe_execute_cnx(dst_conn, drop_table, dst_cursor, table)
                current_sql = ddl
                safe_execute_cnx(dst_conn, dst_cursor.execute, ddl)
                log(f"SUCCESS: Created `{table}`")

                if table in tables_with_data:
                    current_sql = f"INSERT INTO `{table}` ... (batch of size {BATCH_SIZE})"
                    copy_table_data(src_conn, src_cursor, dst_cursor, table, log)

                dst_conn.commit()
            except Exception as e:
                had_error = True
                log = get_logger(table, had_error=True, failed_sql=current_sql)
                log(f"ERROR: Failed replicating `{table}`: {e}")
                dst_conn.rollback()
    finally:
        safe_execute_cnx(dst_conn, dst_cursor.execute, "SET FOREIGN_KEY_CHECKS = 1")
        src_cursor.close(); dst_cursor.close()
        src_conn.close(); dst_conn.close()
        print("Replication finished.")

if __name__ == "__main__":
    replicate()
