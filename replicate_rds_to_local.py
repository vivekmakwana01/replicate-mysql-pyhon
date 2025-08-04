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
        os.makedirs(f"logs/{dest_db}/data_inserted", exist_ok=True)
        os.makedirs(f"logs/{dest_db}/data_skipped", exist_ok=True)

def load_config():
    with open(CONFIG_FILE, 'r') as f:
        return json.load(f)

def get_logger(table_name, had_error=False, failed_sql=None, data_marker=None):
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
        if not had_error and data_marker:
            try:
                ddir = f"logs/{dest_db}/{data_marker}"
                dm = os.path.join(ddir, f"{table_name}_{stamp}.log")
                with open(dm, 'a') as dlf:
                    dlf.write(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] DATA_{data_marker}: {table_name}\n")
            except Exception:
                pass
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

def copy_table_data(src_conn, src_cursor, dst_cursor, dst_conn, table, log):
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
            dst_conn.commit()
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
            # Skip processing if log already exists for this table in success or error
            skipped = False
            for st in ("success", "error"):
                log_dir = f"logs/{dest_db}/{st}"
                if os.path.isdir(log_dir):
                    for fn in os.listdir(log_dir):
                        if fn.startswith(f"{table}_") and fn.endswith(".log"):
                            skipped = True
                            print(f"Skipping table `{table}`—log found in `{dest_db}/{st}`")
                            break
                if skipped:
                    break
            if skipped:
                continue

            had_error = False
            log = get_logger(table, had_error=False)
            try:
                ddl = safe_execute_cnx(src_conn, get_table_ddl, src_cursor, table)
                current_sql = ddl
                safe_execute_cnx(dst_conn, drop_table, dst_cursor, table)
                current_sql = ddl
                safe_execute_cnx(dst_conn, dst_cursor.execute, ddl)
                log(f"SUCCESS: Created `{table}`")

                count_cur = src_conn.cursor()
                count_cur.execute(f"SELECT COUNT(*) FROM `{table}`")
                row_count = count_cur.fetchone()[0]
                count_cur.close()

                if row_count < 100 or table in tables_with_data:
                    marker = "data_inserted"
                    log = get_logger(table, had_error=False, data_marker=marker)
                    current_sql = f"INSERT INTO `{table}` ... (batch of size {BATCH_SIZE})"
                    copy_table_data(src_conn, src_cursor, dst_cursor, dst_conn, table, log)
                else:
                    marker = "data_skipped"
                    log = get_logger(table, had_error=False, data_marker=marker)
                    log(f"SKIPPED_DATA_COPY: Table `{table}` with {row_count} rows")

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
