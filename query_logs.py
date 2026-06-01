"""Quick CLI to query the SQLite log store.

Usage:
    python query_logs.py                        # last 20 logs
    python query_logs.py --level ERROR          # filter by level
    python query_logs.py --service auth-service # filter by service
    python query_logs.py --level ERROR --limit 5
"""
import argparse
import sqlite3
import time

DB_PATH = 'logs.db'


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--level',   help='Filter by log level (DEBUG/INFO/WARNING/ERROR/CRITICAL)')
    parser.add_argument('--service', help='Filter by service name')
    parser.add_argument('--limit',   type=int, default=20)
    args = parser.parse_args()

    conn = sqlite3.connect(DB_PATH)

    where, params = [], []
    if args.level:
        where.append('level = ?')
        params.append(args.level.upper())
    if args.service:
        where.append('service = ?')
        params.append(args.service)

    clause = ('WHERE ' + ' AND '.join(where)) if where else ''
    params.append(args.limit)

    rows = conn.execute(
        f'SELECT ts, service, level, message, partition, offset '
        f'FROM logs {clause} ORDER BY id DESC LIMIT ?',
        params,
    ).fetchall()

    if not rows:
        print("No logs found.")
        return

    print(f"{'TIME':20} {'SERVICE':16} {'LEVEL':8} {'MSG':40} PART OFF")
    print('-' * 100)
    for ts, service, level, message, partition, offset in reversed(rows):
        t = time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(ts))
        print(f"{t:20} {service:16} {level:8} {message[:40]:40} {partition}    {offset}")

    conn.close()


if __name__ == '__main__':
    main()
