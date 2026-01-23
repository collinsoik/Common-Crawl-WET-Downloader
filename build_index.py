#!/usr/bin/env python3
"""
Build SQLite index of all WET record metadata.
Stores offsets so we can seek directly to records later.
"""

import sqlite3
import os
import sys
import gzip
from concurrent.futures import ProcessPoolExecutor, as_completed
from dataclasses import dataclass
from typing import List, Tuple, Iterator
import time
import argparse

# Import our parser
from parse_wet import parse_wet_file, WETRecord


DB_PATH = '/root/Common_Crawl/wet_index.db'
WET_DIR = '/mnt/dev/common-crawl/CC-MAIN-2025-51/wet/'


def init_database(db_path: str):
    """Initialize the SQLite database with schema."""
    conn = sqlite3.connect(db_path)
    c = conn.cursor()

    # Create main records table
    c.execute('''
        CREATE TABLE IF NOT EXISTS records (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            url TEXT NOT NULL,
            language TEXT,
            date TEXT,
            file_name TEXT NOT NULL,
            record_offset INTEGER NOT NULL,
            content_length INTEGER NOT NULL
        )
    ''')

    # Create indices for fast querying
    c.execute('CREATE INDEX IF NOT EXISTS idx_language ON records(language)')
    c.execute('CREATE INDEX IF NOT EXISTS idx_file_name ON records(file_name)')
    c.execute('CREATE INDEX IF NOT EXISTS idx_content_length ON records(content_length)')

    # Create progress tracking table
    c.execute('''
        CREATE TABLE IF NOT EXISTS indexed_files (
            file_name TEXT PRIMARY KEY,
            record_count INTEGER,
            indexed_at TEXT DEFAULT CURRENT_TIMESTAMP
        )
    ''')

    conn.commit()
    return conn


def index_single_file(filepath: str) -> Tuple[List[Tuple], str]:
    """
    Parse a single WET file and return records for insertion.
    Returns tuple of (list of record tuples, error message or empty string).
    """
    records = []
    file_name = os.path.basename(filepath)
    error_msg = ""

    try:
        # Check file exists and is readable
        if not os.path.exists(filepath):
            return records, f"File not found: {filepath}"

        if not os.access(filepath, os.R_OK):
            return records, f"Permission denied: {filepath}"

        for record in parse_wet_file(filepath, include_content=False):
            records.append((
                record.url,
                record.language,
                record.date,
                file_name,
                record.record_offset,
                record.content_length
            ))
    except Exception as e:
        error_msg = f"Error processing {file_name}: {e}"

    return records, error_msg


def process_file_wrapper(args: Tuple[str, int, int]) -> Tuple[str, List[Tuple], float, str]:
    """Wrapper for multiprocessing that returns file name, records, processing time, and error."""
    filepath, file_num, total_files = args
    start_time = time.time()
    records, error = index_single_file(filepath)
    elapsed = time.time() - start_time
    return os.path.basename(filepath), records, elapsed, error


def get_files_to_process(wet_dir: str, db_path: str) -> List[str]:
    """Get list of files that haven't been indexed yet."""
    all_files = sorted([
        os.path.join(wet_dir, f)
        for f in os.listdir(wet_dir)
        if f.endswith('.warc.wet.gz')
    ])

    # Check which files are already indexed
    if os.path.exists(db_path):
        conn = sqlite3.connect(db_path)
        c = conn.cursor()
        c.execute('SELECT file_name FROM indexed_files')
        indexed = {row[0] for row in c.fetchall()}
        conn.close()

        files_to_process = [f for f in all_files if os.path.basename(f) not in indexed]
    else:
        files_to_process = all_files

    return files_to_process


def build_index(wet_dir: str, db_path: str, max_workers: int = 8, limit: int = None):
    """
    Build the metadata index from all WET files.

    Args:
        wet_dir: Directory containing WET files
        db_path: Path to SQLite database
        max_workers: Number of parallel workers
        limit: Optional limit on number of files to process (for testing)
    """
    files_to_process = get_files_to_process(wet_dir, db_path)

    if limit:
        files_to_process = files_to_process[:limit]

    if not files_to_process:
        print("All files already indexed!")
        return

    total_files = len(files_to_process)
    print(f"Files to process: {total_files}")

    # Initialize database
    conn = init_database(db_path)

    # Create work items with progress info
    work_items = [
        (filepath, i + 1, total_files)
        for i, filepath in enumerate(files_to_process)
    ]

    # Process files in parallel
    total_records = 0
    start_time = time.time()

    with ProcessPoolExecutor(max_workers=max_workers) as executor:
        # Submit all tasks
        future_to_file = {
            executor.submit(process_file_wrapper, item): item[0]
            for item in work_items
        }

        completed = 0
        error_count = 0
        for future in as_completed(future_to_file):
            filepath = future_to_file[future]
            try:
                file_name, records, elapsed, error = future.result()
                completed += 1

                if error:
                    error_count += 1
                    print(f"[{completed}/{total_files}] {file_name}: ERROR - {error}", file=sys.stderr)
                    continue

                if not records:
                    # Mark file as indexed even if empty (skip on next run)
                    c = conn.cursor()
                    c.execute('''
                        INSERT OR REPLACE INTO indexed_files (file_name, record_count)
                        VALUES (?, ?)
                    ''', (file_name, 0))
                    conn.commit()
                    continue

                # Insert records into database
                c = conn.cursor()
                c.executemany('''
                    INSERT INTO records (url, language, date, file_name, record_offset, content_length)
                    VALUES (?, ?, ?, ?, ?, ?)
                ''', records)

                # Mark file as indexed
                c.execute('''
                    INSERT OR REPLACE INTO indexed_files (file_name, record_count)
                    VALUES (?, ?)
                ''', (file_name, len(records)))

                conn.commit()

                total_records += len(records)
                avg_time = (time.time() - start_time) / completed
                eta = avg_time * (total_files - completed)

                print(f"[{completed}/{total_files}] {file_name}: {len(records):,} records "
                      f"({elapsed:.1f}s) - ETA: {eta/60:.1f}m")

            except Exception as e:
                error_count += 1
                print(f"Error with {filepath}: {e}", file=sys.stderr)

    elapsed_total = time.time() - start_time
    print(f"\nComplete! Indexed {total_records:,} records in {elapsed_total/60:.1f} minutes")
    if error_count > 0:
        print(f"Errors encountered: {error_count} files")

    conn.close()


def show_stats(db_path: str):
    """Show statistics about the index."""
    if not os.path.exists(db_path):
        print("Index database not found. Run build_index first.")
        return

    conn = sqlite3.connect(db_path)
    c = conn.cursor()

    # Total records
    c.execute('SELECT COUNT(*) FROM records')
    total = c.fetchone()[0]
    print(f"\nTotal records: {total:,}")

    # Files indexed
    c.execute('SELECT COUNT(*) FROM indexed_files')
    files = c.fetchone()[0]
    print(f"Files indexed: {files:,}")

    # Language distribution
    print("\nTop 20 languages:")
    c.execute('''
        SELECT language, COUNT(*) as cnt
        FROM records
        GROUP BY language
        ORDER BY cnt DESC
        LIMIT 20
    ''')
    for lang, count in c.fetchall():
        pct = 100.0 * count / total if total else 0
        print(f"  {lang or 'unknown':20s}: {count:>12,} ({pct:5.2f}%)")

    # Date distribution
    print("\nRecords by date:")
    c.execute('''
        SELECT substr(date, 1, 10) as day, COUNT(*) as cnt
        FROM records
        GROUP BY day
        ORDER BY day
        LIMIT 10
    ''')
    for day, count in c.fetchall():
        print(f"  {day}: {count:,}")

    conn.close()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Build WET metadata index')
    parser.add_argument('--workers', '-w', type=int, default=8,
                        help='Number of parallel workers (default: 8)')
    parser.add_argument('--limit', '-l', type=int,
                        help='Limit number of files to process (for testing)')
    parser.add_argument('--stats', '-s', action='store_true',
                        help='Show index statistics')
    parser.add_argument('--db', type=str, default=DB_PATH,
                        help=f'Database path (default: {DB_PATH})')

    args = parser.parse_args()

    if args.stats:
        show_stats(args.db)
    else:
        build_index(WET_DIR, args.db, max_workers=args.workers, limit=args.limit)
        show_stats(args.db)
