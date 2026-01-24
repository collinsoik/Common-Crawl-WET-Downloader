#!/usr/bin/env python3
"""
Build DuckDB index of all WET record metadata.
Stores offsets so we can seek directly to records later.

Optimized for high parallelism on systems with many cores.
"""

import duckdb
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


DB_PATH = '/root/Common_Crawl/wet_index.duckdb'
WET_DIR = '/mnt/dev/common-crawl/CC-MAIN-2025-51/wet/'


def init_database(db_path: str):
    """Initialize the DuckDB database with schema."""
    conn = duckdb.connect(db_path)

    # Configure DuckDB for bulk loading
    conn.execute("SET threads TO 4")  # DuckDB internal threads for inserts
    conn.execute("SET memory_limit = '8GB'")

    # Create sequence for ID generation (must be before table)
    conn.execute('''
        CREATE SEQUENCE IF NOT EXISTS records_id_seq
    ''')

    # Create main records table
    conn.execute('''
        CREATE TABLE IF NOT EXISTS records (
            id INTEGER PRIMARY KEY DEFAULT nextval('records_id_seq'),
            url VARCHAR NOT NULL,
            language VARCHAR,
            date VARCHAR,
            file_name VARCHAR NOT NULL,
            record_offset BIGINT NOT NULL,
            content_length BIGINT NOT NULL
        )
    ''')

    # Create indices for fast querying
    conn.execute('CREATE INDEX IF NOT EXISTS idx_language ON records(language)')
    conn.execute('CREATE INDEX IF NOT EXISTS idx_file_name ON records(file_name)')
    conn.execute('CREATE INDEX IF NOT EXISTS idx_content_length ON records(content_length)')

    # Create progress tracking table
    conn.execute('''
        CREATE TABLE IF NOT EXISTS indexed_files (
            file_name VARCHAR PRIMARY KEY,
            record_count INTEGER,
            indexed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    ''')

    # Ensure unique index exists for ON CONFLICT
    conn.execute('CREATE UNIQUE INDEX IF NOT EXISTS idx_indexed_files_filename ON indexed_files(file_name)')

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


def process_file_wrapper(filepath: str) -> Tuple[str, List[Tuple], float, str]:
    """Wrapper for parallel processing that returns file name, records, processing time, and error."""
    start_time = time.time()
    records, error = index_single_file(filepath)
    elapsed = time.time() - start_time
    return os.path.basename(filepath), records, elapsed, error


def batch_insert_records(conn, records: List[Tuple], batch_size: int = 5000):
    """
    Insert records using batch VALUES statements instead of executemany.
    This is ~30x faster than executemany for DuckDB.
    """
    def escape_sql(val):
        """Escape a value for SQL insertion."""
        if val is None:
            return 'NULL'
        val = str(val).replace("'", "''")  # Escape single quotes
        return f"'{val}'"

    for i in range(0, len(records), batch_size):
        batch = records[i:i+batch_size]
        values = []
        for r in batch:
            # r = (url, language, date, file_name, record_offset, content_length)
            values.append(f"({escape_sql(r[0])},{escape_sql(r[1])},{escape_sql(r[2])},{escape_sql(r[3])},{r[4]},{r[5]})")

        conn.execute(f'''
            INSERT INTO records (url, language, date, file_name, record_offset, content_length)
            VALUES {','.join(values)}
        ''')


def get_files_to_process(wet_dir: str, db_path: str) -> List[str]:
    """Get list of files that haven't been indexed yet."""
    all_files = sorted([
        os.path.join(wet_dir, f)
        for f in os.listdir(wet_dir)
        if f.endswith('.warc.wet.gz')
    ])

    # Check which files are already indexed
    if os.path.exists(db_path):
        conn = duckdb.connect(db_path, read_only=True)
        result = conn.execute('SELECT file_name FROM indexed_files').fetchall()
        indexed = {row[0] for row in result}
        conn.close()

        files_to_process = [f for f in all_files if os.path.basename(f) not in indexed]
    else:
        files_to_process = all_files

    return files_to_process


def build_index(wet_dir: str, db_path: str, max_workers: int = 16, limit: int = None):
    """
    Build the metadata index from all WET files.

    Args:
        wet_dir: Directory containing WET files
        db_path: Path to DuckDB database
        max_workers: Number of parallel workers (default: 16 for I/O bound work)
        limit: Optional limit on number of files to process (for testing)
    """
    files_to_process = get_files_to_process(wet_dir, db_path)

    if limit:
        files_to_process = files_to_process[:limit]

    if not files_to_process:
        print("All files already indexed!")
        return

    total_files = len(files_to_process)
    print(f"Files to process: {total_files}", flush=True)
    print(f"Using {max_workers} parallel workers", flush=True)

    # Initialize database
    conn = init_database(db_path)

    # Stats tracking
    total_records = 0
    completed = 0
    error_count = 0
    start_time = time.time()

    # Use ProcessPoolExecutor for CPU-intensive gzip decompression
    # Process in chunks to avoid memory accumulation
    chunk_size = max_workers * 4  # Process 4x workers at a time

    with ProcessPoolExecutor(max_workers=max_workers) as executor:
        for chunk_start in range(0, len(files_to_process), chunk_size):
            chunk = files_to_process[chunk_start:chunk_start + chunk_size]
            futures = {executor.submit(process_file_wrapper, f): f for f in chunk}

            for future in as_completed(futures):
                filepath = futures[future]
                try:
                    file_name, records, elapsed, error = future.result()
                    completed += 1

                    if error:
                        error_count += 1
                        print(f"\n[{completed}/{total_files}] {file_name}: ERROR - {error}", file=sys.stderr)
                        continue

                    if not records:
                        conn.execute('''
                            INSERT INTO indexed_files (file_name, record_count)
                            VALUES (?, ?)
                            ON CONFLICT (file_name) DO UPDATE SET record_count = EXCLUDED.record_count
                        ''', [file_name, 0])
                        continue

                    # Insert records in batch (using fast VALUES insert)
                    batch_insert_records(conn, records)

                    # Mark file as indexed
                    conn.execute('''
                        INSERT INTO indexed_files (file_name, record_count)
                        VALUES (?, ?)
                        ON CONFLICT (file_name) DO UPDATE SET record_count = EXCLUDED.record_count
                    ''', [file_name, len(records)])

                    total_records += len(records)

                    # Progress report
                    elapsed_total = time.time() - start_time
                    records_per_sec = total_records / elapsed_total if elapsed_total > 0 else 0
                    files_per_min = (completed / elapsed_total) * 60 if elapsed_total > 0 else 0
                    eta = (total_files - completed) / (completed / elapsed_total) if completed > 0 else 0

                    print(f"[{completed}/{total_files}] {file_name}: {len(records):,} recs | "
                          f"Total: {total_records:,} ({records_per_sec:,.0f}/s) - ETA: {eta/60:.1f}m",
                          flush=True)

                except Exception as e:
                    error_count += 1
                    print(f"\nError processing {filepath}: {e}", file=sys.stderr, flush=True)

            # Checkpoint after each chunk to free memory
            conn.execute("CHECKPOINT")

    elapsed_total = time.time() - start_time

    print(f"\nComplete! Indexed {total_records:,} records from {completed - error_count:,} files "
          f"in {elapsed_total/60:.1f} minutes")
    print(f"Average: {total_records/elapsed_total:,.0f} records/sec, "
          f"{(completed - error_count)/elapsed_total*60:.1f} files/min")
    if error_count > 0:
        print(f"Errors encountered: {error_count} files")

    conn.close()


def show_stats(db_path: str):
    """Show statistics about the index."""
    if not os.path.exists(db_path):
        print("Index database not found. Run build_index first.")
        return

    conn = duckdb.connect(db_path, read_only=True)

    # Total records
    total = conn.execute('SELECT COUNT(*) FROM records').fetchone()[0]
    print(f"\nTotal records: {total:,}")

    # Files indexed
    files = conn.execute('SELECT COUNT(*) FROM indexed_files').fetchone()[0]
    print(f"Files indexed: {files:,}")

    # Language distribution
    print("\nTop 20 languages:")
    results = conn.execute('''
        SELECT language, COUNT(*) as cnt
        FROM records
        GROUP BY language
        ORDER BY cnt DESC
        LIMIT 20
    ''').fetchall()
    for lang, count in results:
        pct = 100.0 * count / total if total else 0
        print(f"  {lang or 'unknown':20s}: {count:>12,} ({pct:5.2f}%)")

    # Date distribution
    print("\nRecords by date:")
    results = conn.execute('''
        SELECT date[:10] as day, COUNT(*) as cnt
        FROM records
        GROUP BY day
        ORDER BY day
        LIMIT 10
    ''').fetchall()
    for day, count in results:
        print(f"  {day}: {count:,}")

    conn.close()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Build WET metadata index')
    parser.add_argument('--workers', '-w', type=int, default=16,
                        help='Number of parallel workers (default: 16)')
    parser.add_argument('--limit', '-l', type=int,
                        help='Limit number of files to process (for testing)')
    parser.add_argument('--stats', '-s', action='store_true',
                        help='Show index statistics')
    parser.add_argument('--db', type=str, default=DB_PATH,
                        help=f'Database path (default: {DB_PATH})')
    parser.add_argument('--input-dir', '-i', type=str, default=WET_DIR,
                        help=f'Input directory containing WET files (default: {WET_DIR})')

    args = parser.parse_args()

    if args.stats:
        show_stats(args.db)
    else:
        build_index(args.input_dir, args.db, max_workers=args.workers, limit=args.limit)
        show_stats(args.db)
