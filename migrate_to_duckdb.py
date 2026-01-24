#!/usr/bin/env python3
"""
One-time migration script to convert SQLite database to DuckDB.
"""

import duckdb
import os
import sys

SQLITE_PATH = '/root/Common_Crawl/wet_index.db'
DUCKDB_PATH = '/root/Common_Crawl/wet_index.duckdb'


def migrate():
    """Migrate data from SQLite to DuckDB."""

    if not os.path.exists(SQLITE_PATH):
        print(f"SQLite database not found: {SQLITE_PATH}")
        print("Nothing to migrate. The new DuckDB database will be created when you run build_index.py")
        return

    if os.path.exists(DUCKDB_PATH):
        print(f"DuckDB database already exists: {DUCKDB_PATH}")
        response = input("Overwrite? (y/N): ").strip().lower()
        if response != 'y':
            print("Migration cancelled.")
            return
        os.remove(DUCKDB_PATH)

    print(f"Migrating from {SQLITE_PATH} to {DUCKDB_PATH}...")

    conn = duckdb.connect(DUCKDB_PATH)

    # Install and load SQLite extension
    print("Loading SQLite extension...")
    conn.execute("INSTALL sqlite; LOAD sqlite;")

    # Migrate records table
    print("Migrating records table (this may take a while)...")
    conn.execute(f"""
        CREATE TABLE records AS
        SELECT * FROM sqlite_scan('{SQLITE_PATH}', 'records')
    """)

    # Get record count
    record_count = conn.execute("SELECT COUNT(*) FROM records").fetchone()[0]
    print(f"  Migrated {record_count:,} records")

    # Migrate indexed_files table
    print("Migrating indexed_files table...")
    conn.execute(f"""
        CREATE TABLE indexed_files AS
        SELECT * FROM sqlite_scan('{SQLITE_PATH}', 'indexed_files')
    """)

    file_count = conn.execute("SELECT COUNT(*) FROM indexed_files").fetchone()[0]
    print(f"  Migrated {file_count:,} indexed files")

    # Create indexes
    print("Creating indexes...")
    conn.execute("CREATE INDEX idx_language ON records(language)")
    conn.execute("CREATE INDEX idx_file_name ON records(file_name)")
    conn.execute("CREATE INDEX idx_content_length ON records(content_length)")

    # Create sequence for future inserts
    print("Creating ID sequence...")
    max_id = conn.execute("SELECT COALESCE(MAX(id), 0) FROM records").fetchone()[0]
    conn.execute(f"CREATE SEQUENCE records_id_seq START WITH {max_id + 1}")

    conn.close()

    # Compare file sizes
    sqlite_size = os.path.getsize(SQLITE_PATH)
    duckdb_size = os.path.getsize(DUCKDB_PATH)

    print(f"\nMigration complete!")
    print(f"  SQLite size:  {sqlite_size / (1024**3):.2f} GB")
    print(f"  DuckDB size:  {duckdb_size / (1024**3):.2f} GB")
    print(f"  Compression:  {(1 - duckdb_size/sqlite_size) * 100:.1f}% smaller")
    print(f"\nKeep {SQLITE_PATH} as backup until you verify the migration.")


def verify():
    """Verify the migration was successful."""
    if not os.path.exists(DUCKDB_PATH):
        print(f"DuckDB database not found: {DUCKDB_PATH}")
        return False

    conn = duckdb.connect(DUCKDB_PATH, read_only=True)

    print("Verification:")

    # Check record count
    record_count = conn.execute("SELECT COUNT(*) FROM records").fetchone()[0]
    print(f"  Records: {record_count:,}")

    # Check file count
    file_count = conn.execute("SELECT COUNT(*) FROM indexed_files").fetchone()[0]
    print(f"  Indexed files: {file_count:,}")

    # Test a query
    print("\n  Top 5 languages:")
    results = conn.execute("""
        SELECT language, COUNT(*) as cnt
        FROM records
        GROUP BY language
        ORDER BY cnt DESC
        LIMIT 5
    """).fetchall()

    for lang, count in results:
        print(f"    {lang or 'unknown':20s}: {count:>12,}")

    conn.close()
    return True


if __name__ == '__main__':
    if len(sys.argv) > 1 and sys.argv[1] == '--verify':
        verify()
    else:
        migrate()
        print("\nRun with --verify to check the migration.")
