#!/bin/bash
#
# DEPRECATED: This script is superseded by scripts/batch_runner.sh
#
# The old script lacks process locking and can cause DuckDB lock contention
# when run concurrently with other indexing processes.
#
echo "ERROR: This script is deprecated. Use scripts/batch_runner.sh instead."
echo ""
echo "The old script lacks process locking and can cause database conflicts."
echo "DuckDB only allows one writer at a time - running multiple indexers"
echo "will cause failures."
echo ""
echo "To run the new script:"
echo "  ./scripts/batch_runner.sh              # Run in foreground"
echo "  nohup ./scripts/batch_runner.sh &      # Run in background"
echo ""
exit 1

# ===========================================================================
# ORIGINAL SCRIPT BELOW (kept for reference, but will not execute)
# ===========================================================================

# Note: Not using set -e to allow recovery from transient NFS errors

# Configuration (can be overridden via environment variables)
NFS_WET_DIR="${NFS_WET_DIR:-/mnt/dev/common-crawl/CC-MAIN-2025-51/wet}"  # Source directory on NFS
LOCAL_STAGING="${LOCAL_STAGING:-/mnt/ssd/staging}"  # Local staging area (SSD)
BATCH_SIZE="${BATCH_SIZE:-20000}"  # ~1.5TB worth of files (fits on 1.66TB SSD with margin)
DB_PATH="/root/Common_Crawl/wet_index.duckdb"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Create staging directory
mkdir -p "$LOCAL_STAGING"

# Helper function to query database using Python (duckdb CLI may not be installed)
db_query() {
    python3 -c "
import duckdb
import sys
try:
    conn = duckdb.connect('$DB_PATH', read_only=True)
    result = conn.execute('''$1''').fetchall()
    for row in result:
        print(row[0])
    conn.close()
except Exception as e:
    print(f'Error: {e}', file=sys.stderr)
    sys.exit(1)
"
}

# Get count of indexed files
get_indexed_count() {
    python3 -c "
import duckdb
import os
if not os.path.exists('$DB_PATH'):
    print('0')
else:
    conn = duckdb.connect('$DB_PATH', read_only=True)
    result = conn.execute('SELECT COUNT(*) FROM indexed_files').fetchone()
    print(result[0])
    conn.close()
" 2>/dev/null || echo "0"
}

# Get list of all WET files, excluding already-indexed ones
get_unprocessed_files() {
    # List all .wet.gz files from NFS, subtract already indexed
    comm -23 \
        <(find "$NFS_WET_DIR" -name "*.warc.wet.gz" -printf "%f\n" | sort) \
        <(db_query "SELECT DISTINCT file_name FROM indexed_files" 2>/dev/null | sort)
}

# Process in batches
batch_num=1
while true; do
    echo "=== Starting batch $batch_num ==="
    echo "$(date): Checking for unprocessed files..."

    # Get next batch of unprocessed files
    mapfile -t files < <(get_unprocessed_files | head -n "$BATCH_SIZE")

    if [ ${#files[@]} -eq 0 ]; then
        echo "All files processed!"
        break
    fi

    echo "$(date): Copying ${#files[@]} files to local staging using rsync..."
    copy_start=$(date +%s)

    # Write file list to temp file for rsync
    FILELIST=$(mktemp)
    printf '%s\n' "${files[@]}" > "$FILELIST"

    # Use rsync with --files-from for efficient batch transfer
    # --progress shows overall progress, --partial allows resume
    rsync -a --progress --partial --files-from="$FILELIST" "$NFS_WET_DIR/" "$LOCAL_STAGING/"
    rsync_status=$?

    rm -f "$FILELIST"

    copied_count=$(ls "$LOCAL_STAGING"/*.warc.wet.gz 2>/dev/null | wc -l)
    failed_count=$((${#files[@]} - copied_count))
    echo "$(date): Copied $copied_count files ($failed_count failed, rsync exit: $rsync_status)"

    copy_end=$(date +%s)
    copy_duration=$((copy_end - copy_start))
    echo "$(date): Copy complete in $((copy_duration / 3600))h $((copy_duration % 3600 / 60))m"

    echo "$(date): Processing batch locally..."
    process_start=$(date +%s)

    # Use Rust indexer for ~10x faster performance
    "$SCRIPT_DIR/cc-indexer/target/release/cc-indexer" --input-dir "$LOCAL_STAGING" --db "$DB_PATH"

    process_end=$(date +%s)
    process_duration=$((process_end - process_start))
    echo "$(date): Processing complete in $((process_duration / 3600))h $((process_duration % 3600 / 60))m"

    echo "$(date): Cleaning up local staging..."
    rm -f "$LOCAL_STAGING"/*.warc.wet.gz

    # Show progress
    indexed_count=$(get_indexed_count)
    echo "$(date): Total files indexed so far: $indexed_count"

    ((batch_num++))
done

echo "$(date): Complete!"
echo "Final stats:"
"$SCRIPT_DIR/cc-indexer/target/release/cc-indexer" --stats --db "$DB_PATH"
