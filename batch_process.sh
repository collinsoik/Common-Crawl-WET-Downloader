#!/bin/bash
set -e

# Configuration (can be overridden via environment variables)
NFS_WET_DIR="${NFS_WET_DIR:-/mnt/dev/common-crawl/CC-MAIN-2025-51/wet}"  # Source directory on NFS
LOCAL_STAGING="${LOCAL_STAGING:-/root/Common_Crawl/staging}"  # Local staging area
BATCH_SIZE="${BATCH_SIZE:-27000}"  # ~1.8TB worth of files (default)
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

    echo "$(date): Copying ${#files[@]} files to local staging..."
    copy_start=$(date +%s)

    for f in "${files[@]}"; do
        cp "$NFS_WET_DIR/$f" "$LOCAL_STAGING/"
    done

    copy_end=$(date +%s)
    copy_duration=$((copy_end - copy_start))
    echo "$(date): Copy complete in $((copy_duration / 3600))h $((copy_duration % 3600 / 60))m"

    echo "$(date): Processing batch locally..."
    process_start=$(date +%s)

    python3 "$SCRIPT_DIR/build_index.py" --input-dir "$LOCAL_STAGING"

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
python3 "$SCRIPT_DIR/build_index.py" --stats
