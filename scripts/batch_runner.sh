#!/bin/bash
#
# batch_runner.sh - Production-grade batch processor for Common Crawl WET files
#
# Designed for unattended multi-day operation with:
# - Process locking to prevent duplicate runs
# - Exponential backoff retry for NAS failures
# - Dynamic batch sizing based on available disk space
# - Graceful shutdown handling (SIGTERM/SIGINT)
# - Comprehensive logging with rotation
# - State persistence for resume after crash/reboot
#
# Usage:
#   ./scripts/batch_runner.sh              # Run in foreground
#   nohup ./scripts/batch_runner.sh &      # Run in background
#   kill -TERM $(cat /var/run/cc-batch-processor.lock)  # Graceful stop
#

set -o pipefail

# ==============================================================================
# CONFIGURATION (can be overridden via environment variables)
# ==============================================================================

# Paths
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"
NFS_WET_DIR="${NFS_WET_DIR:-/mnt/dev/common-crawl/CC-MAIN-2025-51/wet}"
LOCAL_STAGING="${LOCAL_STAGING:-/mnt/ssd/staging}"
DB_PATH="${DB_PATH:-$PROJECT_DIR/wet_index.duckdb}"
INDEXER_BIN="${INDEXER_BIN:-$PROJECT_DIR/cc-indexer/target/release/cc-indexer}"
STATE_FILE="${STATE_FILE:-$PROJECT_DIR/.batch_state}"
LOCK_FILE="${LOCK_FILE:-/var/run/cc-batch-processor.lock}"
LOG_DIR="${LOG_DIR:-$PROJECT_DIR/logs}"

# Tuning
MIN_FREE_SPACE_GB="${MIN_FREE_SPACE_GB:-100}"       # Reserve space on SSD
MAX_BATCH_SIZE="${MAX_BATCH_SIZE:-5000}"            # Upper bound for batch (reduced for stability)
MIN_BATCH_SIZE="${MIN_BATCH_SIZE:-100}"             # Lower bound for batch
AVG_FILE_SIZE_MB="${AVG_FILE_SIZE_MB:-72}"          # Average WET file size
INDEXER_WORKERS="${INDEXER_WORKERS:-16}"            # Parallel threads for cc-indexer
INDEXER_MEMORY="${INDEXER_MEMORY:-16GB}"            # DuckDB memory limit
INDEXER_DB_THREADS="${INDEXER_DB_THREADS:-8}"       # DuckDB threads
INDEXER_VERBOSE="${INDEXER_VERBOSE:-true}"          # Verbose indexer logging

# Retry settings
MAX_RSYNC_RETRIES="${MAX_RSYNC_RETRIES:-5}"
INITIAL_BACKOFF_SECONDS="${INITIAL_BACKOFF_SECONDS:-30}"
NAS_REMOUNT_WAIT_SECONDS="${NAS_REMOUNT_WAIT_SECONDS:-300}"

# ==============================================================================
# GLOBAL STATE
# ==============================================================================

SHUTDOWN_REQUESTED=0
FORCE_SHUTDOWN=0
CURRENT_PHASE=""  # "rsync", "indexer", "cleanup"
LOCK_FD=
BATCH_NUM=0
TOTAL_FILES_PROCESSED=0
TOTAL_RECORDS_INDEXED=0
TEMP_FILES=()  # Track temp files for cleanup

# ==============================================================================
# LOGGING
# ==============================================================================

setup_logging() {
    mkdir -p "$LOG_DIR"

    # Error log (static path, rotated by size)
    ERROR_LOG="$LOG_DIR/batch_runner_errors.log"

    # Create log files if they don't exist
    touch "$ERROR_LOG"

    # Redirect stderr to both console and error log
    exec 2> >(tee -a "$ERROR_LOG" >&2)
}

log() {
    local level="$1"
    shift
    local component="${1:-MAIN}"
    shift
    local message="$*"
    local timestamp
    timestamp=$(date '+%Y-%m-%d %H:%M:%S')

    # Dynamic daily log path - rotates at midnight automatically
    local daily_log="$LOG_DIR/batch_runner_$(date +%Y%m%d).log"

    local log_line="[$timestamp] [$level] [$component] $message"

    # Output to stderr (for console) and append to log file
    # Using stderr avoids interfering with function return values on stdout
    echo "$log_line" >&2
    echo "$log_line" >> "$daily_log"

    if [[ "$level" == "ERROR" ]]; then
        echo "$log_line" >> "$ERROR_LOG"
    fi
}

log_info() { log "INFO" "$@"; }
log_warn() { log "WARN" "$@"; }
log_error() { log "ERROR" "$@"; }
log_debug() { [[ -n "$DEBUG" ]] && log "DEBUG" "$@"; }

rotate_logs() {
    local max_log_files="${MAX_LOG_FILES:-7}"      # Keep 7 days of daily logs
    local max_rsync_logs="${MAX_RSYNC_LOGS:-20}"   # Keep 20 rsync logs
    local max_error_size=$((100 * 1024 * 1024))    # 100MB max error log

    # Rotate daily logs
    local log_count
    log_count=$(find "$LOG_DIR" -maxdepth 1 -name "batch_runner_*.log" -type f 2>/dev/null | wc -l)
    if [[ $log_count -gt $max_log_files ]]; then
        log_info "ROTATE" "Rotating daily logs | count=$log_count max=$max_log_files"
        find "$LOG_DIR" -maxdepth 1 -name "batch_runner_*.log" -type f -printf '%T@ %p\n' | \
            sort -n | head -n -"$max_log_files" | cut -d' ' -f2- | xargs rm -f 2>/dev/null
    fi

    # Rotate rsync logs
    local rsync_count
    rsync_count=$(find "$LOG_DIR" -maxdepth 1 -name "rsync_*.log" -type f 2>/dev/null | wc -l)
    if [[ $rsync_count -gt $max_rsync_logs ]]; then
        log_info "ROTATE" "Rotating rsync logs | count=$rsync_count max=$max_rsync_logs"
        find "$LOG_DIR" -maxdepth 1 -name "rsync_*.log" -type f -printf '%T@ %p\n' | \
            sort -n | head -n -"$max_rsync_logs" | cut -d' ' -f2- | xargs rm -f 2>/dev/null
    fi

    # Truncate error log if too large
    if [[ -f "$ERROR_LOG" ]]; then
        local error_size
        error_size=$(stat -c%s "$ERROR_LOG" 2>/dev/null || echo 0)
        if [[ $error_size -gt $max_error_size ]]; then
            log_info "ROTATE" "Truncating error log | size=$error_size"
            tail -n 10000 "$ERROR_LOG" > "$ERROR_LOG.tmp" && mv "$ERROR_LOG.tmp" "$ERROR_LOG"
        fi
    fi
}

# ==============================================================================
# PROCESS LOCKING
# ==============================================================================

acquire_lock() {
    log_info "LOCK" "Acquiring process lock at $LOCK_FILE"

    local max_attempts=3
    local attempt=0

    while [[ $attempt -lt $max_attempts ]]; do
        # Open lock file for writing (create if needed)
        exec {LOCK_FD}>"$LOCK_FILE"

        # Try to acquire exclusive lock (non-blocking)
        if flock -n "$LOCK_FD"; then
            # Successfully acquired - write PID
            echo $$ > "$LOCK_FILE"
            log_info "LOCK" "Lock acquired | pid=$$"
            return 0
        fi

        # Lock held - check if holder is alive
        local existing_pid
        existing_pid=$(cat "$LOCK_FILE" 2>/dev/null)

        # Handle empty PID (can happen if disk was full when lock was created)
        if [[ -z "$existing_pid" ]]; then
            log_warn "LOCK" "Empty lock file detected, removing stale lock"
            rm -f "$LOCK_FILE"
            exec {LOCK_FD}>&-
            sleep 1
            attempt=$((attempt + 1))
            continue
        fi

        # Validate PID is numeric before checking
        if [[ "$existing_pid" =~ ^[0-9]+$ ]] && kill -0 "$existing_pid" 2>/dev/null; then
            log_error "LOCK" "Another instance is running | pid=$existing_pid"
            exec {LOCK_FD}>&-
            return 1
        fi

        # Stale lock (invalid PID or dead process) - close FD and retry
        log_warn "LOCK" "Stale lock detected, retrying | old_pid=$existing_pid attempt=$((attempt+1))"
        exec {LOCK_FD}>&-
        sleep 1
        attempt=$((attempt + 1))
    done

    log_error "LOCK" "Failed to acquire lock after $max_attempts attempts"
    return 1
}

release_lock() {
    if [[ -n "$LOCK_FD" ]]; then
        log_info "LOCK" "Releasing process lock"
        flock -u "$LOCK_FD" 2>/dev/null
        exec {LOCK_FD}>&-
        rm -f "$LOCK_FILE"
    fi
}

# ==============================================================================
# SIGNAL HANDLERS
# ==============================================================================

handle_sigterm() {
    if [[ $SHUTDOWN_REQUESTED -eq 1 ]]; then
        log_warn "SIGNAL" "Second termination signal received, forcing exit"
        FORCE_SHUTDOWN=1
        return
    fi

    SHUTDOWN_REQUESTED=1
    log_info "SIGNAL" "Shutdown requested (SIGTERM), finishing current phase | phase=$CURRENT_PHASE"

    # If we're in a phase, let it finish
    if [[ -n "$CURRENT_PHASE" ]]; then
        log_info "SIGNAL" "Waiting for $CURRENT_PHASE to complete..."
    fi
}

handle_sigint() {
    if [[ $SHUTDOWN_REQUESTED -eq 1 ]]; then
        log_warn "SIGNAL" "Second interrupt received, forcing exit"
        FORCE_SHUTDOWN=1
        exit 130
    fi

    SHUTDOWN_REQUESTED=1
    log_info "SIGNAL" "Shutdown requested (SIGINT), finishing current phase | phase=$CURRENT_PHASE"
    echo ""
    echo "Graceful shutdown initiated. Press Ctrl+C again to force quit."
}

setup_signal_handlers() {
    trap handle_sigterm SIGTERM
    trap handle_sigint SIGINT
    trap cleanup EXIT
}

cleanup() {
    local exit_code=$?
    log_info "CLEANUP" "Cleaning up | exit_code=$exit_code"

    # Clean up any tracked temp files
    for tmp in "${TEMP_FILES[@]}"; do
        rm -f "$tmp" 2>/dev/null
    done

    save_state
    release_lock
    log_info "CLEANUP" "Batch runner exiting"
}

check_shutdown() {
    if [[ $FORCE_SHUTDOWN -eq 1 ]]; then
        log_warn "SHUTDOWN" "Force shutdown, exiting immediately"
        exit 1
    fi

    if [[ $SHUTDOWN_REQUESTED -eq 1 ]]; then
        log_info "SHUTDOWN" "Graceful shutdown, saving state and exiting"
        save_state
        exit 0
    fi
}

# ==============================================================================
# ORPHAN PROCESS CLEANUP
# ==============================================================================

kill_orphaned_indexers() {
    log_info "CLEANUP" "Checking for orphaned cc-indexer processes"

    local pids
    pids=$(pgrep -f "cc-indexer" 2>/dev/null || true)

    if [[ -n "$pids" ]]; then
        log_warn "CLEANUP" "Found orphaned cc-indexer processes: $pids"
        for pid in $pids; do
            log_info "CLEANUP" "Killing orphaned indexer | pid=$pid"
            kill -TERM "$pid" 2>/dev/null || true
        done

        # Wait up to 30s for graceful shutdown
        local waited=0
        while [[ $waited -lt 30 ]]; do
            pids=$(pgrep -f "cc-indexer" 2>/dev/null || true)
            [[ -z "$pids" ]] && break
            sleep 1
            waited=$((waited + 1))
        done

        # Force kill if still running
        pids=$(pgrep -f "cc-indexer" 2>/dev/null || true)
        if [[ -n "$pids" ]]; then
            log_warn "CLEANUP" "Force killing stubborn indexers: $pids"
            kill -9 $pids 2>/dev/null || true
            sleep 2
        fi

        log_info "CLEANUP" "Orphaned indexers terminated"
    else
        log_info "CLEANUP" "No orphaned indexers found"
    fi

    # Remove stale DuckDB WAL file if it exists and DB is not locked
    if [[ -f "${DB_PATH}.wal" ]]; then
        # Only remove if no process has either DB or WAL file open
        if ! lsof "$DB_PATH" >/dev/null 2>&1 && ! lsof "${DB_PATH}.wal" >/dev/null 2>&1; then
            log_info "CLEANUP" "Removing stale WAL file"
            rm -f "${DB_PATH}.wal" 2>/dev/null || true
        fi
    fi
}

# ==============================================================================
# STATE PERSISTENCE
# ==============================================================================

save_state() {
    log_info "STATE" "Saving state to $STATE_FILE"
    local tmp_state="${STATE_FILE}.tmp.$$"

    cat > "$tmp_state" <<EOF
# Batch runner state - $(date)
BATCH_NUM=$BATCH_NUM
TOTAL_FILES_PROCESSED=$TOTAL_FILES_PROCESSED
TOTAL_RECORDS_INDEXED=$TOTAL_RECORDS_INDEXED
LAST_RUN=$(date +%s)
EOF

    if [[ $? -eq 0 ]] && [[ -s "$tmp_state" ]]; then
        # Atomic rename after successful write
        sync "$tmp_state" 2>/dev/null || true
        mv "$tmp_state" "$STATE_FILE"
    else
        log_error "STATE" "Failed to write state file"
        rm -f "$tmp_state"
        return 1
    fi
}

load_state() {
    if [[ -f "$STATE_FILE" ]]; then
        log_info "STATE" "Loading state from $STATE_FILE"
        # shellcheck source=/dev/null
        source "$STATE_FILE"
        log_info "STATE" "Resumed | batch=$BATCH_NUM files_processed=$TOTAL_FILES_PROCESSED"
    else
        log_info "STATE" "No previous state found, starting fresh"
        BATCH_NUM=0
        TOTAL_FILES_PROCESSED=0
        TOTAL_RECORDS_INDEXED=0
    fi
}

# ==============================================================================
# PREFLIGHT CHECKS
# ==============================================================================

preflight_checks() {
    log_info "PREFLIGHT" "Running preflight checks"
    local errors=0

    # Check NAS mount - extract mount point dynamically
    local nfs_mount
    nfs_mount=$(df "$NFS_WET_DIR" 2>/dev/null | awk 'NR==2 {print $6}')
    if [[ -z "$nfs_mount" ]] || ! mountpoint -q "$nfs_mount" 2>/dev/null; then
        log_error "PREFLIGHT" "NFS not mounted for $NFS_WET_DIR"
        errors=$((errors + 1))
    elif [[ ! -d "$NFS_WET_DIR" ]]; then
        log_error "PREFLIGHT" "WET directory not accessible | path=$NFS_WET_DIR"
        errors=$((errors + 1))
    else
        # Quick check that we can access files (use find to avoid arg list too long)
        local sample_file
        sample_file=$(find "$NFS_WET_DIR" -maxdepth 1 -name "*.warc.wet.gz" -print -quit 2>/dev/null)
        if [[ -z "$sample_file" ]]; then
            log_error "PREFLIGHT" "No WET files found in $NFS_WET_DIR"
            errors=$((errors + 1))
        else
            log_info "PREFLIGHT" "NAS accessible | path=$NFS_WET_DIR"
        fi
    fi

    # Check indexer binary
    if [[ ! -x "$INDEXER_BIN" ]]; then
        log_error "PREFLIGHT" "Indexer binary not found or not executable | path=$INDEXER_BIN"
        errors=$((errors + 1))
    else
        log_info "PREFLIGHT" "Indexer binary found | path=$INDEXER_BIN"
    fi

    # Check staging directory
    if [[ ! -d "$LOCAL_STAGING" ]]; then
        log_info "PREFLIGHT" "Creating staging directory | path=$LOCAL_STAGING"
        mkdir -p "$LOCAL_STAGING"
    fi

    # Check minimum disk space
    local available_gb
    available_gb=$(df -BG "$LOCAL_STAGING" | awk 'NR==2 {gsub(/G/,"",$4); print $4}')
    if [[ "$available_gb" -lt "$MIN_FREE_SPACE_GB" ]]; then
        log_error "PREFLIGHT" "Insufficient disk space | available=${available_gb}GB required=${MIN_FREE_SPACE_GB}GB"
        errors=$((errors + 1))
    else
        log_info "PREFLIGHT" "Disk space OK | available=${available_gb}GB"
    fi

    # Check database accessibility
    if [[ -f "$DB_PATH" ]]; then
        if ! python3 -c "import duckdb; duckdb.connect('$DB_PATH', read_only=True).close()" 2>/dev/null; then
            log_error "PREFLIGHT" "Cannot open database | path=$DB_PATH"
            errors=$((errors + 1))
        else
            log_info "PREFLIGHT" "Database accessible | path=$DB_PATH"
        fi
    else
        log_info "PREFLIGHT" "Database will be created | path=$DB_PATH"
    fi

    if [[ $errors -gt 0 ]]; then
        log_error "PREFLIGHT" "Preflight checks failed | errors=$errors"
        return 1
    fi

    log_info "PREFLIGHT" "All preflight checks passed"
    return 0
}

wait_for_preflight() {
    local attempt=1
    local max_attempts=10

    while [[ $attempt -le $max_attempts ]]; do
        check_shutdown

        if preflight_checks; then
            return 0
        fi

        log_warn "PREFLIGHT" "Waiting ${NAS_REMOUNT_WAIT_SECONDS}s before retry | attempt=$attempt/$max_attempts"
        sleep "$NAS_REMOUNT_WAIT_SECONDS"
        attempt=$((attempt + 1))
    done

    log_error "PREFLIGHT" "Max preflight attempts reached, giving up"
    return 1
}

# ==============================================================================
# DYNAMIC BATCH SIZING
# ==============================================================================

calculate_batch_size() {
    local available_gb
    available_gb=$(df -BG "$LOCAL_STAGING" | awk 'NR==2 {gsub(/G/,"",$4); print $4}')

    # Calculate usable space (available - reserve)
    local usable_gb=$((available_gb - MIN_FREE_SPACE_GB))

    if [[ $usable_gb -lt 10 ]]; then
        log_warn "BATCH" "Very low usable space | usable=${usable_gb}GB"
        echo "$MIN_BATCH_SIZE"
        return
    fi

    # Convert to MB and calculate batch size
    local usable_mb=$((usable_gb * 1024))
    local batch_size=$((usable_mb / AVG_FILE_SIZE_MB))

    # Apply bounds
    if [[ $batch_size -lt $MIN_BATCH_SIZE ]]; then
        batch_size=$MIN_BATCH_SIZE
    elif [[ $batch_size -gt $MAX_BATCH_SIZE ]]; then
        batch_size=$MAX_BATCH_SIZE
    fi

    log_info "BATCH" "Calculated batch size | available=${available_gb}GB usable=${usable_gb}GB batch_size=$batch_size"
    echo "$batch_size"
}

# ==============================================================================
# DATABASE QUERIES
# ==============================================================================

get_indexed_count() {
    timeout 60 python3 -c "
import duckdb
import os
db_path = '$DB_PATH'
if not os.path.exists(db_path):
    print('0')
else:
    conn = duckdb.connect(db_path, read_only=True)
    result = conn.execute('SELECT COUNT(*) FROM indexed_files').fetchone()
    print(result[0])
    conn.close()
" 2>/dev/null || echo "0"
}

get_indexed_files_set() {
    timeout 120 python3 -c "
import duckdb
import os
db_path = '$DB_PATH'
if os.path.exists(db_path):
    conn = duckdb.connect(db_path, read_only=True)
    try:
        result = conn.execute('SELECT DISTINCT file_name FROM indexed_files').fetchall()
        for row in result:
            print(row[0])
    except:
        pass
    conn.close()
" 2>/dev/null | sort
}

get_unprocessed_files() {
    local batch_size="$1"

    log_info "FILES" "Finding unprocessed files | batch_size=$batch_size"

    # Get list of all WET files from NFS
    local all_files
    all_files=$(find "$NFS_WET_DIR" -maxdepth 1 -name "*.warc.wet.gz" -printf "%f\n" | sort)
    local total_files
    total_files=$(echo "$all_files" | wc -l)

    # Get already indexed files
    local indexed_files
    indexed_files=$(get_indexed_files_set)
    local indexed_count
    indexed_count=$(echo "$indexed_files" | grep -c . || echo 0)

    # Find files not yet indexed
    local unprocessed
    unprocessed=$(comm -23 <(echo "$all_files") <(echo "$indexed_files"))
    local unprocessed_count
    unprocessed_count=$(echo "$unprocessed" | grep -c . || echo 0)

    log_info "FILES" "File status | total=$total_files indexed=$indexed_count remaining=$unprocessed_count"

    # Return requested batch
    echo "$unprocessed" | head -n "$batch_size"
}

# ==============================================================================
# RSYNC WITH RETRY
# ==============================================================================

classify_rsync_error() {
    local exit_code="$1"

    # Rsync exit codes:
    # 0 - Success
    # 1 - Syntax or usage error
    # 2 - Protocol incompatibility
    # 3 - Errors selecting files
    # 4 - Requested action not supported
    # 5 - Error starting client-server protocol
    # 10 - Error in socket I/O (transient)
    # 11 - Error in file I/O (could be transient - NFS issues)
    # 12 - Error in rsync protocol data stream (transient)
    # 20 - Received SIGUSR1 or SIGINT
    # 21 - Some error returned by waitpid()
    # 22 - Error allocating core memory
    # 23 - Partial transfer (some files not transferred)
    # 24 - Partial transfer (vanished source files)
    # 25 - The --max-delete limit stopped deletions
    # 30 - Timeout in data send/receive (transient)
    # 35 - Timeout waiting for daemon connection (transient)

    case $exit_code in
        0)
            echo "success"
            ;;
        10|11|12|30|35)
            echo "transient"
            ;;
        23|24)
            # Partial transfers - may be acceptable
            echo "partial"
            ;;
        20)
            echo "interrupted"
            ;;
        *)
            echo "fatal"
            ;;
    esac
}

rsync_with_retry() {
    local filelist="$1"
    local attempt=1
    local backoff=$INITIAL_BACKOFF_SECONDS
    local rsync_log="$LOG_DIR/rsync_$(date +%Y%m%d_%H%M%S).log"

    while [[ $attempt -le $MAX_RSYNC_RETRIES ]]; do
        check_shutdown

        log_info "RSYNC" "Starting rsync | attempt=$attempt/$MAX_RSYNC_RETRIES"

        CURRENT_PHASE="rsync"

        # Note: --contimeout only works with rsync daemon, not local/NFS transfers
        rsync -a --progress --partial \
            --timeout=300 \
            --files-from="$filelist" \
            "$NFS_WET_DIR/" \
            "$LOCAL_STAGING/" \
            2>&1 | tee "$rsync_log"

        local rsync_exit=${PIPESTATUS[0]}
        local error_class
        error_class=$(classify_rsync_error "$rsync_exit")

        CURRENT_PHASE=""

        log_info "RSYNC" "Rsync completed | exit_code=$rsync_exit class=$error_class log=$rsync_log"

        case $error_class in
            success)
                return 0
                ;;
            partial)
                log_warn "RSYNC" "Partial transfer, some files may be missing"
                return 0  # Continue with what we got
                ;;
            interrupted)
                log_info "RSYNC" "Rsync interrupted by signal"
                return 1
                ;;
            transient)
                if [[ $attempt -lt $MAX_RSYNC_RETRIES ]]; then
                    log_warn "RSYNC" "Transient error, retrying after ${backoff}s | attempt=$attempt"
                    sleep "$backoff"
                    backoff=$((backoff * 2))
                    attempt=$((attempt + 1))
                else
                    log_error "RSYNC" "Max retries reached for transient errors"
                    return 1
                fi
                ;;
            fatal)
                log_error "RSYNC" "Fatal rsync error, not retrying | exit_code=$rsync_exit"
                return 1
                ;;
        esac
    done

    return 1
}

# ==============================================================================
# INDEXER
# ==============================================================================

run_indexer() {
    # Kill any orphaned indexers before starting
    kill_orphaned_indexers

    # Allow kernel to release file locks after process termination
    sleep 2

    # Wait for WAL file to be released (DuckDB may hold locks briefly after process exit)
    local wait_count=0
    while lsof "${DB_PATH}.wal" >/dev/null 2>&1 && [[ $wait_count -lt 30 ]]; do
        log_info "INDEXER" "Waiting for WAL file lock to be released | attempt=$wait_count"
        sleep 1
        wait_count=$((wait_count + 1))
    done

    if [[ $wait_count -ge 30 ]]; then
        log_warn "INDEXER" "WAL file still locked after 30s, proceeding anyway"
    fi

    local file_count
    file_count=$(find "$LOCAL_STAGING" -name "*.warc.wet.gz" 2>/dev/null | wc -l)

    log_info "INDEXER" "Starting indexer | files=$file_count workers=$INDEXER_WORKERS memory=$INDEXER_MEMORY db_threads=$INDEXER_DB_THREADS"

    CURRENT_PHASE="indexer"

    local indexer_start
    indexer_start=$(date +%s)

    # Build indexer command with optional verbose flag
    local verbose_flag=""
    if [[ "$INDEXER_VERBOSE" == "true" ]]; then
        verbose_flag="--verbose"
    fi

    # Start disk space monitor in background
    local monitor_pid
    (
        while true; do
            sleep 60
            local space_gb
            space_gb=$(df -BG "$LOCAL_STAGING" | awk 'NR==2 {gsub(/G/,"",$4); print $4}')
            if [[ "$space_gb" -lt "$MIN_FREE_SPACE_GB" ]]; then
                log_error "MONITOR" "Disk space critical: ${space_gb}GB remaining - stopping indexer"
                pkill -TERM -f "cc-indexer" 2>/dev/null || true
                break
            fi
            # Also check database partition
            local db_space_gb
            db_space_gb=$(df -BG "$(dirname "$DB_PATH")" | awk 'NR==2 {gsub(/G/,"",$4); print $4}')
            if [[ "$db_space_gb" -lt "$MIN_FREE_SPACE_GB" ]]; then
                log_error "MONITOR" "DB partition space critical: ${db_space_gb}GB remaining - stopping indexer"
                pkill -TERM -f "cc-indexer" 2>/dev/null || true
                break
            fi
        done
    ) &
    monitor_pid=$!

    # Run indexer with 4-hour timeout (14400 seconds) to prevent runaway processes
    # --kill-after=60 sends SIGKILL if process doesn't exit within 60s of SIGTERM
    timeout --signal=TERM --kill-after=60 14400 \
        "$INDEXER_BIN" \
        --input-dir "$LOCAL_STAGING" \
        --db "$DB_PATH" \
        --workers "$INDEXER_WORKERS" \
        --memory-limit "$INDEXER_MEMORY" \
        --db-threads "$INDEXER_DB_THREADS" \
        --bulk-mode \
        $verbose_flag

    local indexer_exit=$?

    # Check if timeout killed the process (exit code 124 = timeout, 137 = killed)
    if [[ $indexer_exit -eq 124 ]]; then
        log_error "INDEXER" "Indexer timed out after 4 hours"
    elif [[ $indexer_exit -eq 137 ]]; then
        log_error "INDEXER" "Indexer was force-killed after timeout"
    fi

    # Stop the disk space monitor
    kill "$monitor_pid" 2>/dev/null || true
    wait "$monitor_pid" 2>/dev/null || true

    local indexer_end
    indexer_end=$(date +%s)
    local duration=$((indexer_end - indexer_start))

    CURRENT_PHASE=""

    # Calculate throughput
    local files_per_sec=0
    if [[ $duration -gt 0 ]]; then
        files_per_sec=$((file_count / duration))
    fi

    if [[ $indexer_exit -eq 0 ]]; then
        log_info "INDEXER" "Indexer completed | duration=${duration}s files=$file_count rate=${files_per_sec}/s"
        return 0
    else
        log_error "INDEXER" "Indexer failed | exit_code=$indexer_exit duration=${duration}s"
        return 1
    fi
}

# ==============================================================================
# CLEANUP
# ==============================================================================

cleanup_staging() {
    log_info "CLEANUP" "Cleaning up staging directory"

    CURRENT_PHASE="cleanup"

    local count
    count=$(find "$LOCAL_STAGING" -name "*.warc.wet.gz" 2>/dev/null | wc -l)

    if [[ $count -gt 0 ]]; then
        rm -f "$LOCAL_STAGING"/*.warc.wet.gz
        log_info "CLEANUP" "Removed $count files from staging"
    else
        log_info "CLEANUP" "Staging already empty"
    fi

    CURRENT_PHASE=""
}

# ==============================================================================
# MAIN LOOP
# ==============================================================================

main() {
    echo "=============================================="
    echo "  Common Crawl Batch Runner"
    echo "  $(date)"
    echo "=============================================="

    setup_logging
    setup_signal_handlers

    log_info "MAIN" "Starting batch runner | pid=$$"
    log_info "MAIN" "Configuration:"
    log_info "MAIN" "  NFS_WET_DIR=$NFS_WET_DIR"
    log_info "MAIN" "  LOCAL_STAGING=$LOCAL_STAGING"
    log_info "MAIN" "  DB_PATH=$DB_PATH"
    log_info "MAIN" "  INDEXER_BIN=$INDEXER_BIN"
    log_info "MAIN" "  INDEXER_WORKERS=$INDEXER_WORKERS"
    log_info "MAIN" "  MAX_BATCH_SIZE=$MAX_BATCH_SIZE"

    # Acquire lock
    if ! acquire_lock; then
        log_error "MAIN" "Failed to acquire lock, exiting"
        exit 1
    fi

    # Clean up any orphaned indexer processes from previous runs
    kill_orphaned_indexers

    # Load previous state
    load_state

    # Initial preflight
    if ! wait_for_preflight; then
        log_error "MAIN" "Failed preflight checks, exiting"
        exit 1
    fi

    # Main processing loop
    while true; do
        check_shutdown

        ((BATCH_NUM++))
        local batch_start
        batch_start=$(date +%s)

        log_info "MAIN" "========== Starting batch $BATCH_NUM =========="

        # Rotate logs to prevent disk exhaustion
        rotate_logs

        # Preflight checks for each batch
        if ! preflight_checks; then
            log_warn "MAIN" "Preflight failed, waiting for recovery"
            if ! wait_for_preflight; then
                log_error "MAIN" "Failed to recover, exiting"
                exit 1
            fi
        fi

        # Calculate dynamic batch size
        local batch_size
        batch_size=$(calculate_batch_size)

        # Get unprocessed files
        mapfile -t files < <(get_unprocessed_files "$batch_size")

        if [[ ${#files[@]} -eq 0 ]]; then
            log_info "MAIN" "All files have been processed!"
            break
        fi

        log_info "MAIN" "Processing ${#files[@]} files in batch $BATCH_NUM"

        # Write file list for rsync
        local filelist
        filelist=$(mktemp)
        TEMP_FILES+=("$filelist")  # Track for cleanup on signal
        printf '%s\n' "${files[@]}" > "$filelist"

        # Copy files
        local copy_start
        copy_start=$(date +%s)

        if ! rsync_with_retry "$filelist"; then
            rm -f "$filelist"
            log_error "MAIN" "Rsync failed, skipping batch"
            cleanup_staging
            save_state
            continue
        fi

        rm -f "$filelist"

        local copy_end
        copy_end=$(date +%s)
        local copy_duration=$((copy_end - copy_start))

        # Count actually copied files
        local copied_count
        copied_count=$(find "$LOCAL_STAGING" -name "*.warc.wet.gz" 2>/dev/null | wc -l)
        log_info "MAIN" "Rsync complete | files=$copied_count duration=${copy_duration}s"

        if [[ $copied_count -eq 0 ]]; then
            log_warn "MAIN" "No files were copied, skipping indexer"
            continue
        fi

        # Run indexer
        check_shutdown

        # Check disk space before indexer (it may need temp space)
        local pre_indexer_space
        pre_indexer_space=$(df -BG "$LOCAL_STAGING" | awk 'NR==2 {gsub(/G/,"",$4); print $4}')
        if [[ "$pre_indexer_space" -lt "$MIN_FREE_SPACE_GB" ]]; then
            log_error "MAIN" "Insufficient disk space for indexer | available=${pre_indexer_space}GB required=${MIN_FREE_SPACE_GB}GB"
            cleanup_staging
            save_state
            continue
        fi

        if ! run_indexer; then
            log_error "MAIN" "Indexer failed for batch $BATCH_NUM"
            # Continue anyway - files will be retried next run
        fi

        # Cleanup
        cleanup_staging

        # Update stats
        TOTAL_FILES_PROCESSED=$((TOTAL_FILES_PROCESSED + copied_count))
        local indexed_count
        indexed_count=$(get_indexed_count)
        TOTAL_RECORDS_INDEXED=$indexed_count

        local batch_end
        batch_end=$(date +%s)
        local batch_duration=$((batch_end - batch_start))
        local batch_hours=$((batch_duration / 3600))
        local batch_mins=$(((batch_duration % 3600) / 60))

        log_info "MAIN" "Batch $BATCH_NUM complete | files=$copied_count duration=${batch_hours}h${batch_mins}m"
        log_info "MAIN" "Overall progress | indexed=$indexed_count session_processed=$TOTAL_FILES_PROCESSED"

        # Save state after each batch
        save_state
    done

    log_info "MAIN" "=============================================="
    log_info "MAIN" "  Batch processing complete!"
    log_info "MAIN" "=============================================="

    # Show final stats
    "$INDEXER_BIN" --stats --db "$DB_PATH"
}

# ==============================================================================
# ENTRY POINT
# ==============================================================================

main "$@"
