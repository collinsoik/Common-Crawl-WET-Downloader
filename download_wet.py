#!/usr/bin/env python3
"""
Download Common Crawl WET files from CC-MAIN-2025-51
Uses HTTP downloads with parallel workers and resume support.
"""

import gzip
import json
import logging
import os
import signal
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from urllib.request import urlopen, Request
from urllib.error import URLError, HTTPError

# Configuration
BASE_URL = "https://data.commoncrawl.org/"
CRAWL_ID = "CC-MAIN-2025-51"
PATHS_FILE = f"/mnt/dev/common-crawl/{CRAWL_ID}/wet.paths.gz"
OUTPUT_DIR = Path(f"/mnt/dev/common-crawl/{CRAWL_ID}/wet")
PROGRESS_FILE = Path("/root/Common_Crawl/progress.json")
LOG_FILE = Path("/root/Common_Crawl/download.log")
NUM_WORKERS = 10
MAX_RETRIES = 3
CHUNK_SIZE = 8 * 1024 * 1024  # 8MB chunks

# Global state for graceful shutdown
shutdown_requested = False

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler(LOG_FILE),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)


def signal_handler(signum, frame):
    global shutdown_requested
    logger.info("Shutdown requested, finishing current downloads...")
    shutdown_requested = True


def load_progress():
    """Load progress from JSON file."""
    if PROGRESS_FILE.exists():
        with open(PROGRESS_FILE) as f:
            return json.load(f)
    return {"completed": [], "failed": {}}


def save_progress(progress):
    """Save progress to JSON file."""
    with open(PROGRESS_FILE, 'w') as f:
        json.dump(progress, f, indent=2)


def get_remote_size(url):
    """Get file size from Content-Length header."""
    try:
        req = Request(url, method='HEAD')
        with urlopen(req, timeout=30) as response:
            return int(response.headers.get('Content-Length', 0))
    except Exception:
        return 0


def download_file(s3_path):
    """Download a single file with retry logic."""
    global shutdown_requested

    url = BASE_URL + s3_path
    # Preserve directory structure under wet/
    # s3_path: crawl-data/CC-MAIN-2025-51/segments/.../wet/filename.warc.wet.gz
    filename = os.path.basename(s3_path)
    local_path = OUTPUT_DIR / filename

    # Check if already downloaded with correct size
    if local_path.exists():
        local_size = local_path.stat().st_size
        remote_size = get_remote_size(url)
        if remote_size > 0 and local_size == remote_size:
            return ("skipped", s3_path, "Already exists with correct size")

    # Download with retries
    for attempt in range(MAX_RETRIES):
        if shutdown_requested:
            return ("cancelled", s3_path, "Shutdown requested")

        try:
            req = Request(url)
            with urlopen(req, timeout=300) as response:
                local_path.parent.mkdir(parents=True, exist_ok=True)
                with open(local_path, 'wb') as f:
                    while True:
                        chunk = response.read(CHUNK_SIZE)
                        if not chunk:
                            break
                        f.write(chunk)
            return ("success", s3_path, str(local_path))

        except (URLError, HTTPError, OSError) as e:
            error_msg = str(e)
            if attempt < MAX_RETRIES - 1:
                wait_time = 2 ** attempt  # Exponential backoff
                logger.warning(f"Retry {attempt + 1}/{MAX_RETRIES} for {filename}: {error_msg}")
                time.sleep(wait_time)
            else:
                return ("failed", s3_path, error_msg)

    return ("failed", s3_path, "Max retries exceeded")


def main():
    global shutdown_requested

    # Setup signal handlers
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    # Ensure output directory exists
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    # Load paths
    logger.info(f"Loading paths from {PATHS_FILE}")
    with gzip.open(PATHS_FILE, 'rt') as f:
        all_paths = [line.strip() for line in f if line.strip()]

    total_files = len(all_paths)
    logger.info(f"Total files to download: {total_files}")

    # Load progress
    progress = load_progress()
    completed_set = set(progress["completed"])

    # Filter out already completed files
    pending_paths = [p for p in all_paths if p not in completed_set]
    logger.info(f"Already completed: {len(completed_set)}, Pending: {len(pending_paths)}")

    if not pending_paths:
        logger.info("All files already downloaded!")
        return

    # Download with thread pool
    start_time = time.time()
    completed_count = len(completed_set)
    failed_count = len(progress.get("failed", {}))
    skipped_count = 0

    try:
        with ThreadPoolExecutor(max_workers=NUM_WORKERS) as executor:
            futures = {executor.submit(download_file, path): path for path in pending_paths}

            for future in as_completed(futures):
                if shutdown_requested:
                    executor.shutdown(wait=False, cancel_futures=True)
                    break

                status, path, message = future.result()

                if status == "success":
                    progress["completed"].append(path)
                    completed_count += 1
                    # Remove from failed if previously failed
                    progress["failed"].pop(path, None)
                elif status == "skipped":
                    if path not in progress["completed"]:
                        progress["completed"].append(path)
                    completed_count += 1
                    skipped_count += 1
                elif status == "failed":
                    progress["failed"][path] = message
                    failed_count += 1
                    logger.error(f"Failed: {os.path.basename(path)} - {message}")

                # Progress update every 100 files
                if completed_count % 100 == 0:
                    elapsed = time.time() - start_time
                    rate = (completed_count - len(completed_set)) / elapsed if elapsed > 0 else 0
                    eta = (total_files - completed_count) / rate if rate > 0 else 0
                    logger.info(
                        f"Progress: {completed_count}/{total_files} "
                        f"({100*completed_count/total_files:.1f}%) "
                        f"Rate: {rate:.1f}/s ETA: {eta/3600:.1f}h "
                        f"Failed: {failed_count}"
                    )
                    # Save progress periodically
                    save_progress(progress)

    except KeyboardInterrupt:
        logger.info("Interrupted, saving progress...")
    finally:
        save_progress(progress)
        elapsed = time.time() - start_time
        logger.info(f"Session complete. Time: {elapsed/3600:.2f}h")
        logger.info(f"Completed: {completed_count}/{total_files}, Failed: {failed_count}, Skipped: {skipped_count}")

        if progress["failed"]:
            logger.info(f"Failed files saved to {PROGRESS_FILE}, re-run to retry")


if __name__ == "__main__":
    main()
