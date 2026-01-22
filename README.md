# Common Crawl WET Download

Downloading all WET files from **CC-MAIN-2025-51** (December 2025 crawl).

## Status

- **Total Files**: 100,000
- **Total Size**: ~6.48 TiB
- **Target**: `/mnt/dev/common-crawl/CC-MAIN-2025-51/wet/`
- **Screen Session**: `cc-download`

## Files

| File | Purpose |
|------|---------|
| `download_wet.py` | Main download script (10 parallel workers, HTTP) |
| `progress.json` | Tracks completed/failed files (auto-updated) |
| `download.log` | Detailed log with timestamps |

## Directory Structure

```
/root/Common_Crawl/
├── README.md
├── download_wet.py
├── progress.json
└── download.log

/mnt/dev/common-crawl/CC-MAIN-2025-51/
├── wet.paths.gz          # List of all 100k file paths
└── wet/
    ├── CC-MAIN-*.warc.wet.gz   # Downloaded WET files
    └── ...
```

## Monitoring

```bash
# Reattach to screen session
screen -r cc-download

# Detach from screen
Ctrl+A, D

# Watch log
tail -f /root/Common_Crawl/download.log

# Count downloaded files
find /mnt/dev/common-crawl/CC-MAIN-2025-51/wet -name "*.wet.gz" | wc -l

# Check size
du -sh /mnt/dev/common-crawl/CC-MAIN-2025-51/wet/

# Check NAS space
df -h /mnt/dev
```

## Resume / Retry

The script automatically resumes from where it left off. To retry failed files:

```bash
cd /root/Common_Crawl
python3 download_wet.py
```

## Why HTTP Instead of S3

S3 anonymous access to Common Crawl now requires AWS credentials. HTTP via `https://data.commoncrawl.org/` remains free and open.
