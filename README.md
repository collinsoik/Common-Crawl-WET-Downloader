# Common Crawl WET Parser & Search

Tools for downloading, indexing, and searching Common Crawl WET files from **CC-MAIN-2025-51** (December 2025 crawl).

## Current Status

| Component | Status |
|-----------|--------|
| Download | Complete (~100k files, 6.5TB) |
| WET Parser | Complete |
| Metadata Index | In Progress (~3.6M records indexed) |
| Keyword Search | Complete |
| Full-Text Search (FTS5) | Not Started |

### Index Progress

- **~3.6 million records** indexed from **~541 files**
- Index is resumable - run `build_index.py` to continue
- Some files may error due to concurrent access (handled gracefully)

## Data Overview

- **Source**: Common Crawl CC-MAIN-2025-51
- **Format**: WARC/WET (Web Extracted Text)
- **Location**: `/mnt/dev/common-crawl/CC-MAIN-2025-51/wet/`
- **Size**: ~100,000 files, 6.5TB compressed
- **Record fields**: URL, date, language, plain text content

## Files

| File | Purpose |
|------|---------|
| `download_wet.py` | WET file downloader (10 parallel workers) |
| `parse_wet.py` | Core WET record parser |
| `build_index.py` | SQLite metadata index builder |
| `search.py` | Search interface (CLI and interactive) |

## Quick Start

### 1. Build the Index

```bash
# Build index with parallel workers (resumable)
python3 build_index.py --workers 8

# Limit files for testing
python3 build_index.py --limit 100

# View statistics
python3 build_index.py --stats
```

### 2. Search

```bash
# Search English content
python3 search.py "artificial intelligence" --language eng --max-results 20

# Search Chinese content
python3 search.py "人工智能" --language zho

# Interactive mode
python3 search.py --interactive
```

## Search Options

| Option | Description |
|--------|-------------|
| `--language`, `-l` | Filter by language code (eng, zho, rus, etc.) |
| `--max-results`, `-n` | Maximum results (default: 20) |
| `--workers`, `-w` | Parallel search workers (default: 4) |
| `--case-sensitive`, `-c` | Case-sensitive matching |
| `--no-index` | Search without index (slower) |
| `--interactive`, `-i` | Interactive mode |

## Language Codes

Top languages in the dataset:

| Code | Language | % |
|------|----------|---|
| `eng` | English | ~38% |
| `rus` | Russian | ~4% |
| `deu` | German | ~4% |
| `zho` | Chinese | ~3% |
| `spa` | Spanish | ~3% |
| `fra` | French | ~3% |
| `jpn` | Japanese | ~2% |

Multi-language records: `eng,zho`, `jpn,eng`, etc.

## Architecture

```
WET Files (.warc.wet.gz)
        │
        ▼
┌─────────────────────┐
│   build_index.py    │  ──▶  SQLite Index (metadata only)
│   (parallel parse)  │       - url, language, date
└─────────────────────┘       - file_name, offset, length
                                      │
                                      ▼
                              ┌─────────────────────┐
User Query ──────────────────▶│     search.py       │
(keyword + language)          │  1. Query index     │
                              │  2. Scan matching   │
                              │     files only      │
                              └─────────────────────┘
                                      │
                                      ▼
                              Search Results
                              (URL + snippet)
```

## Index Schema

```sql
CREATE TABLE records (
    id INTEGER PRIMARY KEY,
    url TEXT NOT NULL,
    language TEXT,
    date TEXT,
    file_name TEXT NOT NULL,
    record_offset INTEGER NOT NULL,
    content_length INTEGER NOT NULL
);

CREATE INDEX idx_language ON records(language);
CREATE INDEX idx_file_name ON records(file_name);
```

## Monitoring Downloads

```bash
# Reattach to download screen
screen -r cc-download

# Watch download log
tail -f /root/Common_Crawl/download.log

# Count downloaded files
ls /mnt/dev/common-crawl/CC-MAIN-2025-51/wet/*.wet.gz | wc -l

# Check disk usage
du -sh /mnt/dev/common-crawl/CC-MAIN-2025-51/wet/
```

## Known Issues

1. **Permission errors during indexing**: Files may be locked by concurrent downloads or NAS access. The indexer skips these and can be re-run.

2. **No random access in gzip**: Can't seek directly to record offsets, so search streams through files sequentially.

## Future Work

- [ ] Complete full dataset indexing
- [ ] Add FTS5 full-text search for faster keyword matching
- [ ] URL pattern filtering
- [ ] Export to CSV/JSON
- [ ] Web interface

## Requirements

Python 3.8+ (uses only stdlib: gzip, sqlite3, concurrent.futures)
