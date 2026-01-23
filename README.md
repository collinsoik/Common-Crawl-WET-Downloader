# Common Crawl WET Parser & Search

Tools for downloading, indexing, and searching Common Crawl WET files from **CC-MAIN-2025-51** (December 2025 crawl).

## Current Status

| Component | Status |
|-----------|--------|
| Download | Complete (~100k files, 6.5TB) |
| WET Parser | Complete |
| Metadata Index | In Progress (~10.8M records indexed) |
| Keyword Search | Complete |
| Full-Text Search (FTS5) | Not Started |

### Index Progress

- **~10.8 million records** indexed from **~1,239 files**
- Index is resumable - run `build_index.py` to continue
- Database: DuckDB (`wet_index.duckdb`)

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
| `build_index.py` | DuckDB metadata index builder |
| `search.py` | Search interface (CLI and interactive) |

## Quick Start

### 1. Build the Index

```bash
# Build index with parallel workers (resumable)
python3 build_index.py --workers 12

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

---

## Performance & Bottleneck Analysis

### Throughput Benchmarks (NFS Storage)

| Workers | Records/sec | Files/min | Stability |
|---------|-------------|-----------|-----------|
| 8       | ~385-390    | ~2.0      | Excellent |
| 12      | ~360-365    | ~2.2      | Excellent |
| 16      | ~430-450    | ~2.5      | Some NFS errors |

**Recommended: 8-12 workers for NFS-mounted storage**

### File Statistics

- Each WET file: ~75MB compressed, ~500MB+ uncompressed
- Records per file: ~10,000
- Total files in CC-MAIN-2025-51: ~100,000
- Estimated total records: ~1 billion

### Estimated Indexing Time

| Storage Type | Workers | Files/hour | Total Time (100k files) |
|--------------|---------|------------|-------------------------|
| NFS (1Gbps)  | 12      | ~130       | ~32 days                |
| Local SSD    | 16      | ~300+      | ~14 days                |

### Primary Bottleneck: NFS I/O Throughput

The main performance limitation is **NFS read throughput**, not CPU or memory. Each worker reads and decompresses a 75MB gzip file over NFS, which takes 25-30 seconds per file.

**Evidence:**
- Increasing workers beyond 12 provides diminishing returns
- CPU utilization stays under 50% even with 16 workers
- Adding more workers increases NFS contention and causes permission errors

**Mitigation:**
- Use 8-12 workers for optimal throughput without errors
- Consider local SSD storage for significantly faster indexing (~2-3x improvement)

### Secondary Bottleneck: Gzip Decompression

Python's gzip module is single-threaded per file. Each 75MB compressed file expands to 500MB+ of text data.

**Mitigation:**
- Parallelism across files compensates for single-threaded decompression
- ProcessPoolExecutor used to bypass Python GIL

### Tertiary Bottleneck: DuckDB Write Serialization

Database writes are serialized through the main process to avoid lock contention.

**Mitigation:**
- Batch inserts with `executemany()` for efficiency
- ~10,000 records inserted per batch (one file's worth)

---

## Bug Fixes Applied

### 1. Gzip `tell()` Overflow (Critical)

**Problem:** Python's `gzip.GzipFile.tell()` returns unreliable values for large files, sometimes returning values like `3.4e+38` which overflow INT64.

**Solution:** Use sequential record numbering instead of byte offsets:
```python
# Before (broken for large files)
record_offset = f.tell()  # Returns garbage like 3.4e+38

# After (fixed)
record_offset = record_num  # Simple sequential counter
```

### 2. DuckDB API Compatibility

**Problem:** DuckDB 1.4+ removed the `appender` API used for fast inserts.

**Solution:** Use `executemany()` for batch inserts:
```python
# Before (broken in DuckDB 1.4+)
appender = conn.appender('records')

# After (compatible)
conn.executemany('INSERT INTO records VALUES (?, ?, ?, ?, ?, ?)', records)
```

### 3. DuckDB Upsert Syntax

**Problem:** DuckDB doesn't support SQLite's `INSERT OR REPLACE` syntax.

**Solution:** Use standard SQL `ON CONFLICT` clause:
```python
# Before (SQLite syntax)
INSERT OR REPLACE INTO indexed_files ...

# After (DuckDB compatible)
INSERT INTO indexed_files ... ON CONFLICT (file_name) DO UPDATE SET ...
```

---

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
│   build_index.py    │  ──▶  DuckDB Index (metadata only)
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

## Index Schema (DuckDB)

```sql
CREATE TABLE records (
    id INTEGER PRIMARY KEY,
    url VARCHAR NOT NULL,
    language VARCHAR,
    date VARCHAR,
    file_name VARCHAR NOT NULL,
    record_offset BIGINT NOT NULL,
    content_length BIGINT NOT NULL
);

CREATE INDEX idx_language ON records(language);
CREATE INDEX idx_file_name ON records(file_name);
CREATE INDEX idx_content_length ON records(content_length);

CREATE TABLE indexed_files (
    file_name VARCHAR PRIMARY KEY,
    record_count INTEGER,
    indexed_at TIMESTAMP
);
```

## Monitoring

```bash
# View live indexing progress
tail -f index_build.log

# Check statistics (when indexer not running)
python3 build_index.py --stats

# Count downloaded files
ls /mnt/dev/common-crawl/CC-MAIN-2025-51/wet/*.wet.gz | wc -l

# Check disk usage
du -sh /mnt/dev/common-crawl/CC-MAIN-2025-51/wet/
```

## Known Issues

1. **Permission errors during indexing**: Files may be locked by concurrent NFS access. The indexer skips these and can be re-run.

2. **No random access in gzip**: Can't seek directly to record offsets, so search streams through files sequentially.

3. **DuckDB lock contention**: Only one process can write to the database at a time. Stats command fails while indexer is running.

## Future Work

- [ ] Complete full dataset indexing
- [ ] Add FTS5 full-text search for faster keyword matching
- [ ] URL pattern filtering
- [ ] Export to CSV/JSON
- [ ] Web interface

## Requirements

- Python 3.10+
- DuckDB 1.0+
- 8GB+ RAM recommended
- Fast network connection for NFS storage
