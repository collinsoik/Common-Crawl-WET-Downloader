#!/usr/bin/env python3
"""
WET file parser for Common Crawl data.
Parses WARC/WET format and extracts records with metadata.
"""

import gzip
from dataclasses import dataclass
from typing import Iterator, Optional
import os


@dataclass
class WETRecord:
    """Represents a single WET record."""
    url: str
    date: str
    language: Optional[str]
    content_length: int
    content: str
    record_offset: int  # Byte offset in uncompressed stream where record starts


def parse_wet_file(filepath: str, include_content: bool = True) -> Iterator[WETRecord]:
    """
    Parse a WET file and yield records.

    Args:
        filepath: Path to .warc.wet.gz file
        include_content: If False, skip reading content (faster for indexing)

    Yields:
        WETRecord objects
    """
    record_num = 0  # Use record number instead of byte offset (gzip tell() is unreliable)
    with gzip.open(filepath, 'rt', encoding='utf-8', errors='replace') as f:
        while True:
            record = _parse_next_record(f, include_content, record_num)
            if record is None:
                break
            # Skip warcinfo records, only yield conversion records
            if record.url:
                yield record
                record_num += 1


def _parse_next_record(f, include_content: bool, record_num: int = 0) -> Optional[WETRecord]:
    """Parse the next WARC record from the file."""
    # Use record number as offset (gzip tell() is unreliable for large files)
    record_offset = record_num

    # Find start of record
    line = f.readline()
    if not line:
        return None

    # Skip blank lines between records
    while line and line.strip() == '':
        line = f.readline()

    if not line:
        return None

    # Should be "WARC/1.0"
    if not line.startswith('WARC/'):
        # Try to recover by finding next WARC header
        while line and not line.startswith('WARC/'):
            line = f.readline()
        if not line:
            return None

    # Parse headers
    headers = {}
    while True:
        line = f.readline()
        if not line or line.strip() == '':
            break
        if ':' in line:
            key, value = line.split(':', 1)
            headers[key.strip()] = value.strip()

    # Extract metadata
    warc_type = headers.get('WARC-Type', '')
    url = headers.get('WARC-Target-URI', '')
    date = headers.get('WARC-Date', '')
    language = headers.get('WARC-Identified-Content-Language')

    # Parse content_length safely, capping at reasonable max (1GB)
    try:
        content_length = min(int(headers.get('Content-Length', 0)), 1_000_000_000)
    except (ValueError, TypeError):
        content_length = 0

    # Read content
    content = ''
    if content_length > 0:
        if include_content:
            content = f.read(content_length)
        else:
            # Skip content by reading and discarding
            f.read(content_length)

    return WETRecord(
        url=url,
        date=date,
        language=language,
        content_length=content_length,
        content=content if include_content else '',
        record_offset=record_offset
    )


def parse_wet_record_at_offset(filepath: str, offset: int, content_length: int) -> Optional[WETRecord]:
    """
    Read a single record from a specific offset.
    Used for retrieving records found via index.

    Note: For gzip files, we need to decompress from start.
    This function streams through to find the record.
    """
    with gzip.open(filepath, 'rt', encoding='utf-8', errors='replace') as f:
        # Skip to approximate position by reading
        # Since gzip doesn't support seeking, we parse records until we find one near our offset
        for record in parse_wet_file(filepath, include_content=True):
            if record.record_offset >= offset:
                return record
    return None


if __name__ == '__main__':
    import sys

    # Test on a sample file
    wet_dir = '/mnt/dev/common-crawl/CC-MAIN-2025-51/wet/'

    # Get first file
    files = sorted([f for f in os.listdir(wet_dir) if f.endswith('.warc.wet.gz')])
    if not files:
        print("No WET files found")
        sys.exit(1)

    test_file = os.path.join(wet_dir, files[0])
    print(f"Parsing: {test_file}\n")

    # Parse and show sample records
    language_counts = {}
    record_count = 0
    sample_records = []

    for record in parse_wet_file(test_file):
        record_count += 1
        lang = record.language or 'unknown'
        language_counts[lang] = language_counts.get(lang, 0) + 1

        # Collect first 5 records as samples
        if len(sample_records) < 5:
            sample_records.append(record)

        # Only parse first 1000 records for quick test
        if record_count >= 1000:
            break

    print(f"Parsed {record_count} records\n")

    print("Sample records:")
    print("=" * 80)
    for i, rec in enumerate(sample_records, 1):
        print(f"\nRecord {i}:")
        print(f"  URL: {rec.url}")
        print(f"  Date: {rec.date}")
        print(f"  Language: {rec.language}")
        print(f"  Content Length: {rec.content_length}")
        print(f"  Content Preview: {rec.content[:200]}..." if len(rec.content) > 200 else f"  Content: {rec.content}")

    print("\n" + "=" * 80)
    print("\nLanguage distribution (first 1000 records):")
    for lang, count in sorted(language_counts.items(), key=lambda x: -x[1])[:20]:
        print(f"  {lang}: {count}")
