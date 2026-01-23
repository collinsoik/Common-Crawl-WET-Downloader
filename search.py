#!/usr/bin/env python3
"""
Search interface for Common Crawl WET data.
Uses the metadata index to filter by language, then searches content.
"""

import duckdb
import os
import re
import gzip
from dataclasses import dataclass
from typing import List, Optional, Iterator, Tuple
from concurrent.futures import ProcessPoolExecutor, as_completed
import argparse

from parse_wet import parse_wet_file, WETRecord


DB_PATH = '/root/Common_Crawl/wet_index.duckdb'
WET_DIR = '/mnt/dev/common-crawl/CC-MAIN-2025-51/wet/'


@dataclass
class SearchResult:
    """A search result with metadata and matching snippet."""
    url: str
    language: str
    date: str
    file_name: str
    snippet: str
    match_count: int


def get_records_by_language(
    db_path: str,
    language: str,
    limit: int = None
) -> List[Tuple[str, str, str, str, int, int]]:
    """
    Query index for records matching a language.

    Args:
        db_path: Path to index database
        language: Language code (e.g., 'eng', 'zho') or pattern with %
        limit: Maximum records to return

    Returns:
        List of (url, language, date, file_name, record_offset, content_length) tuples
    """
    conn = duckdb.connect(db_path, read_only=True)

    params = []
    if '%' in language:
        # Pattern matching
        query = 'SELECT url, language, date, file_name, record_offset, content_length FROM records WHERE language LIKE ?'
        params = [language]
    else:
        # Exact match or contains
        query = 'SELECT url, language, date, file_name, record_offset, content_length FROM records WHERE language = ? OR language LIKE ?'
        params = [language, f'{language},%']

    if limit:
        query += ' LIMIT ?'
        params.append(limit)

    results = conn.execute(query, params).fetchall()
    conn.close()
    return results


def search_in_file(
    file_path: str,
    keyword: str,
    language_filter: Optional[str] = None,
    case_insensitive: bool = True,
    max_results: int = 100,
    context_chars: int = 150
) -> List[SearchResult]:
    """
    Search for keyword in a single WET file.

    Args:
        file_path: Path to WET file
        keyword: Keyword to search for
        language_filter: Optional language to filter by
        case_insensitive: Whether to ignore case
        max_results: Maximum results to return from this file
        context_chars: Characters of context around match

    Returns:
        List of SearchResult objects
    """
    results = []
    pattern = re.compile(
        re.escape(keyword),
        re.IGNORECASE if case_insensitive else 0
    )

    try:
        records = parse_wet_file(file_path, include_content=True)
    except (PermissionError, OSError) as e:
        # File might be locked by another process
        return results

    for record in records:
        # Apply language filter
        if language_filter:
            if language_filter not in (record.language or ''):
                continue

        # Search content
        matches = list(pattern.finditer(record.content))
        if matches:
            # Extract snippet around first match
            match = matches[0]
            start = max(0, match.start() - context_chars)
            end = min(len(record.content), match.end() + context_chars)
            snippet = record.content[start:end]

            # Clean up snippet
            snippet = snippet.replace('\n', ' ').strip()
            if start > 0:
                snippet = '...' + snippet
            if end < len(record.content):
                snippet = snippet + '...'

            results.append(SearchResult(
                url=record.url,
                language=record.language or 'unknown',
                date=record.date,
                file_name=os.path.basename(file_path),
                snippet=snippet,
                match_count=len(matches)
            ))

            if len(results) >= max_results:
                break

    return results


def search_file_wrapper(args) -> Tuple[str, List[SearchResult]]:
    """Wrapper for parallel search."""
    file_path, keyword, language, case_insensitive, max_results = args
    try:
        results = search_in_file(
            file_path, keyword, language, case_insensitive, max_results
        )
    except Exception:
        results = []
    return os.path.basename(file_path), results


def search_indexed(
    db_path: str,
    wet_dir: str,
    keyword: str,
    language: str,
    max_results: int = 100,
    case_insensitive: bool = True,
    workers: int = 4
) -> List[SearchResult]:
    """
    Search using the index to filter by language first.

    This is more efficient as it only scans files that have matching records.
    """
    conn = duckdb.connect(db_path, read_only=True)

    # Find files that have records in the target language
    if '%' in language:
        results = conn.execute('''
            SELECT DISTINCT file_name FROM records
            WHERE language LIKE ?
        ''', [language]).fetchall()
    else:
        results = conn.execute('''
            SELECT DISTINCT file_name FROM records
            WHERE language = ? OR language LIKE ?
        ''', [language, f'{language},%']).fetchall()

    files = [os.path.join(wet_dir, row[0]) for row in results]
    conn.close()

    print(f"Searching {len(files)} files containing {language} content...")

    all_results = []

    # Search files in parallel
    work_items = [
        (f, keyword, language, case_insensitive, max_results // len(files) + 1)
        for f in files
    ]

    with ProcessPoolExecutor(max_workers=workers) as executor:
        futures = {
            executor.submit(search_file_wrapper, item): item[0]
            for item in work_items
        }

        for future in as_completed(futures):
            file_name, results = future.result()
            all_results.extend(results)

            if len(all_results) >= max_results:
                break

    return all_results[:max_results]


def search_all_files(
    wet_dir: str,
    keyword: str,
    language: Optional[str] = None,
    max_results: int = 100,
    case_insensitive: bool = True,
    workers: int = 4,
    file_limit: int = None
) -> List[SearchResult]:
    """
    Search all WET files without using the index.
    Slower but works without pre-built index.
    """
    files = sorted([
        os.path.join(wet_dir, f)
        for f in os.listdir(wet_dir)
        if f.endswith('.warc.wet.gz')
    ])

    if file_limit:
        files = files[:file_limit]

    print(f"Searching {len(files)} files...")

    all_results = []
    results_per_file = max(1, max_results // len(files))

    work_items = [
        (f, keyword, language, case_insensitive, results_per_file)
        for f in files
    ]

    with ProcessPoolExecutor(max_workers=workers) as executor:
        futures = {
            executor.submit(search_file_wrapper, item): item[0]
            for item in work_items
        }

        completed = 0
        for future in as_completed(futures):
            completed += 1
            file_name, results = future.result()

            if results:
                print(f"  [{completed}/{len(files)}] {file_name}: {len(results)} matches")
                all_results.extend(results)

            if len(all_results) >= max_results:
                break

    return all_results[:max_results]


def print_results(results: List[SearchResult], verbose: bool = False):
    """Print search results."""
    print(f"\n{'='*80}")
    print(f"Found {len(results)} results")
    print('='*80)

    for i, r in enumerate(results, 1):
        print(f"\n[{i}] {r.url}")
        print(f"    Language: {r.language} | Date: {r.date} | Matches: {r.match_count}")
        if verbose:
            print(f"    File: {r.file_name}")
        print(f"    Snippet: {r.snippet}")


def interactive_mode(db_path: str, wet_dir: str):
    """Interactive search mode."""
    print("Common Crawl WET Search")
    print("=" * 40)
    print("Commands:")
    print("  search <keyword>       - Search all languages")
    print("  search <keyword> <lang> - Search specific language")
    print("  langs                   - Show available languages")
    print("  quit                    - Exit")
    print()

    while True:
        try:
            cmd = input(">>> ").strip()
        except (EOFError, KeyboardInterrupt):
            break

        if not cmd:
            continue

        parts = cmd.split()
        command = parts[0].lower()

        if command == 'quit' or command == 'exit':
            break

        elif command == 'langs':
            conn = duckdb.connect(db_path, read_only=True)
            results = conn.execute('''
                SELECT language, COUNT(*) as cnt FROM records
                GROUP BY language ORDER BY cnt DESC LIMIT 30
            ''').fetchall()
            print("\nTop 30 languages:")
            for lang, count in results:
                print(f"  {lang or 'unknown':20s}: {count:>10,}")
            conn.close()

        elif command == 'search':
            if len(parts) < 2:
                print("Usage: search <keyword> [language]")
                continue

            keyword = parts[1]
            language = parts[2] if len(parts) > 2 else None

            if language and os.path.exists(db_path):
                results = search_indexed(
                    db_path, wet_dir, keyword, language, max_results=20
                )
            else:
                results = search_all_files(
                    wet_dir, keyword, language, max_results=20, file_limit=10
                )

            print_results(results)

        else:
            print(f"Unknown command: {command}")


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Search Common Crawl WET files')
    parser.add_argument('keyword', nargs='?', help='Keyword to search for')
    parser.add_argument('--language', '-l', help='Filter by language (e.g., eng, zho)')
    parser.add_argument('--max-results', '-n', type=int, default=20,
                        help='Maximum results to return (default: 20)')
    parser.add_argument('--workers', '-w', type=int, default=4,
                        help='Number of parallel workers (default: 4)')
    parser.add_argument('--case-sensitive', '-c', action='store_true',
                        help='Case sensitive search')
    parser.add_argument('--no-index', action='store_true',
                        help='Search without using index')
    parser.add_argument('--file-limit', type=int,
                        help='Limit files to search (for testing)')
    parser.add_argument('--interactive', '-i', action='store_true',
                        help='Interactive mode')
    parser.add_argument('--db', type=str, default=DB_PATH,
                        help=f'Index database path (default: {DB_PATH})')
    parser.add_argument('--wet-dir', type=str, default=WET_DIR,
                        help=f'WET files directory (default: {WET_DIR})')

    args = parser.parse_args()

    if args.interactive:
        interactive_mode(args.db, args.wet_dir)
    elif args.keyword:
        if args.language and os.path.exists(args.db) and not args.no_index:
            results = search_indexed(
                args.db, args.wet_dir, args.keyword, args.language,
                max_results=args.max_results,
                case_insensitive=not args.case_sensitive,
                workers=args.workers
            )
        else:
            results = search_all_files(
                args.wet_dir, args.keyword, args.language,
                max_results=args.max_results,
                case_insensitive=not args.case_sensitive,
                workers=args.workers,
                file_limit=args.file_limit
            )
        print_results(results, verbose=True)
    else:
        parser.print_help()
