import argparse
import asyncio
import json
import sys
from pathlib import Path
from typing import List, Optional

from api_poller.poller import poll_urls


def load_urls(urls_arg: List[str], urls_file: Optional[Path]) -> List[str]:
    collected: List[str] = []
    if urls_file is not None:
        if not urls_file.exists():
            raise FileNotFoundError(f"URLs file not found: {urls_file}")
        for line in urls_file.read_text(encoding="utf-8").splitlines():
            cleaned = line.strip()
            if cleaned and not cleaned.startswith("#"):
                collected.append(cleaned)

    for raw_url in urls_arg:
        cleaned = raw_url.strip()
        if cleaned:
            collected.append(cleaned)

    if not collected:
        raise ValueError("Provide at least one URL or a --file containing URLs.")
    return collected


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="async-api-poller",
        description="Concurrent async API health poller with semaphore limits and backoff retries.",
    )
    parser.add_argument("urls", nargs="*", help="One or more URLs to check")
    parser.add_argument("--file", type=Path, default=None, help="Path to text file with one URL per line")
    parser.add_argument("--concurrency", type=int, default=5, help="Max concurrent requests (default: 5)")
    parser.add_argument("--timeout", type=float, default=3.0, help="Per-request timeout in seconds (default: 3.0)")
    parser.add_argument("--retries", type=int, default=2, help="Max retry attempts on transient errors (default: 2)")
    parser.add_argument("--json", action="store_true", help="Print full JSON report")
    return parser


def main(argv: Optional[List[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    try:
        urls = load_urls(args.urls, args.file)
        summary = asyncio.run(
            poll_urls(
                urls=urls,
                concurrency=args.concurrency,
                timeout_sec=args.timeout,
                max_retries=args.retries,
            )
        )
        if args.json:
            print(json.dumps(summary, indent=2))
        else:
            for item in summary["results"]:  # type: ignore[index]
                state = "OK" if item["ok"] else "FAIL"
                err_suffix = f" ({item['error']})" if item["error"] else ""
                print(
                    f"[{state}] status={item['status_code']} attempts={item['attempts']} "
                    f"latency={item['latency_ms']}ms url={item['url']}{err_suffix}"
                )
            print(
                f"Summary: {summary['healthy']}/{summary['total_urls']} healthy "
                f"(concurrency={summary['concurrency']})."
            )
        return 0 if summary["failed"] == 0 else 2
    except (FileNotFoundError, ValueError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
