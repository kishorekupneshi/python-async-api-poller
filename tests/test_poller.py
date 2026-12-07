import asyncio
import tempfile
import unittest
from pathlib import Path
from typing import Dict, Optional, Tuple

from api_poller.cli import main
from api_poller.poller import poll_urls


class TestAsyncApiPoller(unittest.TestCase):
    def test_retries_transient_503_then_succeeds(self) -> None:
        attempts_by_url: Dict[str, int] = {}

        async def flaky_fetcher(url: str, timeout_sec: float) -> Tuple[Optional[int], Optional[str]]:
            attempts_by_url[url] = attempts_by_url.get(url, 0) + 1
            if attempts_by_url[url] < 3:
                return 503, "HTTP 503"
            return 200, None

        async def noop_sleep(delay: float) -> None:
            return None

        summary = asyncio.run(
            poll_urls(
                urls=["https://example.test/health"],
                concurrency=2,
                max_retries=3,
                fetcher=flaky_fetcher,
                sleep_fn=noop_sleep,
            )
        )

        self.assertEqual(summary["healthy"], 1)
        self.assertEqual(summary["failed"], 0)
        self.assertEqual(summary["results"][0]["attempts"], 3)
        self.assertTrue(summary["results"][0]["ok"])

    def test_does_not_retry_404_client_error(self) -> None:
        calls = 0

        async def not_found_fetcher(url: str, timeout_sec: float) -> Tuple[Optional[int], Optional[str]]:
            nonlocal calls
            calls += 1
            return 404, "HTTP 404"

        async def noop_sleep(delay: float) -> None:
            return None

        summary = asyncio.run(
            poll_urls(
                urls=["https://example.test/missing"],
                concurrency=1,
                max_retries=3,
                fetcher=not_found_fetcher,
                sleep_fn=noop_sleep,
            )
        )

        self.assertEqual(calls, 1)
        self.assertEqual(summary["failed"], 1)
        self.assertFalse(summary["results"][0]["ok"])

    def test_cli_loads_urls_from_file_and_handles_missing_file(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            url_file = Path(tmp) / "urls.txt"
            url_file.write_text("# comment line\n\n", encoding="utf-8")
            exit_empty = main(["--file", str(url_file)])
            self.assertEqual(exit_empty, 1)

            exit_missing = main(["--file", str(Path(tmp) / "nope.txt")])
            self.assertEqual(exit_missing, 1)


if __name__ == "__main__":
    unittest.main()
