import asyncio
import random
import time
from dataclasses import asdict, dataclass
from typing import Awaitable, Callable, Dict, List, Optional, Tuple
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


@dataclass
class PollResult:
    url: str
    ok: bool
    status_code: Optional[int]
    attempts: int
    latency_ms: float
    error: Optional[str] = None


# Fetch a single URL in a worker thread so blocking urllib calls do not stall the event loop
def _blocking_http_get(url: str, timeout_sec: float) -> Tuple[Optional[int], Optional[str]]:
    request = Request(url, headers={"User-Agent": "python-async-api-poller/1.0"})
    try:
        with urlopen(request, timeout=timeout_sec) as response:
            code = getattr(response, "status", None)
            if code is None:
                code = response.getcode()
            return int(code), None
    except HTTPError as exc:
        return int(exc.code), f"HTTP {exc.code}"
    except URLError as exc:
        return None, f"Network error: {exc.reason}"
    except TimeoutError:
        return None, "Request timed out"


# Compute backoff delay with jitter so retrying workers do not all hit a recovering server at once
def compute_backoff_delay(attempt: int, base_delay: float, max_delay: float = 10.0) -> float:
    exponential = min(max_delay, base_delay * (2 ** max(0, attempt - 1)))
    jitter = random.uniform(0.0, exponential * 0.25)
    return round(exponential + jitter, 4)


async def poll_single_url(
    url: str,
    semaphore: asyncio.Semaphore,
    fetcher: Callable[[str, float], Awaitable[Tuple[Optional[int], Optional[str]]]],
    timeout_sec: float = 3.0,
    max_retries: int = 2,
    base_backoff_sec: float = 0.2,
    sleep_fn: Callable[[float], Awaitable[None]] = asyncio.sleep,
) -> PollResult:
    start_time = time.perf_counter()
    last_status: Optional[int] = None
    last_error: Optional[str] = None

    # Hold the semaphore only during an active attempt so sleeping workers do not block concurrency slots
    for attempt in range(1, max_retries + 2):
        async with semaphore:
            status_code, error = await fetcher(url, timeout_sec)

        last_status = status_code
        last_error = error

        is_success = error is None and status_code is not None and 200 <= status_code < 400
        if is_success:
            elapsed_ms = round((time.perf_counter() - start_time) * 1000, 2)
            return PollResult(
                url=url,
                ok=True,
                status_code=status_code,
                attempts=attempt,
                latency_ms=elapsed_ms,
                error=None,
            )

        # Do not retry client errors (4xx except 429 Too Many Requests)
        is_non_retryable_4xx = status_code is not None and 400 <= status_code < 500 and status_code != 429
        if is_non_retryable_4xx or attempt > max_retries:
            break

        delay = compute_backoff_delay(attempt, base_backoff_sec)
        await sleep_fn(delay)

    elapsed_ms = round((time.perf_counter() - start_time) * 1000, 2)
    return PollResult(
        url=url,
        ok=False,
        status_code=last_status,
        attempts=min(attempt, max_retries + 1),
        latency_ms=elapsed_ms,
        error=last_error or "Unknown error",
    )


async def default_async_fetcher(url: str, timeout_sec: float) -> Tuple[Optional[int], Optional[str]]:
    return await asyncio.to_thread(_blocking_http_get, url, timeout_sec)


async def poll_urls(
    urls: List[str],
    concurrency: int = 5,
    timeout_sec: float = 3.0,
    max_retries: int = 2,
    base_backoff_sec: float = 0.2,
    fetcher: Optional[Callable[[str, float], Awaitable[Tuple[Optional[int], Optional[str]]]]] = None,
    sleep_fn: Callable[[float], Awaitable[None]] = asyncio.sleep,
) -> Dict[str, object]:
    if concurrency < 1:
        raise ValueError("Concurrency must be at least 1.")

    active_fetcher = fetcher or default_async_fetcher
    semaphore = asyncio.Semaphore(concurrency)

    tasks = [
        asyncio.create_task(
            poll_single_url(
                url=url,
                semaphore=semaphore,
                fetcher=active_fetcher,
                timeout_sec=timeout_sec,
                max_retries=max_retries,
                base_backoff_sec=base_backoff_sec,
                sleep_fn=sleep_fn,
            )
        )
        for url in urls
    ]

    results = await asyncio.gather(*tasks)
    healthy_count = sum(1 for r in results if r.ok)
    failed_count = len(results) - healthy_count

    return {
        "total_urls": len(results),
        "healthy": healthy_count,
        "failed": failed_count,
        "concurrency": concurrency,
        "results": [asdict(r) for r in results],
    }
