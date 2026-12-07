# Python Async API Poller

Asynchronous API health and endpoint poller built with Python's standard library (`asyncio`), bounded concurrency via `asyncio.Semaphore`, exponential backoff with jitter, and `unittest`.

## What This Project Covers

- **Bounded Concurrency:** Limiting in-flight requests with `asyncio.Semaphore` so large endpoint lists do not overwhelm local sockets or target services.
- **Retry & Backoff Discipline:** Retrying transient errors (`5xx`, `429`, network/timeout) with exponential backoff and jitter while failing fast on non-retryable `4xx` responses.
- **Testable Async Design:** Injecting async fetch and sleep callables so retry and failure paths run deterministically in unit tests.

## Commands

```bash
python -m api_poller.cli [https://httpbin.org/get](https://httpbin.org/get) --concurrency 4 --retries 2
python -m api_poller.cli --file urls.txt --json