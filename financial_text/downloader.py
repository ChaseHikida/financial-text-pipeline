"""The download pipeline shared by every source.

A source discovers items and yields them as it goes. Workers download and store them at the
same time, so nothing waits for discovery to finish. That matters when discovery alone takes
hours, as it does for SEC filings.
"""

import asyncio
import json
import logging
from abc import ABC, abstractmethod
from collections.abc import AsyncIterator
from dataclasses import asdict, dataclass
from typing import ClassVar, Protocol

import aiohttp
from aiolimiter import AsyncLimiter
from tqdm import tqdm

logger = logging.getLogger(__name__)

RETRY_STATUSES = {429, 500, 502, 503, 504}
TIMEOUT = aiohttp.ClientTimeout(total=300, connect=30, sock_read=60)


class Storage(Protocol):
    """Somewhere to put downloaded files."""

    async def put(self, key: str, content: bytes) -> None: ...


@dataclass
class Summary:
    downloaded: int = 0
    failed: int = 0


class Source[T](ABC):
    """A collection of downloadable items.

    Subclasses say how to discover items, and where each one is and goes. ``T`` is a
    dataclass that holds an item's metadata.
    """

    name: ClassVar[str]
    requests_per_second: ClassVar[int]
    workers: ClassVar[int]

    @abstractmethod
    def discover(self, client: 'Client') -> AsyncIterator[T]:
        """Yield the items to download."""

    @abstractmethod
    def url(self, item: T) -> str:
        """Return the address to download an item from."""

    @abstractmethod
    def key(self, item: T) -> str:
        """Return the storage key to save an item under."""

    def validate(self, content: bytes) -> None:  # noqa: B027 (optional to override)
        """Raise ``ValueError`` if downloaded content is not usable."""


class Client:
    """HTTP client that respects a source's rate limit and retries transient failures."""

    def __init__(
        self,
        session: aiohttp.ClientSession,
        requests_per_second: int,
        attempts: int = 4,
        backoff: float = 1.0,
    ) -> None:
        self._session = session
        self._limiter = AsyncLimiter(requests_per_second, time_period=1)
        self._attempts = attempts
        self._backoff = backoff

    async def get(self, url: str) -> bytes:
        for attempt in range(1, self._attempts + 1):
            try:
                async with self._limiter, self._session.get(url) as response:
                    response.raise_for_status()
                    return await response.read()
            except (aiohttp.ClientError, TimeoutError) as error:
                status = getattr(error, 'status', None)
                permanent = status is not None and status not in RETRY_STATUSES
                if permanent or attempt == self._attempts:
                    raise
            await asyncio.sleep(self._backoff * 2 ** (attempt - 1))
        raise AssertionError('unreachable')

    async def get_json(self, url: str) -> dict:
        return json.loads(await self.get(url))


async def collect[T](
    source: Source[T],
    storage: Storage,
    user_agent: str,
    limit: int | None = None,
    progress: bool = True,
) -> Summary:
    """Download up to ``limit`` items from a source, then store their metadata as JSON."""
    # The bound keeps discovery from running far ahead of the downloads
    queue: asyncio.Queue[T] = asyncio.Queue(maxsize=source.workers * 100)
    summary = Summary()
    stored: list[dict] = []

    async def discover(client: Client) -> None:
        count = 0
        async for item in source.discover(client):
            if limit is not None and count >= limit:
                break
            await queue.put(item)
            count += 1

    async def work(client: Client, bar: tqdm) -> None:
        while True:
            item = await queue.get()
            try:
                content = await client.get(source.url(item))
                source.validate(content)
                await storage.put(source.key(item), content)
            except Exception as error:
                summary.failed += 1
                logger.warning('Skipped %s: %r', source.url(item), error)
            else:
                summary.downloaded += 1
                stored.append(asdict(item))
                bar.update()
            finally:
                queue.task_done()

    connector = aiohttp.TCPConnector(limit=source.workers)
    async with aiohttp.ClientSession(
        connector=connector, timeout=TIMEOUT, headers={'User-Agent': user_agent}
    ) as session:
        client = Client(session, source.requests_per_second)
        with tqdm(desc=source.name, unit='item', disable=not progress) as bar:
            workers = [asyncio.create_task(work(client, bar)) for _ in range(source.workers)]
            try:
                await discover(client)
                await queue.join()
            finally:
                for worker in workers:
                    worker.cancel()
                await asyncio.gather(*workers, return_exceptions=True)
                # Also reached after an interruption, so finished downloads stay usable
                metadata = json.dumps(stored, indent=2).encode()
                await storage.put(f'{source.name}/metadata.json', metadata)

    return summary
