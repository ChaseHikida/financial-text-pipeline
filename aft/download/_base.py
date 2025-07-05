import asyncio
import aiohttp
import json
import logging
import time
import boto3

from abc import ABC, abstractmethod
from aiolimiter import AsyncLimiter
from tqdm.asyncio import tqdm
from functools import partial
from typing import TypeVar, Generic


T = TypeVar('T')


class BaseDownloader(ABC, Generic[T]):
    """Async downloader for SEC EDGAR filings with rate limiting and S3 storage"""
    
    def __init__(
        self,
        logger: logging.Logger,
        headers: dict[str, str],
        item_path: str,
        metadata_path: str,
        s3_bucket: str,
        s3_access_key: str,
        s3_secret_access_key: str,
        max_requests_per_second: int = 10,
        max_concurrent_downloads: int = 10,
        max_workers: int | None = None
    ) -> None:
        # Configure the logger
        self.logger = logger

        # Set request headers
        self.headers = headers

        # Set output paths
        self.item_path = item_path
        self.metadata_path = metadata_path 

        # Set S3 configuration
        self.s3_bucket = s3_bucket
        self.s3_access_key = s3_access_key
        self.s3_secret_access_key = s3_secret_access_key

        # Initialize S3 client
        self.s3_client = boto3.client('s3', aws_access_key_id=self.s3_access_key, aws_secret_access_key=self.s3_secret_access_key)
        
        # Set concurrent downloads and workers
        self.max_requests_per_second = max_requests_per_second
        self.max_concurrent_downloads = max_concurrent_downloads
        self.max_workers = max_workers
        
        # Initialize rate limiter
        self.rate_limiter = AsyncLimiter(self.max_requests_per_second, 1)

        # Progress tracking
        self.downloaded_count = 0
        self.failed_count = 0

    # | Session
    # |----------------------|
    def create_session(
        self,
        total_timeout: int = 300,
        connect_timeout: int = 30,
        read_timeout: int = 60
    ) -> aiohttp.ClientSession:
        """Create an aiohttp session with standard configuration"""
        connector = aiohttp.TCPConnector(
            limit=self.max_concurrent_downloads * 2,
            limit_per_host=self.max_concurrent_downloads,
            ttl_dns_cache=3600,
            use_dns_cache=True,
            keepalive_timeout=120,
            force_close=False
        )
        timeout = aiohttp.ClientTimeout(
            total=total_timeout,
            connect=connect_timeout,
            sock_read=read_timeout
        )
        session = aiohttp.ClientSession(
            connector=connector,
            timeout=timeout,
            headers=self.headers
        )
        return session

    # | Download
    # |----------------------|
    @abstractmethod
    def get_item_url(self, item: T) -> str:
        """Get the download URL for an item - must be implemented by subclasses"""
        pass

    @abstractmethod
    def get_item_path(self, item: T) -> str:
        """Get the file path for an item - must be implemented by subclasses"""
        pass

    @abstractmethod
    async def get_items(self, session: aiohttp.ClientSession, *args, **kwargs) -> list[T]:
        """Get a list of items to download - must be implemented by subclasses"""
        pass

    async def download_content(self, path: str, content: str) -> None:
        loop = asyncio.get_event_loop()
        func = partial(self.s3_client.put_object, Bucket=self.s3_bucket, Key=path, Body=content)
        await loop.run_in_executor(executor=None, func=func)

    @abstractmethod
    async def download_item(
        self,
        item: T,
        session: aiohttp.ClientSession,
        semaphore: asyncio.Semaphore
    ) -> T | None:
        """Download a single item - must be implemented by subclasses"""
        pass

    async def download_items(
        self,
        items: list[T],
        desc: str = 'Downloading items'
    ) -> list[T]:
        """Download a batch of items concurrently"""
        session = self.create_session()
        semaphore = asyncio.Semaphore(self.max_concurrent_downloads)
        
        async with session:
            # Create download tasks
            tasks = []
            for item in items:
                task = self.download_item(item, session, semaphore)
                tasks.append(task)
            
            # Execute downloads with progress bar
            downloaded_items = await tqdm.gather(
                *tasks,
                desc=desc,
                total=len(tasks),
                unit='item'
            )
            
            # Filter out failed downloads
            downloaded_items = [item for item in downloaded_items if item]
            return downloaded_items

    # | Metadata
    # |----------------------|
    async def save_metadata(self, items: list[T]) -> None:
        """Save metadata to JSON file"""
        try:
            items = [item.__dict__ for item in items]
            content = json.dumps(items, indent=2).encode('utf-8')
            
            # Upload content to S3
            await self.download_content(self.metadata_path, content)
            self.logger.info(f'Saved metadata for {len(items)} items to {self.metadata_path}')

        except Exception as e:
            self.logger.error(f'Error saving metadata to S3: {e}')

    # | Collection
    # |----------------------|
    async def collect_items(self, **kwargs) -> None:
        """Main collection method"""
        start_time = time.time()
        self.logger.info('Starting item collection...')

        # Create session
        session = self.create_session()

        # Collect items
        items = await self.get_items(session=session, **kwargs)
        self.logger.info(f'Found {len(items)} items to download')

        # Download filings and upload to S3
        downloaded_items = await self.download_items(items)

        # Save metadata to S3
        await self.save_metadata(downloaded_items)
        self.logger.info(f'Saved metadata for {len(downloaded_items)} items to {self.metadata_path}')

        # Log download summary
        end_time = time.time()
        elapsed = end_time - start_time

        self.logger.info(f'Download complete! Downloaded: {self.downloaded_count}, Failed: {self.failed_count}')
        self.logger.info(f'Completed in {elapsed:.2f} seconds!')
        self.logger.info(f'Successfully downloaded {len(items)} items.')
        self.logger.info(f'Average rate: {len(items) / elapsed:.2f} items/sec')

        # Close session
        await session.close()