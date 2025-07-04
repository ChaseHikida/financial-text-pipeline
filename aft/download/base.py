import asyncio
import aiohttp
import aiofiles
import json
import logging
import multiprocessing as mp
from abc import ABC, abstractmethod
from pathlib import Path
from typing import Optional, dict, list, Any, TypeVar, Generic
from tqdm.asyncio import tqdm

# self.logger.info(f'Download complete! Downloaded: {self.downloaded_count}, Failed: {self.failed_count}')

T = TypeVar('T')  # Generic type for data items


class BaseDownloader(ABC, Generic[T]):
    """Base class for async downloaders with common functionality"""
    
    def __init__(
        self,
        data_path: str,
        metadata_path: str,
        headers: dict[str, str] | None = None,
        logger: logging.Logger | None = None,
        max_requests_per_second: int = 10,
        max_concurrent_downloads: int = 50,
        max_workers: int = 32
    ) -> None:
        # Set output paths
        self.data_path = data_path
        self.metadata_path = metadata_path
        
        # Set headers
        self.headers = headers or {}
        
        # Configure logger
        self.logger = logger or logging.getLogger(__name__)
        
        # Set concurrent downloads and workers
        self.max_requests_per_second = max_requests_per_second
        self.max_concurrent_downloads = max_concurrent_downloads
        self.max_workers = max_workers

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
    async def download_item(
        self,
        item: T,
        session: aiohttp.ClientSession,
        semaphore: asyncio.Semaphore
    ) -> Optional[T]:
        """Download a single item - must be implemented by subclasses"""
        pass
    
    async def download_batch(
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
    async def save_metadata(self, items: list[dict[str, str]]) -> None:
        """Save metadata to JSON file"""
        async with aiofiles.open(self.metadata_path, 'w') as f:
            await f.write(json.dumps(items, indent=2))
        
        self.logger.info(f'Saved metadata for {len(items)} items to {self.metadata_path}')

    # | Collection
    # |----------------------|
    @abstractmethod
    async def collect_items(self, **kwargs) -> list[T]:
        """Main collection method - must be implemented by subclasses"""
        pass