# import asyncio
# import aiohttp
# import logging
# from dataclasses import dataclass
# from typing import Optional
# from tqdm.asyncio import tqdm

# from aft.utils import ColoredFormatter
# from aft.download._base import BaseDownloader


# @dataclass
# class Work:
#     """Dataclass representing an OpenAlex work"""
#     id: str
#     work_id: str
#     title: str
#     doi: Optional[str]
#     publication_year: Optional[int]
#     pdf_url: str
#     primary_topic: Optional[str]
#     open_access: bool


# class OpenAlexDownloader(BaseDownloader[Work]):
#     """Async downloader for OpenAlex works with PDFs"""
    
#     def __init__(
#         self,
#         *args,
#         works_url: str,
#         filter_params: str,
#         min_pdf_size: int = 100000,
#         **kwargs,
#     ) -> None:
#         super().__init__(*args, **kwargs)
        
#         # OpenAlex-specific configuration
#         self.works_url = works_url
#         self.filter_params = filter_params
#         self.min_pdf_size = min_pdf_size

#     # | Helpers
#     # |----------------------|
#     def build_works_url(self, cursor: str = '*') -> str:
#         """Build OpenAlex API URL with filters and pagination"""
#         return f'{self.works_url}?{self.filter_params}&cursor={cursor}'

#     async def fetch_works_page(
#         self, 
#         cursor: str, 
#         session: aiohttp.ClientSession
#     ) -> tuple[list[Work], Optional[str]]:
#         """Fetch a single page of works from OpenAlex API"""
#         url = self.build_works_url(cursor)
        
#         try:
#             async with self.rate_limiter:
#                 async with session.get(url) as response:
#                     if response.status == 200:
#                         data = await response.json()
                        
#                         # Parse works
#                         works = []
#                         for work_data in data.get('results', []):
#                             work = self.parse_work(work_data)
#                             if work:
#                                 works.append(work)
                        
#                         # Get next cursor
#                         next_cursor = data.get('meta', {}).get('next_cursor')
                        
#                         return works, next_cursor
#                     else:
#                         raise Exception(f'Failed to fetch works: HTTP {response.status}')
                        
#         except Exception as e:
#             self.logger.error(f'Error fetching works page: {e}')
#             return [], None

#     def parse_work(self, data: dict) -> Optional[Work]:
#         """Parse work data from API response"""
#         location = data.get('best_oa_location', {})
#         pdf_url = location.get('pdf_url')
        
#         if not pdf_url:
#             return None
        
#         # Extract work ID without URL prefix
#         work_id = data['id'].split('/')[-1]
        
#         # Get primary topic
#         primary_topic = None
#         if data.get('primary_topic'):
#             primary_topic = data['primary_topic'].get('display_name')
        
#         return Work(
#             id=data['id'],
#             work_id=work_id,
#             title=data.get('title', 'Untitled'),
#             doi=data.get('doi'),
#             publication_year=data.get('publication_year'),
#             pdf_url=pdf_url,
#             primary_topic=primary_topic,
#             open_access=data.get('open_access', {}).get('is_oa', False)
#         )

#     # | Implementations
#     # |----------------------|
#     def get_item_url(self, item: Work) -> str:
#         """Get the PDF URL for a work"""
#         return item.pdf_url

#     def get_item_path(self, item: Work) -> str:
#         """Generate S3 path for work PDF"""
#         return self.item_path.format(work_id=item.work_id)

#     async def get_items(
#         self, 
#         session: aiohttp.ClientSession, 
#         max_works: int = None
#     ) -> list[Work]:
#         """Get all works from OpenAlex API"""
#         works = []
#         cursor = '*'
#         page_count = 0
        
#         # Progress tracking
#         progress = tqdm(desc='Fetching works from OpenAlex', total=max_works, unit='work')
        
#         while True:
#             # Fetch next page
#             page_works, next_cursor = await self.fetch_works_page(cursor, session)
            
#             if not page_works:
#                 break
            
#             # Add works to collection
#             works.extend(page_works)
#             progress.update(len(page_works))
#             page_count += 1
            
#             # Check if we've reached the limit
#             if max_works and len(works) >= max_works:
#                 works = works[:max_works]
#                 break
            
#             # Check for next page
#             if not next_cursor:
#                 break

#             cursor = next_cursor
        
#         progress.close()
#         self.logger.info(f'Found {len(works)} works with PDFs')
#         return works

#     async def download_item(
#         self,
#         item: Work,
#         session: aiohttp.ClientSession,
#         semaphore: asyncio.Semaphore
#     ) -> Optional[Work]:
#         """Download a single PDF with validation and upload to S3"""
#         async with semaphore:
#             url = self.get_item_url(item)
#             path = self.get_item_path(item)
            
#             try:
#                 async with self.rate_limiter:
#                     async with session.get(url) as response:
#                         if response.status == 200:
#                             content = await response.read()
                            
#                             # Validate PDF
#                             if not content.startswith(b'%PDF'):
#                                 raise Exception('Downloaded content is not a valid PDF')
                            
#                             # Check minimum size
#                             if len(content) < self.min_pdf_size:
#                                 raise Exception(f'PDF too small: {len(content)} bytes')
                            
#                             # Upload to S3 using parent method
#                             await self.download_content(path, content)
                            
#                             self.downloaded_count += 1
#                             return item
#                         else:
#                             raise Exception(f'Failed to download PDF: HTTP {response.status}')
            
#             except Exception as e:
#                 self.logger.error(f'Error downloading {item.work_id}: {e}')
#                 self.failed_count += 1
#                 return None

#     # | Overrides
#     # |----------------------|
#     async def collect_items(self, max_works: int = None) -> None:
#         """Main collection method for OpenAlex works"""
#         await super().collect_items(max_works=max_works)


# async def main():
    
#     # | Logging
#     # |----------------------|
#     handler = logging.StreamHandler()
#     handler.setFormatter(ColoredFormatter())
#     logger = logging.getLogger(__name__)
#     logger.addHandler(handler)
#     logger.setLevel(logging.INFO)
    
#     # | Downloading
#     # |----------------------|
#     downloader = OpenAlexDownloader(
#         logger=logger,
#         headers={
#             'User-Agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
#             'Accept': 'application/pdf,application/octet-stream,*/*;q=0.9',
#             'Accept-Language': 'en-US,en;q=0.9',
#             'DNT': '1',
#             'Connection': 'keep-alive',
#             'Upgrade-Insecure-Requests': '1',
#             'Sec-Fetch-Dest': 'document',
#             'Sec-Fetch-Mode': 'navigate',
#             'Sec-Fetch-Site': 'same-origin',
#             'Sec-Fetch-User': '?1',
#             'Cache-Control': 'max-age=0',
#             'sec-ch-ua': '"Not_A Brand";v="8", "Chromium";v="120", "Google Chrome";v="120"',
#             'sec-ch-ua-mobile': '?0',
#             'sec-ch-ua-platform': '"macOS"'
#         },
#         works_url='https://api.openalex.org/works',
#         filter_params='filter=primary_topic.field.id:20,language:en&per_page=300',
#         item_path='openalex_works/works/{work_id}.pdf',
#         metadata_path='openalex_works/metadata.json',
#         s3_bucket='your-bucket',
#         s3_access_key='REMOVED_KEY_ID',
#         s3_secret_access_key='REMOVED_SECRET',
#         min_pdf_size=100000,  # 100KB minimum
#         max_requests_per_second=10,
#         max_concurrent_downloads=300,
#         max_workers=None,
#     )
    
#     await downloader.collect_items(max_works=500_000)


# if __name__ == '__main__':
#     asyncio.run(main())






import asyncio
import aiohttp
import logging
from dataclasses import dataclass
from typing import Optional
from tqdm.asyncio import tqdm

from aft.utils import ColoredFormatter
from aft.download._base import BaseDownloader


@dataclass
class Work:
    """Dataclass representing an OpenAlex work"""
    id: str
    work_id: str
    title: str
    doi: Optional[str]
    publication_year: Optional[int]
    pdf_url: str
    primary_topic: Optional[str]
    open_access: bool


class OpenAlexDownloader(BaseDownloader[Work]):
    """Async downloader for OpenAlex works with PDFs"""
    
    def __init__(
        self,
        *args,
        works_url: str,
        filter_params: str,
        min_pdf_size: int = 100000,
        **kwargs,
    ) -> None:
        super().__init__(*args, **kwargs)
        
        # OpenAlex-specific configuration
        self.works_url = works_url
        self.filter_params = filter_params
        self.min_pdf_size = min_pdf_size

    # | Helpers
    # |----------------------|
    def build_works_url(self, cursor: str = '*') -> str:
        """Build OpenAlex API URL with filters and pagination"""
        return f'{self.works_url}?{self.filter_params}&cursor={cursor}'

    async def fetch_works_page(
        self, 
        cursor: str, 
        session: aiohttp.ClientSession
    ) -> tuple[list[Work], Optional[str]]:
        """Fetch a single page of works from OpenAlex API"""
        url = self.build_works_url(cursor)
        
        try:
            async with self.rate_limiter:
                async with session.get(url) as response:
                    if response.status == 200:
                        try:
                            data = await response.json()
                        except Exception as json_error:
                            self.logger.error(f'Failed to parse JSON response: {json_error}')
                            return [], None
                        
                        # Validate response structure
                        if not isinstance(data, dict):
                            self.logger.error(f'Unexpected response type: {type(data)}')
                            return [], None
                        
                        # Parse works
                        works = []
                        results = data.get('results', [])
                        if results is None:
                            self.logger.warning('No results field in API response')
                            return [], None
                            
                        for work_data in results:
                            if isinstance(work_data, dict):
                                work = self.parse_work(work_data)
                                if work:
                                    works.append(work)
                        
                        # Get next cursor
                        meta = data.get('meta', {})
                        if meta is None:
                            self.logger.warning('No meta field in API response')
                            return works, None
                            
                        next_cursor = meta.get('next_cursor')
                        
                        # Log progress info
                        if 'count' in meta:
                            self.logger.debug(f'API reports total count: {meta["count"]}')
                        
                        return works, next_cursor
                    else:
                        error_text = await response.text()
                        self.logger.error(f'Failed to fetch works: HTTP {response.status}, Response: {error_text[:200]}')
                        return [], None
                        
        except aiohttp.ClientError as e:
            self.logger.error(f'Network error fetching works page: {e}')
            return [], None
        except Exception as e:
            self.logger.error(f'Unexpected error fetching works page: {e}')
            return [], None

    def parse_work(self, data: dict) -> Optional[Work]:
        """Parse work data from API response"""
        try:
            # Check for required fields
            if not data.get('id'):
                self.logger.debug('Work missing ID, skipping')
                return None
                
            location = data.get('best_oa_location') or {}
            pdf_url = location.get('pdf_url')
            
            if not pdf_url:
                return None
            
            # Extract work ID without URL prefix
            work_id = data['id'].split('/')[-1]
            
            # Get primary topic
            primary_topic = None
            if data.get('primary_topic') and isinstance(data['primary_topic'], dict):
                primary_topic = data['primary_topic'].get('display_name')
            
            # Get open access status
            open_access = False
            if data.get('open_access') and isinstance(data['open_access'], dict):
                open_access = data['open_access'].get('is_oa', False)
            
            return Work(
                id=data['id'],
                work_id=work_id,
                title=data.get('title') or 'Untitled',
                doi=data.get('doi'),
                publication_year=data.get('publication_year'),
                pdf_url=pdf_url,
                primary_topic=primary_topic,
                open_access=open_access
            )
        except Exception as e:
            self.logger.debug(f'Error parsing work: {e}')
            return None

    # | Implementations
    # |----------------------|
    def get_item_url(self, item: Work) -> str:
        """Get the PDF URL for a work"""
        return item.pdf_url

    def get_item_path(self, item: Work) -> str:
        """Generate S3 path for work PDF"""
        return self.item_path.format(work_id=item.work_id)

    async def get_items(
        self, 
        session: aiohttp.ClientSession, 
        max_works: int = None
    ) -> list[Work]:
        """Get all works from OpenAlex API"""
        works = []
        cursor = '*'
        page_count = 0
        
        # Progress tracking
        progress = tqdm(
            desc='Fetching works from OpenAlex API', 
            total=max_works,
            unit='work'
        )
        
        while True:
            # Fetch next page
            page_works, next_cursor = await self.fetch_works_page(cursor, session)
            
            if not page_works:
                break
            
            # Add works to collection
            works.extend(page_works)
            progress.update(len(page_works))
            page_count += 1
            
            self.logger.info(f'Fetched page {page_count} ({len(works)} works total)')
            
            # Check if we've reached the limit
            if max_works and len(works) >= max_works:
                works = works[:max_works]
                break
            
            # Check for next page
            if not next_cursor:
                break
            
            cursor = next_cursor
        
        progress.close()
        self.logger.info(f'Found {len(works)} works with PDFs')
        
        return works

    async def download_item(
        self,
        item: Work,
        session: aiohttp.ClientSession,
        semaphore: asyncio.Semaphore
    ) -> Optional[Work]:
        """Download a single PDF with validation and upload to S3"""
        async with semaphore:
            url = self.get_item_url(item)
            path = self.get_item_path(item)
            
            try:
                async with self.rate_limiter:
                    async with session.get(url) as response:
                        if response.status == 200:
                            content = await response.read()
                            
                            # Validate PDF
                            if not content.startswith(b'%PDF'):
                                raise Exception('Downloaded content is not a valid PDF')
                            
                            # Check minimum size
                            if len(content) < self.min_pdf_size:
                                raise Exception(f'PDF too small: {len(content)} bytes')
                            
                            # Upload to S3 using parent method
                            await self.download_content(path, content)
                            
                            self.downloaded_count += 1
                            return item
                        else:
                            raise Exception(f'Failed to download PDF: HTTP {response.status}')
            
            except Exception as e:
                self.logger.error(f'Error downloading {item.work_id}: {e}')
                self.failed_count += 1
                return None

    # | Overrides
    # |----------------------|
    async def collect_items(self, max_works: int = None) -> None:
        """Main collection method for OpenAlex works"""
        await super().collect_items(max_works=max_works)


async def main():
    
    # | Logging
    # |----------------------|
    handler = logging.StreamHandler()
    handler.setFormatter(ColoredFormatter())
    logger = logging.getLogger(__name__)
    logger.addHandler(handler)
    logger.setLevel(logging.DEBUG)  # Changed to DEBUG for more info
    
    # | Downloading
    # |----------------------|
    downloader = OpenAlexDownloader(
        logger=logger,
        headers={
            'User-Agent': 'OpenAlexDownloader/1.0 (your.email@example.com)',
            'Accept': 'application/pdf,application/octet-stream,*/*;q=0.9',
            'Accept-Language': 'en-US,en;q=0.9',
            'Accept-Encoding': 'gzip, deflate, br',
            'DNT': '1',
            'Connection': 'keep-alive',
            'Upgrade-Insecure-Requests': '1',
            'Sec-Fetch-Dest': 'document',
            'Sec-Fetch-Mode': 'navigate',
            'Sec-Fetch-Site': 'same-origin',
            'Sec-Fetch-User': '?1',
            'Cache-Control': 'max-age=0',
            'sec-ch-ua': '"Not_A Brand";v="8", "Chromium";v="120"',
            'sec-ch-ua-mobile': '?0',
            'sec-ch-ua-platform': '"macOS"'
        },
        works_url='https://api.openalex.org/works',
        filter_params='filter=primary_topic.field.id:20,language:en&per_page=200',
        item_path='openalex_works/works/{work_id}.pdf',
        metadata_path='openalex_works/metadata.json',
        s3_bucket='your-bucket',
        s3_access_key='REMOVED_KEY_ID',
        s3_secret_access_key='REMOVED_SECRET',
        min_pdf_size=100000,  # 100KB minimum
        max_requests_per_second=10,
        max_concurrent_downloads=10,
        max_workers=None,
    )
    
    await downloader.collect_items(max_works=100)


if __name__ == '__main__':
    asyncio.run(main())