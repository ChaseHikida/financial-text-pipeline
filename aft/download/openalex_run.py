import asyncio
import aiohttp
import logging
from dataclasses import dataclass
from tqdm.asyncio import tqdm

from aft.utils import ColoredFormatter
from aft.download._base import BaseDownloader


@dataclass
class Work:
    """Dataclass representing an OpenAlex work"""
    id: str
    work_id: str
    title: str
    doi: str | None
    publication_year: int | None
    pdf_url: str
    primary_topic: str | None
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
        
        self.no_location = 0

    # | Helpers
    # |----------------------|
    def build_works_url(self, cursor: str = '*') -> str:
        """Build OpenAlex API URL with filters and pagination"""
        return f'{self.works_url}?{self.filter_params}&cursor={cursor}'

    async def fetch_works_page(
        self, 
        cursor: str, 
        session: aiohttp.ClientSession
    ) -> tuple[list[Work], str | None]:
        """Fetch a single page of works from OpenAlex API"""
        url = self.build_works_url(cursor)
        
        try:
            async with self.rate_limiter:
                async with session.get(url) as response:
                    if response.status == 200:
                        data = await response.json()

                        if not data:
                            raise Exception('Empty response from OpenAlex API')
                        
                        # Parse works
                        works = []
                        for work_data in data['results']:
                            if work_data:
                                work = self.parse_work(work_data)
                                if work:
                                    works.append(work)
                        
                        # Get next cursor
                        next_cursor = data['meta']['next_cursor']
                        
                        return works, next_cursor
                    else:
                        raise Exception(f'Failed to fetch works: HTTP {response.status}')
                        
        except Exception as e:
            self.logger.error(f'Error fetching works page: {e}', exc_info=True)
            return [], None

    def parse_work(self, data: dict) -> Work | None:
        """Parse work data from API response"""
        location = data['best_oa_location']

        if not location:
            self.no_location += 1
            return None

        pdf_url = location['pdf_url']
        
        if not pdf_url:
            return None
        
        # Extract work ID without URL prefix
        work_id = data['id'].split('/')[-1]
        
        # Get primary topic
        primary_topic = data['primary_topic']['display_name']
        
        return Work(
            id=data['id'],
            work_id=work_id,
            title=data['title'],
            doi=data.get('doi'),
            publication_year=data['publication_year'],
            pdf_url=pdf_url,
            primary_topic=primary_topic,
            open_access=data['open_access']['is_oa']
        )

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
        progress = tqdm(desc='Fetching works from OpenAlex', total=max_works, unit='work')
        
        while True:
            # Fetch next page
            page_works, next_cursor = await self.fetch_works_page(cursor, session)

            # Continue if no works
            if next_cursor and not page_works:
                continue
            
            # Add works to collection
            works.extend(page_works)
            progress.update(len(page_works))
            page_count += 1
            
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
    ) -> Work | None:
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
        self.logger.info(f'No location for {self.no_location} works')


async def main():
    
    # | Logging
    # |----------------------|
    handler = logging.StreamHandler()
    handler.setFormatter(ColoredFormatter())
    logger = logging.getLogger(__name__)
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    
    # | Downloading
    # |----------------------|
    downloader = OpenAlexDownloader(
        logger=logger,
        headers={
            'User-Agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
            'Accept': 'application/pdf,application/octet-stream,*/*;q=0.9',
            'Accept-Language': 'en-US,en;q=0.9',
            'DNT': '1',
            'Connection': 'keep-alive',
            'Upgrade-Insecure-Requests': '1',
            'Sec-Fetch-Dest': 'document',
            'Sec-Fetch-Mode': 'navigate',
            'Sec-Fetch-Site': 'same-origin',
            'Sec-Fetch-User': '?1',
            'Cache-Control': 'max-age=0',
            'sec-ch-ua': '"Not_A Brand";v="8", "Chromium";v="120", "Google Chrome";v="120"',
            'sec-ch-ua-mobile': '?0',
            'sec-ch-ua-platform': '"macOS"'
        },
        works_url='https://api.openalex.org/works',
        filter_params='filter=primary_topic.field.id:20,language:en&per_page=200',  # Economics, econometrics, finance
        item_path='openalex_works/works/{work_id}.pdf',
        metadata_path='openalex_works/metadata.json',
        s3_bucket='your-bucket',
        s3_access_key='REMOVED_KEY_ID',
        s3_secret_access_key='REMOVED_SECRET',
        min_pdf_size=100000,  # 100KB minimum
        max_requests_per_second=50,
        max_concurrent_downloads=300,
        max_workers=None
    )
    
    await downloader.collect_items(max_works=500_000)


if __name__ == '__main__':
    asyncio.run(main())