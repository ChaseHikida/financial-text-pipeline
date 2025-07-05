import asyncio
import aiohttp
import arxiv
import logging
from dataclasses import dataclass
from tqdm.asyncio import tqdm
from arxiv import UnexpectedEmptyPageError, HTTPError

from aft.utils import ColoredFormatter, clean_string
from aft.download._base import BaseDownloader


@dataclass
class Paper:
    doi: str | None
    arxiv_id: str
    arxiv_pdf_url: str
    journal_ref: str | None
    title: str
    abstract: str
    authors: list[str]
    primary_category: str
    categories: list[str]
    date_published: str
    date_updated: str


class ArxivDownloader(BaseDownloader[Paper]):
    """Async downloader for ArXiv papers with rate limiting and S3 storage"""

    def __init__(
        self,
        *args,
        query: str,
        offset: int = 0,
        page_size: int = 1000,
        delay_seconds: int = 10,
        num_retries: int = 5,
        **kwargs,
    ) -> None:
        super().__init__(*args, **kwargs)
        
        # ArXiv-specific configuration
        self.query = query
        self.offset = offset
        self.page_size = page_size
        self.delay_seconds = delay_seconds
        self.num_retries = num_retries

    # | Helpers
    # |----------------------|
    def get_papers(self, max_results: int = None) -> list[arxiv.Result]:
        """Get papers from arxiv (runs in thread pool)"""
        # Set up the search query
        search = arxiv.Search(self.query, max_results=None, sort_by=arxiv.SortCriterion.SubmittedDate)
        client = arxiv.Client(page_size=self.page_size, delay_seconds=self.delay_seconds, num_retries=self.num_retries)

        # Collect all of the papers
        papers = []
        progress = tqdm(desc='Loading papers', unit='paper')
        offset = self.offset

        # Convert generator to list for parallel processing
        while True:
            page_papers = []
            results = client.results(search, offset=offset)

            # Iterate through results
            while True:
                try:
                    paper = next(results)
                    page_papers.append(paper)
                    progress.update(1)

                    if max_results and len(papers) + len(page_papers) == max_results:
                        self.logger.info(f'Reached max results limit of {max_results}. Stopping collection...')
                        papers.extend(page_papers)
                        return papers

                # Stop collecting papers when no more results are available
                except StopIteration:
                    self.logger.info(f'Stopping iteration at offset {offset}. Fetched {len(page_papers)} papers.')
                    break

                # Handle specific exceptions
                except UnexpectedEmptyPageError as e:
                    self.logger.warning(f'Empty results page: {e.url}')
                    page_papers.append(None)
                    continue
                except HTTPError as e:
                    self.logger.warning(f'HTTP error: {e.url}')
                    page_papers.append(None)
                    continue
                except Exception as e:
                    self.logger.warning(f'Error fetching paper: {e}')
                    page_papers.append(None)
                    continue

            # If no papers were fetched, break the loop
            if not page_papers:
                self.logger.info(f'No more papers found at offset {offset}. Stopping collection...')
                break

            # Remove all null values from the papers list
            page_papers = [paper for paper in page_papers if paper]

            # Try again from this new offset and add the current papers
            papers.extend(page_papers)
            old_offset = offset
            offset += len(page_papers) + 1

            # Log that we are trying again with a new offset
            self.logger.info(f'Fetched {len(page_papers)} papers at offset {old_offset}. Trying again with new offset of {offset}...')

        return papers

    # | Implementations
    # |----------------------|
    def get_item_url(self, item: Paper) -> str:
        """Get the PDF URL for a paper"""
        return item.arxiv_pdf_url

    def get_item_path(self, item: Paper) -> str:
        """Generate S3 path for paper"""
        return self.item_path.format(item.arxiv_id)

    async def get_items(self, session: aiohttp.ClientSession, max_results: int = None) -> list[Paper]:
        """Get all papers from ArXiv and convert to Paper objects"""
        # Get papers from ArXiv (this is synchronous, so we run it in a thread)
        loop = asyncio.get_event_loop()
        papers = await loop.run_in_executor(None, self.get_papers, max_results)
        
        # Convert to Paper objects
        return [
            Paper(
                doi=paper.doi,
                arxiv_id=paper.get_short_id().split('/')[-1],
                arxiv_pdf_url=paper.pdf_url,
                journal_ref=clean_string(paper.journal_ref),
                title=clean_string(paper.title),
                abstract=clean_string(paper.summary),
                authors=[author.name for author in paper.authors],
                primary_category=paper.primary_category,
                categories=paper.categories,
                date_published=paper.published.isoformat(),
                date_updated=paper.updated.isoformat(),
            )
            for paper in papers
        ]

    async def download_item(
        self,
        item: Paper,
        session: aiohttp.ClientSession,
        semaphore: asyncio.Semaphore
    ) -> Paper | None:
        """Download a single paper PDF with rate limiting and upload to S3"""
        async with semaphore:
            url = self.get_item_url(item)
            path = self.get_item_path(item)

            try:
                async with self.rate_limiter:
                    async with session.get(url) as response:
                        if response.status == 200:
                            content = await response.read()
                            
                            # Check if the content is a valid PDF
                            if not content.startswith(b'%PDF'):
                                raise Exception('Downloaded content is not a valid PDF.')
                            
                            # Upload to S3 using parent method
                            await self.download_content(path, content)
                            
                            self.downloaded_count += 1
                            return item
                        else:
                            raise Exception(f'Failed to download {url}: HTTP {response.status}')
            
            except Exception as e:
                self.logger.error(f'Error downloading {url}: {e}')
                self.failed_count += 1
                return None

    # | Overrides
    # |----------------------|
    async def collect_items(self, max_results: int = None) -> None:
        """Main collection method for ArXiv papers"""
        await super().collect_items(max_results=max_results)


async def main():

    # | Logging
    # |----------------------|
    handler = logging.StreamHandler()
    handler.setFormatter(ColoredFormatter())
    logger = logging.getLogger(__name__)
    logger.setLevel(logging.DEBUG)
    logger.addHandler(handler)

    # Suppress arxiv library warnings
    arxiv.logger.setLevel(logging.INFO)
    
    # | Downloading
    # |----------------------|
    downloader = ArxivDownloader(
        logger=logger,
        headers={
            'User-Agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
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
            'sec-ch-ua': '"Not_A Brand";v="8", "Chromium";v="120", "Google Chrome";v="120"',
            'sec-ch-ua-mobile': '?0',
            'sec-ch-ua-platform': '"macOS"',
            'Referer': 'https://arxiv.org/'
        },
        item_path='arxiv_papers/papers/{}.pdf',
        metadata_path='arxiv_papers/metadata.json',
        s3_bucket='your-bucket',
        s3_access_key='REMOVED_KEY_ID',
        s3_secret_access_key='REMOVED_SECRET',
        query=' OR '.join([
            'cat:econ.EM',
            'cat:econ.GN',
            'cat:econ.TH',
            'cat:q-fin.CP',
            'cat:q-fin.EC', 
            'cat:q-fin.GN',
            'cat:q-fin.MF',
            'cat:q-fin.PM',
            'cat:q-fin.PR',
            'cat:q-fin.RM', 
            'cat:q-fin.ST',
            'cat:q-fin.TR'
        ]),
        offset=0,
        page_size=2000,
        delay_seconds=15,
        num_retries=5,
        max_requests_per_second=10,
        max_concurrent_downloads=500,
        max_workers=32
    )

    await downloader.collect_items(max_results=None)


if __name__ == '__main__':
    asyncio.run(main())