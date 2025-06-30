import asyncio
import aiohttp
import aiofiles
import arxiv
import json
import logging
import time
import multiprocessing as mp

from arxiv import UnexpectedEmptyPageError, HTTPError
from pathlib import Path
from dataclasses import dataclass
from tqdm.asyncio import tqdm

from aft.utils import ColoredFormatter, clean_string


@dataclass
class PaperData:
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


class ArxivDownloader:

    def __init__(
        self,
        paper_path: str | Path,
        metadata_path: str | Path,
        logger: logging.Logger | None = None,
        max_concurrent_downloads: int = 50,
        max_workers: int = None,
        headers: dict[str, str] | None = None
    ) -> None:
        # Set output directory
        self.paper_path = Path(paper_path)
        self.metadata_path = Path(metadata_path)

        self.paper_path.parent.mkdir(exist_ok=True, parents=True)
        self.metadata_path.parent.mkdir(exist_ok=True, parents=True)

        # Configure the logger
        self.logger = logger or logging.getLogger(__name__)
        
        # Set maximum concurrent downloads and workers
        self.max_concurrent_downloads = max_concurrent_downloads
        self.max_workers = max_workers or min(32, mp.cpu_count() * 4)
        
        # Progress tracking
        self.downloaded_count = 0
        self.failed_count = 0

        # Set the download headers
        self.headers = headers or {}
    
    # | Metadata
    # |----------------------|
    def get_paper_metadata(self, paper: arxiv.Result) -> PaperData:
        # Extract metadata from arxiv paper object
        return PaperData(
            doi                 = paper.doi,
            arxiv_id            = paper.get_short_id().split('/')[-1],
            arxiv_pdf_url       = paper.pdf_url,
            journal_ref         = clean_string(paper.journal_ref),
            title               = clean_string(paper.title),
            abstract            = clean_string(paper.summary),
            authors             = [author.name for author in paper.authors],
            primary_category    = paper.primary_category,
            categories          = paper.categories,
            date_published      = paper.published.isoformat(),
            date_updated        = paper.updated.isoformat(),
        )

    async def save_paper_metadata_batch(
        self,
        papers: list[dict],
        path: str | Path
    ) -> None:
        # Save metadata asynchronously
        async with aiofiles.open(path, 'w') as f:
            await f.write(json.dumps(papers, indent=2))
            self.logger.info(f'Saved metadata for {len(papers)} papers to {path}')

    # | Download
    # |----------------------|
    async def download_paper(
        self,
        path: str | Path,
        paper_data: PaperData,
        session: aiohttp.ClientSession,
        semaphore: asyncio.Semaphore
    ) -> dict:
        # Download paper PDF asynchronously
        async with semaphore:
            try:
                pdf_url = paper_data.arxiv_pdf_url

                async with session.get(pdf_url) as response:
                    # Load the entire PDF into memory
                    if response.status == 200:
                        content = await response.read()

                        # Check if the content is a valid PDF
                        if not content.startswith(b'%PDF'):
                            raise Exception('Downloaded content is not a valid PDF.')

                        # Save the PDF to disk
                        async with aiofiles.open(path, 'wb') as f:
                            await f.write(content)
                        
                        # Log the successful download
                        self.downloaded_count += 1
                        return paper_data.__dict__

                    # Handle non-200 responses
                    raise Exception(f'Non-200 response: {response.status}.')

            # Handle exceptions during download
            except Exception as e:
                self.logger.warning(f'Failed to download {pdf_url}: {e}')
                self.failed_count += 1
                return None

    async def download_paper_batch(self, paper_datas: list[PaperData]) -> list[arxiv.Result]:
        # Download a batch of papers asynchronously
        connector = aiohttp.TCPConnector(
            limit=self.max_concurrent_downloads * 3,
            limit_per_host=self.max_concurrent_downloads,
            ttl_dns_cache=3600,
            use_dns_cache=True,
            keepalive_timeout=120,
            enable_cleanup_closed=True,
            force_close=False,
            loop=asyncio.get_event_loop()
        )
        timeout = aiohttp.ClientTimeout(
            total=600,
            connect=30,
            sock_read=120
        )
        session = aiohttp.ClientSession(
            connector=connector, 
            timeout=timeout, 
            headers=self.headers,
            auto_decompress=True,
            cookie_jar=aiohttp.CookieJar(),
            read_bufsize=2**17  # 128 KB
        )
        semaphore = asyncio.Semaphore(self.max_concurrent_downloads)

        async with session as session:
            # Create download tasks
            tasks = []
            for paper_data in paper_datas:
                path = str(self.paper_path).format(paper_data.arxiv_id)
                task = self.download_paper(path, paper_data, session, semaphore)
                tasks.append(task)
            
            # Execute downloads with progress bar
            downloaded_papers = await tqdm.gather(
                *tasks, 
                desc='Downloading PDFs',
                total=len(tasks),
                unit='paper'
            )
            
            # Filter out None values (failed downloads)
            downloaded_papers = [paper for paper in downloaded_papers if paper]
            return downloaded_papers

    # | Collect
    # |----------------------|
    def get_papers(
        self,
        query: str,
        offset: int = 0,
        max_results: int = None,
        page_size: int = 1000,
        delay_seconds: int = 10,
        num_retries: int = 5
    ) -> list[arxiv.Result]:
        # Get papers from arxiv (runs in thread pool)

        # Set up the search query
        search = arxiv.Search(query, max_results=None, sort_by=arxiv.SortCriterion.SubmittedDate)
        client = arxiv.Client(page_size=page_size, delay_seconds=delay_seconds, num_retries=num_retries)

        # Collect all of the papers
        papers = []
        progress = tqdm(desc='Loading papers', unit='paper')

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

    async def collect_papers(
        self,
        query: str,
        *args,
        metadata_path: str | Path = None,
        **kwargs
    ) -> list[arxiv.Result]:
        # Collect papers from arXiv in parallel

        # Step 1: Get paper metadata in thread pool (since arxiv lib is synchronous)
        self.logger.info(f'Starting paper retrieval for query: {query}')
        papers = self.get_papers(query, *args, **kwargs)
        
        # Step 2: Extract metadata in parallel using ProcessPoolExecutor
        self.logger.info(f'Found {len(papers)} papers. Extracting metadata in parallel...')
        paper_datas = [self.get_paper_metadata(paper) for paper in papers]

        # Step 3: Download PDFs in parallel
        self.logger.info(f'Starting PDF downloads for {len(papers)} papers...')
        downloaded_papers = await self.download_paper_batch(paper_datas)
                
        # Step 4: Save metadata
        self.logger.info(f'Finished downloads! Completed: {self.downloaded_count}, Failed: {self.failed_count}. Saving metadata...')
        await self.save_paper_metadata_batch(downloaded_papers, path=self.metadata_path)

        return downloaded_papers


async def main():

    # | Globals
    # |----------------------|
    PAPER_PATH = Path('data/arxiv_papers/papers/{}.pdf')
    METADATA_PATH = Path('data/arxiv_papers/metadata_2.json')

    ARXIV_QUERY = ' OR '.join([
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
    ])

    # Configure headers
    HEADERS = {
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
    }

    # | Logging
    # |----------------------|
    handler = logging.StreamHandler()
    handler.setFormatter(ColoredFormatter())

    logger = logging.getLogger(__name__)
    logger.setLevel(logging.DEBUG)
    logger.addHandler(handler)

    # Suppress arxiv library warnings
    arxiv.logger.setLevel(logging.INFO)
    
    # | Collect Papers
    # |----------------------|
    logger.info('Starting ArXiv collection...')
    start_time = time.time()
    
    # Initialize the collector
    collector = ArxivDownloader(
        logger=logger,
        headers=HEADERS,
        metadata_path=METADATA_PATH,
        paper_path=PAPER_PATH,
        max_concurrent_downloads=500,
        max_workers=mp.cpu_count() * 4
    )

    papers = await collector.collect_papers(
        query=ARXIV_QUERY,
        offset=0,  # 0, 20001
        max_results=None,
        page_size=2000,
        delay_seconds=10,
        num_retries=5
    )

    # Complete the collection
    end_time = time.time()
    logger.info(f'Completed in {end_time - start_time:.2f} seconds!')
    logger.info(f'Successfully retrieved {len(papers)} papers.')


if __name__ == '__main__':
    asyncio.run(main())