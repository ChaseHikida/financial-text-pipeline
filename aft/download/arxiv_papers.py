import asyncio
import aiohttp
import aiofiles
import arxiv
import json
import re
import logging
import time
import multiprocessing as mp

from arxiv import UnexpectedEmptyPageError
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor, ProcessPoolExecutor
from dataclasses import dataclass
from tqdm.asyncio import tqdm
from functools import partial
from more_itertools import batched

class ColoredFormatter(logging.Formatter):
    GREEN = '\033[32m'
    GREY = '\033[37m'
    YELLOW = '\033[33m'
    RED = '\033[31m'
    BOLD_RED = '\033[31m'
    RESET = '\x1b[0m'

    FORMATS = {
        logging.DEBUG       : GREY      + '%(levelname)s: %(message)s' + RESET,
        logging.INFO        : GREEN     + '%(levelname)s: %(message)s' + RESET,
        logging.WARNING     : YELLOW    + '%(levelname)s: %(message)s' + RESET,
        logging.ERROR       : RED       + '%(levelname)s: %(message)s' + RESET,
        logging.CRITICAL    : BOLD_RED  + '%(levelname)s: %(message)s' + RESET
    }

    def format(self, record):
        log_format = self.FORMATS.get(record.levelno)
        formatter = logging.Formatter(log_format)
        return formatter.format(record)

# Configure logging
handler = logging.StreamHandler()
handler.setFormatter(ColoredFormatter())

logger = logging.getLogger(__name__)
logger.setLevel(logging.DEBUG)
logger.addHandler(handler)

# Suppress arxiv library warnings
arxiv.logger.setLevel(logging.INFO)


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


class ArXivCollector:
    
    def __init__(
        self,
        output_dir: str | Path,
        max_concurrent_downloads: int = 50,
        max_workers: int = None
    ) -> None:
        """"""
        # Set output directory
        self.output_dir = Path(output_dir)
        self.output_dir.mkdir(exist_ok=True, parents=True)
        
        # Set maximum concurrent downloads and workers
        self.max_concurrent_downloads = max_concurrent_downloads
        self.max_workers = max_workers or min(32, mp.cpu_count() * 4)
        
        # Progress tracking
        self.downloaded_count = 0
        self.failed_count = 0
        self.total_papers = 0

    def clean_string(self, s: str) -> str | None:
        """Clean string"""
        if not s:
            return None
        return re.sub(r'[^\w\s]', '', s.strip())
    
    def extract_paper_metadata(self, paper: arxiv.Result) -> PaperData:
        """Extract metadata from arxiv paper object"""
        return PaperData(
            doi=paper.doi,
            arxiv_id=paper.get_short_id(),
            arxiv_pdf_url=paper.pdf_url,
            journal_ref=self.clean_string(paper.journal_ref),
            title=self.clean_string(paper.title),
            abstract=self.clean_string(paper.summary),
            authors=[author.name for author in paper.authors],
            primary_category=paper.primary_category,
            categories=paper.categories,
            date_published=paper.published.isoformat(),
            date_updated=paper.updated.isoformat(),
        )

    def extract_paper_metadata_batch(self, paper_chunk: list[arxiv.Result]) -> list[PaperData]:
        """Process a chunk of papers (for parallel execution)"""
        return [self.extract_paper_metadata(paper) for paper in paper_chunk]

    async def download_pdf_async(self, session: aiohttp.ClientSession, paper_data: PaperData, semaphore: asyncio.Semaphore) -> dict:
        """Download PDF asynchronously"""
        async with semaphore:
            try:
                pdf_path = self.output_dir / f'{paper_data.arxiv_id}.pdf'
                
                # Skip if already exists
                if pdf_path.exists():
                    self.downloaded_count += 1
                    return paper_data.__dict__
                
                async with session.get(paper_data.arxiv_pdf_url) as response:
                    # Write to file in chunks if response is OK
                    if response.status == 200:
                        async with aiofiles.open(pdf_path, 'wb') as f:
                            async for chunk in response.content.iter_chunked(2 ** 13):  # 8KB chunks
                                await f.write(chunk)
                        
                        self.downloaded_count += 1
                        return paper_data.__dict__
                    
                    # Handle non-200 responses
                    else:
                        logger.warning(f'Failed to download {paper_data.arxiv_pdf_url}: HTTP {response.status}')
                        self.failed_count += 1
                        return None

            # Handle exceptions during download
            except Exception as e:
                logger.warning(f'Failed to download {paper_data.arxiv_pdf_url}: HTTP {response.status}: {e}')
                self.failed_count += 1
                return None
    
    def get_papers_batch(
        self,
        query: str,
        max_results: int = None,
        offset: int = 0,
        page_size: int = 1000,
        delay_seconds: int = 10,
        num_retries: int = 5
    ) -> list[arxiv.Result]:
        """Get papers from arxiv (runs in thread pool)"""
        search = arxiv.Search(query, max_results=None, sort_by=arxiv.SortCriterion.SubmittedDate)
        client = arxiv.Client(page_size=page_size, delay_seconds=delay_seconds, num_retries=num_retries)

        # Collect all of the papers
        papers = []
        current_offset = offset + 0
        progress = tqdm(desc='Loading papers')

        # Convert generator to list for parallel processing
        while True:
            papers_batch = []
            results = client.results(search, offset=current_offset)

            # Set a flag for unexpected empty pages
            # unexpected_empty_page = False

            # Iterate through results
            while True:
                try:
                    paper = next(results)
                    papers_batch.append(paper)
                    progress.update(1)

                    if max_results and len(papers) + len(papers_batch) == max_results:
                        logger.info(f'Reached max results limit of {max_results}. Stopping collection.')
                        papers.extend(papers_batch)
                        return papers

                except StopIteration:
                    logger.info(f'Stopping iteration at offset {current_offset}. Fetched {len(papers_batch)} papers.')
                    break
                except UnexpectedEmptyPageError as e:
                    # unexpected_empty_page = True
                    logger.warning(f'Empty results page: {e.url}')
                except Exception as e:
                    logger.warning(f'Error fetching paper: {e}')

            # If no papers were fetched, break the loop
            if not papers_batch:# and not unexpected_empty_page:
                logger.info(f'No more papers found at offset {current_offset}. Stopping collection.')
                break

            # Try again from this new offset and add the current papers
            papers.extend(papers_batch)
            old_offset = current_offset
            current_offset += len(papers_batch) + 1

            # Log that we are trying again with a new offset
            logger.info(f'Fetched {len(papers_batch)} papers at offset {old_offset}. Trying again with new offset of {current_offset}...')

            # Reset the unexpected empty page flag
            # unexpected_empty_page = False

        return papers

    async def collect_papers_parallel(self, query: str, *args, **kwargs) -> list[dict]:
        """"""
        logger.info(f'Starting collection for query: {query}')
        
        # Step 1: Get paper metadata in thread pool (since arxiv lib is synchronous)
        loop = asyncio.get_event_loop()
        with ThreadPoolExecutor(max_workers=self.max_workers) as executor:
            logger.info('Fetching papers from arXiv...')
            kernel = partial(self.get_papers_batch, query, *args, **kwargs)
            papers = await loop.run_in_executor(executor, kernel)

        if not papers:
            logger.info('No papers found for the given query!')
            return []
        
        self.total_papers = len(papers)
        logger.info(f'Found {self.total_papers} papers. Starting parallel processing...')
        
        # Step 2: Extract metadata in parallel using ProcessPoolExecutor
        logger.info('Extracting metadata in parallel...')
        with ProcessPoolExecutor(max_workers=self.max_workers) as executor:
            loop = asyncio.get_event_loop()
            
            # Split papers into chunks for parallel processing
            chunk_size = max(1, len(papers) // self.max_workers)
            paper_chunks = batched(papers, chunk_size)
            
            # Process metadata extraction in parallel
            metadata_tasks = []
            for chunk in paper_chunks:
                tasks = loop.run_in_executor(executor, self.extract_paper_metadata_batch, chunk) 
                metadata_tasks.append(tasks)
            
            metadata_results = await asyncio.gather(*metadata_tasks)
            
            # Flatten results
            paper_metadata = []
            for chunk_result in metadata_results:
                paper_metadata.extend(chunk_result)
        
        # Step 3: Download PDFs in parallel
        logger.info('Starting parallel PDF downloads...')
        
        connector = aiohttp.TCPConnector(
            limit=self.max_concurrent_downloads * 2,
            limit_per_host=self.max_concurrent_downloads,
            ttl_dns_cache=300,
            use_dns_cache=True
        )
        
        timeout = aiohttp.ClientTimeout(total=300, connect=30)
        semaphore = asyncio.Semaphore(self.max_concurrent_downloads)
        
        async with aiohttp.ClientSession(
            connector=connector,
            timeout=timeout,
            headers={'User-Agent': 'ArXiv-Collector/1.0'}
        ) as session:
            
            # Create download tasks
            download_tasks = [
                self.download_pdf_async(session, paper_data, semaphore)
                for paper_data in paper_metadata
            ]
            
            # Execute downloads with progress bar
            successful_papers = []
            
            # Process in batches to manage memory and show progress
            batch_size = 100
            total_batches = (len(download_tasks) + batch_size - 1) // batch_size
            
            for batch_tasks in tqdm(batched(download_tasks, batch_size), total=total_batches, desc='Processing batch'):

                # Handle results as they complete
                batch_results = []
                for task in asyncio.as_completed(batch_tasks):
                    result = await task
                    if result:
                        batch_results.append(result)
                
                successful_papers.extend(batch_results)
                
                # Brief pause between batches to be nice to servers
                await asyncio.sleep(1)
        
        logger.info(f'Finished downloads! Completed: {self.downloaded_count}, Failed: {self.failed_count}')
        
        # Step 4: Save metadata
        await self.save_metadata_async(successful_papers)
        return successful_papers
    
    async def save_metadata_async(self, papers: list[dict]):
        """Save metadata asynchronously"""
        metadata_path = self.output_dir / 'metadata.json'
        
        async with aiofiles.open(metadata_path, 'w') as f:
            await f.write(json.dumps(papers, indent=2))
        
        logger.info(f'Saved metadata for {len(papers)} papers to {metadata_path}')


async def main():
    ARXIV_DIR = Path('data/arxiv_papers')
    ARXIV_QUERY = 'cat:econ.* OR cat:q-fin.*'
    
    # Ultra-fast collection
    logger.info('Starting ArXiv collection...')
    start_time = time.time()
    
    # Initialize the collector
    collector = ArXivCollector(
        output_dir=ARXIV_DIR,
        max_concurrent_downloads=100,
        max_workers=mp.cpu_count() * 4  # Use all available cores
    )

    # Collect all papers in parallel
    papers = await collector.collect_papers_parallel(
        query=ARXIV_QUERY,
        max_results=None,
        page_size=1000,
        delay_seconds=10,
        num_retries=5,
        offset=0  # Start from the beginning
    )

    # papers = await collector.collect_papers_parallel(
    #     query=ARXIV_QUERY,
    #     max_results=2,
    #     page_size=1,
    #     delay_seconds=3,
    #     num_retries=5,
    #     offset=0  # Start from the beginning
    # )
    
    # Complete the collection
    end_time = time.time()
    logger.info(f'Completed in {end_time - start_time:.2f} seconds!')
    logger.info(f'Successfully collected {len(papers)} papers.')
    
    return papers


if __name__ == '__main__':
    papers = asyncio.run(main())
