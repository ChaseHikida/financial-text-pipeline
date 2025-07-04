import asyncio
import aiohttp
import json
import logging
import time
import multiprocessing as mp
import boto3
from botocore.exceptions import ClientError

from aiolimiter import AsyncLimiter
from dataclasses import dataclass
from tqdm.asyncio import tqdm
from datetime import datetime, timedelta

from aft.utils import ColoredFormatter


@dataclass
class Filing:
    """Dataclass representing an SEC filing"""
    url: str
    cik: str
    name: str
    accession_number: str
    filing_date: str
    report_date: str
    form_type: str
    acceptance_date: str


class SECDownloader:
    """Async downloader for SEC EDGAR filings with rate limiting and S3 storage"""
    
    def __init__(
        self,
        ciks_url: str,
        submissions_url: str,
        filing_url: str,
        s3_bucket: str,
        s3_prefix: str = "sec_filings",
        metadata_key: str = "metadata.json",
        headers: dict[str, str] | None = None,
        logger: logging.Logger | None = None,
        offset: int = 0,
        max_concurrent_downloads: int = 10,
        max_workers: int | None = None,
        requests_per_second: int = 10,
        form_types: list[str] | None = None
    ) -> None:
        # Set SEC API endpoints
        self.ciks_url = ciks_url
        self.submissions_url = submissions_url
        self.filing_url = filing_url

        # Set S3 configuration
        self.s3_bucket = s3_bucket
        self.s3_prefix = s3_prefix
        self.metadata_key = f"{s3_prefix}/{metadata_key}"
        
        # Initialize S3 client
        self.s3_client = boto3.client(
            's3',
            aws_access_key_id='REMOVED_KEY_ID',
            aws_secret_access_key='REMOVED_SECRET'
        )

        # Set headers for SEC requests
        self.headers = headers
        
        # Configure logger
        self.logger = logger or logging.getLogger(__name__)

        # Set the CIK offset
        self.offset = offset
        
        # Set concurrent downloads and workers
        self.max_concurrent_downloads = max_concurrent_downloads
        self.max_workers = max_workers or min(32, mp.cpu_count() * 4)
        
        # Initialize rate limiter
        self.rate_limiter = AsyncLimiter(requests_per_second, 1)

        # Progress tracking
        self.downloaded_count = 0
        self.failed_count = 0

        # Track form types
        self.form_types = form_types
        
        # Add 429 rate limit handling
        self._rate_limit_event = asyncio.Event()
        self._rate_limit_event.set()  # Start in non-paused state
        self._rate_limit_until = None

    async def handle_rate_limit(self):
        """Handle rate limit by pausing all downloads for 10 minutes"""
        self._rate_limit_event.clear()
        self._rate_limit_until = datetime.now() + timedelta(minutes=10)
        
        self.logger.warning(
            f"Rate limit (429) hit! Pausing for 10 minutes. "
            f"Will resume at {self._rate_limit_until.strftime('%H:%M:%S')}"
        )
        
        # Wait for 10 minutes
        await asyncio.sleep(600)  # 10 minutes = 600 seconds
        
        self.logger.info("Rate limit pause completed. Resuming downloads...")
        self._rate_limit_event.set()
        self._rate_limit_until = None

    async def wait_for_rate_limit(self):
        """Wait if we're in a rate limit pause"""
        await self._rate_limit_event.wait()

    async def get_ciks(self, session: aiohttp.ClientSession) -> list[str]:
        """Get a list of all CIKs from SEC"""
        try:
            await self.wait_for_rate_limit()
            async with self.rate_limiter:
                async with session.get(self.ciks_url) as response:
                    if response.status == 200:
                        text = await response.text()
                        entries = [entry.strip(':').rsplit(':') for entry in text.splitlines()]
                        ciks = [entry[-1] for entry in entries if entry]
                        self.logger.info(f'Retrieved {len(ciks)} CIKs from SEC')
                        return sorted(ciks)
                    elif response.status == 429:
                        await self.handle_rate_limit()
                        return await self.get_ciks(session)  # Retry after pause
                    else:
                        raise Exception(f'Failed to get CIKs: HTTP {response.status}')

        except Exception as e:
            self.logger.error(f'Error getting CIKs: {e}')
            return []

    def get_filing_url(self, cik: str, accession: str) -> str:
        """Generate filing URL from components"""
        cik = cik.lstrip('0')
        return self.filing_url.format(cik=cik, accession=accession)

    async def get_filings(self, cik: str, session: aiohttp.ClientSession) -> list[Filing]:
        """Get filings for a specific CIK"""
        url = self.submissions_url.format(cik=cik)
        
        try:
            await self.wait_for_rate_limit()
            async with self.rate_limiter:
                async with session.get(url) as response:
                    if response.status == 200:
                        submissions = await response.json()
                        filings_data = submissions['filings']['recent']
                        
                        keys = list(filings_data.keys())
                        values = zip(*filings_data.values())
                        filings = [dict(zip(keys, value)) for value in values]
                        
                        # Filter filings by form type
                        filings = [f for f in filings if not self.form_types or f['form'] in self.form_types]
                        
                        return [
                            Filing(
                                url=self.get_filing_url(cik, filing['accessionNumber']),
                                cik=submissions['cik'],
                                name=submissions['name'],
                                accession_number=filing['accessionNumber'],
                                filing_date=filing['filingDate'],
                                report_date=filing['reportDate'],
                                form_type=filing['form'],
                                acceptance_date=filing['acceptanceDateTime']
                            )
                            for filing in filings
                        ]
                    elif response.status == 429:
                        await self.handle_rate_limit()
                        return await self.get_filings(cik, session)  # Retry after pause
                    else:
                        raise Exception(f'Failed to get filings for CIK {cik}: HTTP {response.status}')
                    
        except Exception as e:
            self.logger.error(f'Error getting filings for CIK {cik}: {e}')
            return []

    async def upload_to_s3(self, content: bytes, key: str) -> bool:
        """Upload content to S3 bucket"""
        try:
            # Run S3 upload in thread pool to avoid blocking
            loop = asyncio.get_event_loop()
            await loop.run_in_executor(
                None,
                lambda: self.s3_client.put_object(
                    Bucket=self.s3_bucket,
                    Key=key,
                    Body=content
                )
            )
            return True
        except ClientError as e:
            self.logger.error(f'Error uploading to S3: {e}')
            return False

    async def download_filing(
        self,
        filing: Filing,
        session: aiohttp.ClientSession,
        semaphore: asyncio.Semaphore
    ) -> Filing:
        """Download a single filing with rate limiting and upload to S3"""
        async with semaphore:
            # Generate S3 key
            name = f'{filing.cik}_{filing.accession_number}'
            extension = filing.url.split('.')[-1] if '.' in filing.url else 'txt'
            s3_key = f'{self.s3_prefix}/filings/{name}.{extension}'
            
            try:
                await self.wait_for_rate_limit()
                async with self.rate_limiter:
                    async with session.get(filing.url) as response:
                        if response.status == 200:
                            content = await response.read()
                            
                            # Upload to S3
                            success = await self.upload_to_s3(content, s3_key)
                            
                            if success:
                                # Update filing metadata
                                filing.download_timestamp = datetime.now().isoformat()
                                filing.s3_key = s3_key
                                
                                self.downloaded_count += 1
                                return filing
                            else:
                                raise Exception(f'Failed to upload {s3_key} to S3')
                        elif response.status == 429:
                            await self.handle_rate_limit()
                            return await self.download_filing(filing, session, semaphore)  # Retry after pause
                        else:
                            raise Exception(f'Failed to download {filing.url}: HTTP {response.status}')
            
            except Exception as e:
                self.logger.error(f'Error downloading {filing.url}: {e}')
                self.failed_count += 1
                return None

    async def download_filings_batch(self, filings: list[Filing]) -> list[Filing]:
        """Download a batch of filings concurrently with rate limiting"""
        connector = aiohttp.TCPConnector(
            limit=self.max_concurrent_downloads * 2,
            limit_per_host=self.max_concurrent_downloads,
            ttl_dns_cache=3600,
            use_dns_cache=True,
            keepalive_timeout=120,
            force_close=False
        )
        timeout = aiohttp.ClientTimeout(total=300, connect=30, sock_read=60)
        session = aiohttp.ClientSession(
            connector=connector,
            timeout=timeout,
            headers=self.headers
        )
        semaphore = asyncio.Semaphore(self.max_concurrent_downloads)
        
        async with session:
            tasks = []
            for filing in filings:
                task = self.download_filing(filing, session, semaphore)
                tasks.append(task)
            
            downloaded_filings = await tqdm.gather(
                *tasks,
                desc='Downloading filings (10 req/sec limit)',
                total=len(tasks),
                unit='filing'
            )
            
            downloaded_filings = [filing for filing in downloaded_filings if filing]
            return downloaded_filings

    async def save_metadata_to_s3(self, filings: list[Filing]) -> None:
        """Save filing metadata to S3 as JSON"""
        try:
            metadata = [filing.__dict__ for filing in filings]
            content = json.dumps(metadata, indent=2).encode('utf-8')
            
            success = await self.upload_to_s3(content, self.metadata_key)

            if success:
                self.logger.info(f'Saved metadata for {len(filings)} filings to S3: {self.metadata_key}')
            else:
                self.logger.error(f'Failed to save metadata to S3: {self.metadata_key}')
                
        except Exception as e:
            self.logger.error(f'Error saving metadata to S3: {e}')

    async def collect_filings(self, max_filings: int = None) -> list[Filing]:
        """Collect filings for a list of CIKs"""
        connector = aiohttp.TCPConnector(
            limit=self.max_concurrent_downloads * 2,
            limit_per_host=self.max_concurrent_downloads,
            ttl_dns_cache=3600,
            use_dns_cache=True,
            keepalive_timeout=120,
            force_close=False
        )
        timeout = aiohttp.ClientTimeout(total=300, connect=30, sock_read=60)
        session = aiohttp.ClientSession(
            connector=connector,
            timeout=timeout,
            headers=self.headers
        )

        filings = []
        async with session:
            ciks = await self.get_ciks(session)
            ciks = ciks[self.offset:]
            
            progress = tqdm(desc='Total filings found', total=max_filings, unit='filing')

            for cik in tqdm(ciks, desc='Finding the filings for each CIK'):
                filings_batch = await self.get_filings(cik, session)
                filings.extend(filings_batch)
                
                progress.update(len(filings_batch))
                
                if max_filings and len(filings) >= max_filings:
                    filings = filings[:max_filings]
                    break
        
        self.logger.info(f'Found {len(filings)} filings to download')
        
        # Download filings and upload to S3
        downloaded_filings = await self.download_filings_batch(filings)

        # Save metadata to S3
        await self.save_metadata_to_s3(downloaded_filings)
        
        self.logger.info(f'Download complete! Downloaded: {self.downloaded_count}, Failed: {self.failed_count}')
        
        return downloaded_filings


async def main():
    # Configuration
    HEADERS = {
        'User-Agent': 'Chase you@example.com',
        'Accept-Encoding': 'gzip, deflate',
        'Accept-Language': 'en-US,en;q=0.9',
        'Connection': 'keep-alive',
        'Referer': 'https://www.sec.gov/',
        'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
        'DNT': '1',
        'Upgrade-Insecure-Requests': '1',
        'Sec-Fetch-Dest': 'document',
        'Sec-Fetch-Mode': 'navigate',
        'Sec-Fetch-Site': 'none',
        'Sec-Fetch-User': '?1',
    }

    CIKS_URL = 'https://www.sec.gov/Archives/edgar/cik-lookup-data.txt'
    SUBMISSIONS_URL = 'https://data.sec.gov/submissions/CIK{cik}.json'
    FILING_URL = 'https://www.sec.gov/Archives/edgar/data/{cik}/{accession}.txt'

    # S3 Configuration - set these as environment variables
    S3_BUCKET = 'your-bucket'
    S3_PREFIX = 'sec_filings'

    FORM_TYPES = ['10-K', '10-Q', '8-K']

    # Logging
    handler = logging.StreamHandler()
    handler.setFormatter(ColoredFormatter())
    
    logger = logging.getLogger(__name__)
    logger.setLevel(logging.INFO)
    logger.addHandler(handler)
    
    # Download
    downloader = SECDownloader(
        ciks_url=CIKS_URL,
        submissions_url=SUBMISSIONS_URL,
        filing_url=FILING_URL,
        s3_bucket=S3_BUCKET,
        s3_prefix=S3_PREFIX,
        headers=HEADERS,
        logger=logger,
        max_concurrent_downloads=500,
        max_workers=32,
        requests_per_second=10,
        offset=0,
        form_types=FORM_TYPES
    )
    
    logger.info('Starting SEC filing collection...')
    start_time = time.time()

    filings = await downloader.collect_filings(max_filings=2_000_000)

    end_time = time.time()
    elapsed = end_time - start_time
    logger.info(f'Completed in {elapsed:.2f} seconds!')
    logger.info(f'Successfully downloaded {len(filings)} filings.')
    logger.info(f'Average rate: {len(filings) / elapsed:.2f} filings/sec')


if __name__ == '__main__':
    # nohup python3 sec_aws.py > output.log 2>&1 &
    # tail -f output.log
    # killall python3
    asyncio.run(main())