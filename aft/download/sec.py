# import asyncio
# import aiohttp
# import aiofiles
# import json
# import logging
# import time
# import multiprocessing as mp

# from aiolimiter import AsyncLimiter
# from dataclasses import dataclass
# from pathlib import Path
# from tqdm.asyncio import tqdm
# from datetime import datetime

# from aft.utils import ColoredFormatter


# @dataclass
# class Filing:
#     """Dataclass representing an SEC filing"""
#     url: str
#     cik: str
#     name: str
#     accession_number: str
#     filing_date: str
#     report_date: str
#     form_type: str
#     acceptance_date: str


# class SECDownloader:
#     """Async downloader for SEC EDGAR filings with rate limiting"""
    
#     def __init__(
#         self,
#         ciks_url: str,
#         submissions_url: str,
#         filing_url: str,
#         filing_path: str | Path,
#         metadata_path: str | Path,
#         headers: dict[str, str] | None = None,
#         logger: logging.Logger | None = None,
#         offset: int = 0,
#         max_concurrent_downloads: int = 10,
#         max_workers: int | None = None,
#         requests_per_second: int = 10,
#         form_types: list[str] | None = None
#     ) -> None:
#         # Set SEC API endpoints
#         self.ciks_url = ciks_url
#         self.submissions_url = submissions_url
#         self.filing_url = filing_url

#         # Set output paths
#         self.filing_path = Path(filing_path)
#         self.metadata_path = Path(metadata_path)
        
#         # Create directories
#         self.filing_path.parent.mkdir(exist_ok=True, parents=True)
#         self.metadata_path.parent.mkdir(exist_ok=True, parents=True)

#         # Set headers for SEC requests
#         self.headers = headers
        
#         # Configure logger
#         self.logger = logger or logging.getLogger(__name__)

#         # Set the CIK offset
#         self.offset = offset
        
#         # Set concurrent downloads and workers
#         self.max_concurrent_downloads = max_concurrent_downloads
#         self.max_workers = max_workers or min(32, mp.cpu_count() * 4)
        
#         # Initialize rate limiter
#         self.rate_limiter = AsyncLimiter(requests_per_second, 1)

#         # Progress tracking
#         self.downloaded_count = 0
#         self.failed_count = 0

#         # Track form types
#         self.form_types = form_types


#     # | CIKs
#     # |----------------------|
#     async def get_ciks(self, session: aiohttp.ClientSession) -> list[str]:
#         """Get a list of all CIKs from SEC"""
#         # Rate limit this request
#         try:
#             async with session.get(self.ciks_url) as response:
#                 if response.status == 200:
#                     text = await response.text()
#                     entries = [entry.strip(':').rsplit(':') for entry in text.splitlines()]
#                     ciks = [entry[-1] for entry in entries if entry]
#                     self.logger.info(f'Retrieved {len(ciks)} CIKs from SEC')
#                     return sorted(ciks)
#                 else:
#                     raise Exception(f'Failed to get CIKs: HTTP {response.status}')

#         except Exception as e:
#             self.logger.error(f'Error getting CIKs: {e}')
#             return []


#     # | Filings
#     # |----------------------|
#     def get_filing_url(
#         self,
#         cik: str,
#         accession: str
#     ) -> str:
#         """Generate filing URL from components"""
#         cik = cik.lstrip('0')
#         return self.filing_url.format(cik=cik, accession=accession)

#     async def get_filings(
#         self, 
#         cik: str, 
#         session: aiohttp.ClientSession
#     ) -> list[Filing]:
#         """Get filings for a specific CIK"""
#         # Get the URL for the submissions of a given CIK
#         url = self.submissions_url.format(cik=cik)
        
#         try:
#             async with session.get(url) as response:
#                 if response.status == 200:
#                     submissions = await response.json()

#                     # Get recent filings
#                     filings_data = submissions['filings']['recent']

#                     # Flatten nested JSON
#                     keys = list(filings_data.keys())
#                     values = zip(*filings_data.values())
#                     filings = [dict(zip(keys, value)) for value in values]

#                     # Filter filings by form type
#                     filings = [f for f in filings if not self.form_types or f['form'] in self.form_types]

#                     # Convert to Filing objects
#                     return [
#                         Filing(
#                             url=self.get_filing_url(cik, filing['accessionNumber']),
#                             cik=submissions['cik'],
#                             name=submissions['name'],
#                             accession_number=filing['accessionNumber'],
#                             filing_date=filing['filingDate'],
#                             report_date=filing['reportDate'],
#                             form_type=filing['form'],
#                             acceptance_date=filing['acceptanceDateTime']
#                         )
#                         for filing in filings
#                     ]

#                 else:
#                     raise Exception(f'Failed to get filings for CIK {cik}: HTTP {response.status}')
                    
#         except Exception as e:
#             self.logger.error(f'Error getting filings for CIK {cik}: {e}')
#             return []


#     # | Downloading
#     # |----------------------|
#     async def download_filing(
#         self,
#         filing: Filing,
#         session: aiohttp.ClientSession,
#         semaphore: asyncio.Semaphore
#     ) -> Filing:
#         """Download a single filing with rate limiting"""
#         async with semaphore:
#             async with self.rate_limiter:

#                 # Generate file path
#                 name = f'{filing.cik}_{filing.accession_number}'
#                 extension = filing.url.split('.')[-1] if '.' in filing.url else 'txt'
#                 path = str(self.filing_path).format(name=name, extension=extension)
                
#                 try:
#                     async with session.get(filing.url) as response:
#                         if response.status == 200:
#                             content = await response.read()
                            
#                             # Save the file
#                             async with aiofiles.open(path, 'wb') as f:
#                                 await f.write(content)

#                             # Update filing metadata
#                             filing.download_timestamp = datetime.now().isoformat()

#                             self.downloaded_count += 1
#                             return filing
#                         else:
#                             raise Exception(f'Failed to download {filing.url}: HTTP {response.status}')
                
#                 except Exception as e:
#                     self.logger.error(f'Error downloading {filing.url}: {e}')
#                     self.failed_count += 1
#                     return None

#     async def download_filings_batch(self, filings: list[Filing]) -> list[Filing]:
#         """Download a batch of filings concurrently with rate limiting"""
#         # Create session with connection pooling
#         connector = aiohttp.TCPConnector(
#             limit=self.max_concurrent_downloads * 2,
#             limit_per_host=self.max_concurrent_downloads,
#             ttl_dns_cache=3600,
#             use_dns_cache=True,
#             keepalive_timeout=120,
#             force_close=False
#         )
#         timeout = aiohttp.ClientTimeout(
#             total=300,
#             connect=30,
#             sock_read=60
#         )
#         session = aiohttp.ClientSession(
#             connector=connector,
#             timeout=timeout,
#             headers=self.headers
#         )
#         semaphore = asyncio.Semaphore(self.max_concurrent_downloads)
        
#         async with session:
#             # Create download tasks
#             tasks = []
#             for filing in filings:
#                 task = self.download_filing(filing, session, semaphore)
#                 tasks.append(task)
            
#             # Execute downloads with progress bar
#             downloaded_filings = await tqdm.gather(
#                 *tasks,
#                 desc='Downloading filings (10 req/sec limit)',
#                 total=len(tasks),
#                 unit='filing'
#             )
            
#             # Filter out failed downloads
#             downloaded_filings = [filing for filing in downloaded_filings if filing]
#             return downloaded_filings


#     # | Metadata
#     # |----------------------|
#     async def save_metadata(self, filings: list[Filing]) -> None:
#         """Save filing metadata to JSON"""
#         # Save metadata with pretty printing
#         async with aiofiles.open(self.metadata_path, 'w') as f:
#             metadata = [filing.__dict__ for filing in filings]
#             await f.write(json.dumps(metadata, indent=2))
        
#         self.logger.info(f'Saved metadata for {len(filings)} filings to {self.metadata_path}')


#     # | Collection
#     # |----------------------|
#     async def collect_filings(self, max_filings: int = None) -> list[Filing]:
#         """Collect filings for a list of CIKs"""
#         # Create session for metadata requests
#         connector = aiohttp.TCPConnector(
#             limit=self.max_concurrent_downloads * 2,
#             limit_per_host=self.max_concurrent_downloads,
#             ttl_dns_cache=3600,
#             use_dns_cache=True,
#             keepalive_timeout=120,
#             force_close=False
#         )
#         timeout = aiohttp.ClientTimeout(
#             total=300,
#             connect=30,
#             sock_read=60
#         )
#         session = aiohttp.ClientSession(
#             connector=connector,
#             timeout=timeout,
#             headers=self.headers
#         )

#         # Collect filings for every CIK
#         filings = []
#         async with session:
#             # Get every CIK on SEC EDGAR
#             ciks = await self.get_ciks(session)

#             # Truncate CIKs by the offset
#             ciks = ciks[self.offset:]

#             # Get filings for each CIK
#             progress = tqdm(desc='Total filings found', total=max_filings, unit='filing')

#             for cik in tqdm(ciks, desc='Getting filing metadata'):
#                 filings_batch = await self.get_filings(cik, session)
#                 filings.extend(filings_batch)

#                 # Update the progress bar
#                 progress.update(len(filings_batch))

#                 # Stop collecting filings at the limit
#                 if max_filings and len(filings) >= max_filings:
#                     filings = filings[:max_filings]
#                     break
        
#         self.logger.info(f'Found {len(filings)} filings to download')
        
#         # Download filings
#         downloaded_filings = await self.download_filings_batch(filings)

#         # Save metadata
#         await self.save_metadata(downloaded_filings)
        
#         # Print summary
#         self.logger.info(f'Download complete! Downloaded: {self.downloaded_count}, Failed: {self.failed_count}')
        
#         return downloaded_filings


# async def main():

#     # | Globals
#     # |----------------------|
#     HEADERS = {
#         'User-Agent': 'Chase you@example.com',
#         'Accept-Encoding': 'gzip, deflate',
#         'Accept-Language': 'en-US,en;q=0.9',
#         'Connection': 'keep-alive',
#         'Referer': 'https://www.sec.gov/',
#         'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
#         'DNT': '1',
#         'Upgrade-Insecure-Requests': '1',
#         'Sec-Fetch-Dest': 'document',
#         'Sec-Fetch-Mode': 'navigate',
#         'Sec-Fetch-Site': 'none',
#         'Sec-Fetch-User': '?1',
#     }

#     CIKS_URL = 'https://www.sec.gov/Archives/edgar/cik-lookup-data.txt'
#     SUBMISSIONS_URL = 'https://data.sec.gov/submissions/CIK{cik}.json'
#     FILING_URL = 'https://www.sec.gov/Archives/edgar/data/{cik}/{accession}.txt'

#     FILING_PATH = 'data/sec_filings_v3/filings/{name}.{extension}'
#     METADATA_PATH = 'data/sec_filings_v3/metadata.json'

#     FORM_TYPES = [
#         # High priority
#         '10-K',             # Annual reports with comprehensive business overviews
#         '10-Q',             # Quarterly reports
#         '8-K',              # Current reports on material events, strategic decisions, and business developments
#         'DEF 14A',          # Proxy statements with executive compensation, governance, and strategic voting matters

#         # Medium-high priority
#         'S-1',              # IPO registration statements with detailed business models and market analysis
#         'S-4',              # Merger/acquisition registration with valuation rationales and synergy analysis
#         'SC 13D/G',         # Large shareholder filings revealing investment theses and activist strategies
#         'DEFM 14A',         # Merger proxy statements with fairness opinions and strategic rationales
#     ]


#     # | Logging
#     # |----------------------|
#     handler = logging.StreamHandler()
#     handler.setFormatter(ColoredFormatter())
    
#     logger = logging.getLogger(__name__)
#     logger.setLevel(logging.INFO)
#     logger.addHandler(handler)
    

#     # | Download
#     # |----------------------|
#     downloader = SECDownloader(
#         ciks_url=CIKS_URL,
#         submissions_url=SUBMISSIONS_URL,
#         filing_url=FILING_URL,
#         filing_path=FILING_PATH,
#         metadata_path=METADATA_PATH,
#         headers=HEADERS,
#         logger=logger,
#         max_concurrent_downloads=200,
#         max_workers=32,
#         requests_per_second=11,
#         offset=0,
#         form_types=FORM_TYPES
#     )
    
#     # Download filings
#     logger.info('Starting SEC filing collection...')
#     start_time = time.time()

#     filings = await downloader.collect_filings(max_filings=1_000)
    
#     end_time = time.time()
#     elapsed = end_time - start_time
#     logger.info(f'Completed in {elapsed:.2f} seconds!')
#     logger.info(f'Successfully downloaded {len(filings)} filings.')
#     logger.info(f'Average rate: {len(filings) / elapsed:.2f} filings/sec')


# if __name__ == '__main__':
#     asyncio.run(main())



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
from pathlib import Path
from tqdm.asyncio import tqdm
from datetime import datetime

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

    async def get_ciks(self, session: aiohttp.ClientSession) -> list[str]:
        """Get a list of all CIKs from SEC"""
        try:
            async with session.get(self.ciks_url) as response:
                if response.status == 200:
                    text = await response.text()
                    entries = [entry.strip(':').rsplit(':') for entry in text.splitlines()]
                    ciks = [entry[-1] for entry in entries if entry]
                    self.logger.info(f'Retrieved {len(ciks)} CIKs from SEC')
                    return sorted(ciks)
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
            async with self.rate_limiter:
                # Generate S3 key
                name = f'{filing.cik}_{filing.accession_number}'
                extension = filing.url.split('.')[-1] if '.' in filing.url else 'txt'
                s3_key = f'{self.s3_prefix}/filings/{name}.{extension}'
                
                try:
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

            for cik in tqdm(ciks, desc='Getting filing metadata'):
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
    S3_BUCKET = 'your-bucket'  # Replace with your S3 bucket name
    S3_PREFIX = 'sec_filings'

    FORM_TYPES = [
        '10-K', '10-Q', '8-K', 'DEF 14A',
        'S-1', 'S-4', 'SC 13D/G', 'DEFM 14A'
    ]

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
        max_concurrent_downloads=200,
        max_workers=32,
        requests_per_second=11,
        offset=0,
        form_types=FORM_TYPES
    )
    
    logger.info('Starting SEC filing collection...')
    start_time = time.time()

    filings = await downloader.collect_filings(max_filings=1_000)
    
    end_time = time.time()
    elapsed = end_time - start_time
    logger.info(f'Completed in {elapsed:.2f} seconds!')
    logger.info(f'Successfully downloaded {len(filings)} filings.')
    logger.info(f'Average rate: {len(filings) / elapsed:.2f} filings/sec')


if __name__ == '__main__':
    asyncio.run(main())