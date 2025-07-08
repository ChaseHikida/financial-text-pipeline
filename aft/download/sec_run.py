# import asyncio
# import aiohttp
# import logging
# from dataclasses import dataclass
# from tqdm.asyncio import tqdm

# from aft.utils import ColoredFormatter
# from aft.download._base import BaseDownloader


# @dataclass
# class Filing:
#     """Dataclass representing an SEC filing"""
#     cik: str
#     name: str
#     accession_number: str
#     filing_date: str
#     report_date: str
#     form_type: str
#     acceptance_date: str


# class SECDownloader(BaseDownloader[Filing]):
#     """Async downloader for SEC EDGAR filings with rate limiting and S3 storage"""
    
#     # TODO: Add date range for SEC filings (only between 2000 and 2025)
#     def __init__(
#         self,
#         *args,
#         ciks_url: str,
#         submissions_url: str,
#         filing_url: str,
#         ciks_offset: int = 0,
#         form_types: list[str] | None = None,
#         **kwargs,
#     ) -> None:
#         super().__init__(*args, **kwargs)

#         # SEC-specific configuration
#         self.ciks_url = ciks_url
#         self.submissions_url = submissions_url
#         self.filing_url = filing_url
#         self.ciks_offset = ciks_offset
#         self.form_types = form_types

#     # | Helpers
#     # |----------------------|
#     async def get_ciks(self, session: aiohttp.ClientSession) -> list[str]:
#         """Get a list of all CIKs from SEC"""
#         try:
#             async with self.rate_limiter:
#                 async with session.get(self.ciks_url) as response:
#                     if response.status == 200:
#                         text = await response.text()
#                         ciks = [entry.strip(':').rsplit(':')[-1] for entry in text.splitlines()]
#                         self.logger.info(f'Retrieved {len(ciks)} CIKs from SEC')
#                         return sorted(ciks)
#                     else:
#                         raise Exception(f'Failed to get CIKs: HTTP {response.status}')

#         except Exception as e:
#             self.logger.error(f'Error getting CIKs: {e}')
#             return []

#     async def get_filings(self, cik: str, session: aiohttp.ClientSession) -> list[Filing]:
#         """Get filings for a specific CIK"""
#         url = self.submissions_url.format(cik=cik)
        
#         try:
#             async with self.rate_limiter:
#                 async with session.get(url) as response:
#                     if response.status == 200:
#                         submissions = await response.json()
#                         filings_data = submissions['filings']['recent']
                        
#                         # Flatten nested JSON
#                         keys = list(filings_data.keys())
#                         values = zip(*filings_data.values())
#                         filings = [dict(zip(keys, value)) for value in values]
                        
#                         # Filter filings by form type
#                         filings = [filing for filing in filings if not self.form_types or filing['form'] in self.form_types]
                        
#                         # Convert to Filing objects
#                         return [
#                             Filing(
#                                 cik=submissions['cik'],
#                                 name=submissions['name'],
#                                 accession_number=filing['accessionNumber'],
#                                 filing_date=filing['filingDate'],
#                                 report_date=filing['reportDate'],
#                                 form_type=filing['form'],
#                                 acceptance_date=filing['acceptanceDateTime']
#                             )
#                             for filing in filings
#                         ]
#                     else:
#                         raise Exception(f'Failed to get filings for CIK {cik}: HTTP {response.status}')
                    
#         except Exception as e:
#             self.logger.error(f'Error getting filings for CIK {cik}: {e}')
#             return []

#     # | Implementations
#     # |----------------------|
#     def get_item_url(self, item: Filing) -> str:
#         """Generate filing URL from components"""
#         return self.filing_url.format(cik=item.cik.lstrip('0'), accession=item.accession_number)

#     def get_item_path(self, item: Filing) -> str:
#         """Generate S3 path for filing"""
#         return self.item_path.format(cik=item.cik, accession=item.accession_number)

#     async def get_items(self, session: aiohttp.ClientSession, max_filings: int = None) -> list[Filing]:
#         """Get all filings from SEC"""
#         filings = []
        
#         # Get CIKs first
#         ciks = await self.get_ciks(session)
#         ciks = ciks[self.ciks_offset:]
        
#         # Progress tracking
#         progress_ciks = tqdm(desc='Finding the filings for each CIK', total=len(ciks), unit='cik')
#         progress_filings = tqdm(desc='Total filings found', total=max_filings, unit='filing')

#         for cik in ciks:
#             filings_batch = await self.get_filings(cik, session)
#             filings.extend(filings_batch)
            
#             # Update progress bars
#             progress_ciks.update(1)
#             progress_filings.update(len(filings_batch))
            
#             # Stop and truncate at max filings
#             if max_filings and len(filings) >= max_filings:
#                 filings = filings[:max_filings]
#                 break
        
#         progress_ciks.close()
#         progress_filings.close()
        
#         return filings

#     async def download_item(
#         self,
#         item: Filing,
#         session: aiohttp.ClientSession,
#         semaphore: asyncio.Semaphore
#     ) -> Filing | None:
#         """Download a single filing with rate limiting and upload to S3"""
#         async with semaphore:
#             url = self.get_item_url(item)
#             path = self.get_item_path(item)

#             try:
#                 async with self.rate_limiter:
#                     async with session.get(url) as response:
#                         if response.status == 200:
#                             content = await response.read()
                            
#                             # Upload to S3 using parent method
#                             await self.download_content(path, content)
                            
#                             self.downloaded_count += 1
#                             return item
#                         else:
#                             raise Exception(f'Failed to download {url}: HTTP {response.status}')
            
#             except Exception as e:
#                 self.logger.error(f'Error downloading {url}: {e}')
#                 self.failed_count += 1
#                 return None

#     # | Overrides
#     # |----------------------|
#     async def collect_items(self, max_filings: int = None) -> None:
#         """Main collection method for SEC filings"""
#         await super().collect_items(max_filings=max_filings)


# async def main():

#     # | Logging
#     # |----------------------|
#     handler = logging.StreamHandler()
#     handler.setFormatter(ColoredFormatter())
#     logger = logging.getLogger(__name__)
#     logger.addHandler(handler)
    
#     # | Downloading
#     # |----------------------|
#     downloader = SECDownloader(
#         logger=logger,
#         headers={
#             'User-Agent': 'Chase you@example.com',
#             'Accept-Encoding': 'gzip, deflate',
#             'Accept-Language': 'en-US,en;q=0.9',
#             'Connection': 'keep-alive',
#             'Referer': 'https://www.sec.gov/',
#             'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
#             'DNT': '1',
#             'Upgrade-Insecure-Requests': '1',
#             'Sec-Fetch-Dest': 'document',
#             'Sec-Fetch-Mode': 'navigate',
#             'Sec-Fetch-Site': 'none',
#             'Sec-Fetch-User': '?1'
#         },
#         ciks_url='https://www.sec.gov/Archives/edgar/cik-lookup-data.txt',
#         submissions_url='https://data.sec.gov/submissions/CIK{cik}.json',
#         filing_url='https://www.sec.gov/Archives/edgar/data/{cik}/{accession}.txt',
#         item_path='sec_filings/filings/{cik}_{accession}.txt',
#         metadata_path='sec_filings/metadata.json',
#         s3_bucket='your-bucket',
#         s3_access_key='REMOVED_KEY_ID',
#         s3_secret_access_key='REMOVED_SECRET',
#         ciks_offset=0,
#         form_types=['10-K', '10-Q', '8-K'],
#         max_requests_per_second=10,
#         max_concurrent_downloads=500,
#         max_workers=32,
#     )

#     await downloader.collect_items(max_filings=2_000_000)


# if __name__ == '__main__':
#     asyncio.run(main())


import random
import asyncio
import aiohttp
import logging

from dataclasses import dataclass
from tqdm.asyncio import tqdm
from typing import Optional

from aft.utils import ColoredFormatter
from aft.download._base import BaseDownloader


@dataclass
class Filing:
    """Dataclass representing an SEC filing"""
    cik: str
    name: str
    accession_number: str
    filing_date: str
    report_date: str
    form_type: str
    acceptance_date: str


class SECDownloader(BaseDownloader[Filing]):
    """Async downloader for SEC EDGAR filings with rate limiting and S3 storage"""
    
    def __init__(
        self,
        *args,
        ciks_url: str,
        submissions_url: str,
        filing_url: str,
        ciks_offset: int = 0,
        form_types: list[str] | None = None,
        form_years: list[int] | None = None,
        **kwargs,
    ) -> None:
        super().__init__(*args, **kwargs)

        # SEC-specific configuration
        self.ciks_url = ciks_url
        self.submissions_url = submissions_url
        self.filing_url = filing_url
        self.ciks_offset = ciks_offset
        self.form_types = form_types
        self.form_years = form_years

    # | Helpers
    # |----------------------|
    async def get_ciks(self, session: aiohttp.ClientSession) -> list[str]:
        """Get a list of all CIKs from SEC"""
        try:
            async with self.rate_limiter:
                async with session.get(self.ciks_url) as response:
                    if response.status == 200:
                        random.seed(0)
                        text = await response.text()
                        ciks = [entry.strip(':').rsplit(':')[-1] for entry in text.splitlines()]
                        self.logger.info(f'Retrieved {len(ciks)} CIKs from SEC')
                        return random.sample(ciks, len(ciks))
                    else:
                        raise Exception(f'Failed to get CIKs: HTTP {response.status}')

        except Exception as e:
            self.logger.error(f'Error getting CIKs: {e}')
            return []

    async def get_filings(self, cik: str, session: aiohttp.ClientSession) -> list[Filing]:
        """Get filings for a specific CIK"""
        url = self.submissions_url.format(cik=cik)
        
        try:
            async with self.rate_limiter:
                async with session.get(url) as response:
                    if response.status == 200:
                        submissions = await response.json()
                        filings_data = submissions['filings']['recent']
                        
                        # Flatten nested JSON
                        keys = list(filings_data.keys())
                        values = zip(*filings_data.values())
                        filings = [dict(zip(keys, value)) for value in values]
                        
                        # Filter filings by form type and year
                        if self.form_types:
                            filings = [filing for filing in filings if filing['form'] in self.form_types]
                        
                        if self.form_years:
                            filings = [filing for filing in filings if int(filing['filingDate'][:4]) in self.form_years]
                        
                        # Convert to Filing objects
                        return [
                            Filing(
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

    # | Implementations
    # |----------------------|
    def get_item_url(self, item: Filing) -> str:
        """Generate filing URL from components"""
        return self.filing_url.format(cik=item.cik.lstrip('0'), accession=item.accession_number)

    def get_item_path(self, item: Filing) -> str:
        """Generate S3 path for filing"""
        return self.item_path.format(cik=item.cik, accession=item.accession_number)

    async def get_items(self, session: aiohttp.ClientSession, max_filings: int = None) -> list[Filing]:
        """Legacy method - kept for compatibility but not used in streaming mode"""
        self.logger.warning("get_items() called but streaming mode is recommended")
        return []

    async def download_item(
        self,
        item: Filing,
        session: aiohttp.ClientSession,
        semaphore: asyncio.Semaphore
    ) -> Filing | None:
        """Download a single filing with rate limiting and upload to S3"""
        async with semaphore:
            url = self.get_item_url(item)
            path = self.get_item_path(item)

            try:
                async with self.rate_limiter:
                    async with session.get(url) as response:
                        if response.status == 200:
                            content = await response.read()
                            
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

    # | Streaming Collection
    # |----------------------|
    async def produce_filings(
        self, 
        queue: asyncio.Queue,
        session: aiohttp.ClientSession,
        ciks: list[str],
        max_filings: Optional[int],
        ciks_bar: tqdm,
        progress_bar: tqdm
    ) -> int:
        """Producer: Find filings and add them to the queue"""
        total_filings = 0

        for cik in ciks:
            if max_filings and total_filings >= max_filings:
                break
                
            filings = await self.get_filings(cik, session)
            
            for filing in filings:
                if max_filings and total_filings >= max_filings:
                    break
                    
                await queue.put(filing)
                total_filings += 1
                progress_bar.update(1)
            
            # Update CIK progress
            ciks_bar.update(1)
            progress_bar.set_postfix(cik=cik, filings=total_filings)
        
        # Signal end of production
        for _ in range(self.max_workers):
            await queue.put(None)
        
        return total_filings

    async def consume_downloads(
        self,
        queue: asyncio.Queue,
        session: aiohttp.ClientSession,
        semaphore: asyncio.Semaphore,
        downloaded_items: list,
        download_progress: tqdm
    ) -> None:
        """Consumer: Download filings from the queue"""
        while True:
            filing = await queue.get()
            if filing is None:
                break
            
            downloaded = await self.download_item(filing, session, semaphore)
            if downloaded:
                downloaded_items.append(downloaded)
                download_progress.update(1)
            
            queue.task_done()

    async def collect_items_streaming(self, max_filings: int = None) -> None:
        """Optimized streaming collection that starts downloading immediately"""
        import time
        start_time = time.time()
        
        self.logger.info('Starting streaming collection...')
        
        # Create session and semaphore
        session = self.create_session()
        semaphore = asyncio.Semaphore(self.max_concurrent_downloads)
        
        # Get CIKs
        ciks = await self.get_ciks(session)
        ciks = ciks[self.ciks_offset:]
        
        # Create queue for streaming
        queue = asyncio.Queue(maxsize=50_000)  # Buffer up to 50k filings
        downloaded_items = []
        
        # Create progress bars
        ciks_bar = tqdm(desc='Retrieving filings for CIK', total=len(ciks), unit='cik')
        discovery_bar = tqdm(desc='Discovering filings', total=max_filings, unit='filing')
        download_bar = tqdm(desc='Downloading filings', total=max_filings, unit='filing')
        
        # Create producer and consumer tasks
        producer = self.produce_filings(queue, session, ciks, max_filings, ciks_bar, discovery_bar)
        
        consumers = [
            self.consume_downloads(queue, session, semaphore, downloaded_items, download_bar)
            for _ in range(self.max_workers)
        ]
        
        # Run producer and consumers concurrently
        await asyncio.gather(producer, *consumers)
        
        # Update progress bars to final counts
        discovery_bar.update(0)
        download_bar.update(0)
        discovery_bar.close()
        download_bar.close()
        
        # Save metadata
        await self.save_metadata(downloaded_items)
        self.logger.info(f'Saved metadata for {len(downloaded_items)} items')
        
        # Log summary
        end_time = time.time()
        elapsed = end_time - start_time
        
        self.logger.info(f'Download complete! Downloaded: {self.downloaded_count}, Failed: {self.failed_count}')
        self.logger.info(f'Total time: {elapsed:.2f} seconds')
        self.logger.info(f'Effective rate: {self.downloaded_count / elapsed:.2f} items/sec')
        
        await session.close()

    # Override parent collect_items to use streaming
    async def collect_items(self, max_filings: int = None) -> None:
        """Main collection method - uses streaming approach"""
        await self.collect_items_streaming(max_filings=max_filings)


async def main():

    # | Logging
    # |----------------------|
    handler = logging.StreamHandler()
    handler.setFormatter(ColoredFormatter())
    logger = logging.getLogger(__name__)
    logger.addHandler(handler)
    
    # | Downloading
    # |----------------------|
    downloader = SECDownloader(
        logger=logger,
        headers={
            'User-Agent': 'Chase you@example.com',
            'Accept-Encoding': 'gzip, deflate, br',
            'Accept-Language': 'en-US,en;q=0.9',
            'Connection': 'keep-alive',
            'Referer': 'https://www.sec.gov/',
            'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
            'DNT': '1',
            'Upgrade-Insecure-Requests': '1',
            'Sec-Fetch-Dest': 'document',
            'Sec-Fetch-Mode': 'navigate',
            'Sec-Fetch-Site': 'none',
            'Sec-Fetch-User': '?1'
        },
        ciks_url='https://www.sec.gov/Archives/edgar/cik-lookup-data.txt',
        submissions_url='https://data.sec.gov/submissions/CIK{cik}.json',
        filing_url='https://www.sec.gov/Archives/edgar/data/{cik}/{accession}.txt',
        item_path='sec_filings/filings/{cik}_{accession}.txt',
        metadata_path='sec_filings/metadata.json',
        s3_bucket='your-bucket',
        s3_access_key='REMOVED_KEY_ID',
        s3_secret_access_key='REMOVED_SECRET',
        ciks_offset=0,
        form_types=['10-K', '10-Q', '8-K'],
        form_years=[2015, 2016, 2021, 2022, 2023, 2024, 2025],
        max_requests_per_second=10,
        max_concurrent_downloads=500,
        max_workers=32,
    )

    await downloader.collect_items(max_filings=2_000_000)


if __name__ == '__main__':
    asyncio.run(main())