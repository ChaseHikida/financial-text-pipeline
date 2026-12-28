"""Annual, quarterly, and current reports from SEC EDGAR."""

import logging
import random
from collections.abc import AsyncIterator, Collection
from dataclasses import dataclass

import aiohttp

from financial_text.downloader import Client, Source

logger = logging.getLogger(__name__)

CIKS_URL = 'https://www.sec.gov/Archives/edgar/cik-lookup-data.txt'
SUBMISSIONS_URL = 'https://data.sec.gov/submissions/CIK{cik}.json'
FILING_URL = 'https://www.sec.gov/Archives/edgar/data/{cik}/{accession}.txt'

FORMS = ('10-K', '10-Q', '8-K')
YEARS = (2015, 2016, 2021, 2022, 2023, 2024, 2025)


@dataclass
class Filing:
    cik: str
    name: str
    accession_number: str
    form: str
    filing_date: str
    report_date: str
    accepted: str


class SecFilings(Source[Filing]):
    name = 'sec_filings'
    requests_per_second = 10  # The SEC's limit, which discovery and downloads share
    workers = 32

    def __init__(self, forms: Collection[str] = FORMS, years: Collection[int] = YEARS) -> None:
        self._forms = forms
        self._years = years

    async def discover(self, client: Client) -> AsyncIterator[Filing]:
        listing = (await client.get(CIKS_URL)).decode('latin-1')
        for cik in _shuffled_ciks(listing):
            try:
                submissions = await client.get_json(SUBMISSIONS_URL.format(cik=cik))
            except (aiohttp.ClientError, TimeoutError) as error:
                logger.warning('No filings for CIK %s: %r', cik, error)
                continue
            for filing in _to_filings(cik, submissions):
                if filing.form in self._forms and int(filing.filing_date[:4]) in self._years:
                    yield filing

    def url(self, item: Filing) -> str:
        return FILING_URL.format(cik=int(item.cik), accession=item.accession_number)

    def key(self, item: Filing) -> str:
        return f'{self.name}/filings/{item.cik}_{item.accession_number}.txt'


def _shuffled_ciks(listing: str) -> list[str]:
    """Extract company identifiers from the SEC's ``NAME:CIK:`` listing.

    A company appears once per name it has used, so repeats are removed. The order is
    random but reproducible, which makes a partial run a fair sample of companies.
    """
    ciks = sorted({line.rstrip(':').rsplit(':', 1)[-1] for line in listing.splitlines() if line})
    random.Random(0).shuffle(ciks)
    return ciks


def _to_filings(cik: str, submissions: dict) -> list[Filing]:
    """Convert EDGAR's column-oriented listing into one record per filing."""
    recent = submissions['filings']['recent']
    columns = (
        'accessionNumber',
        'form',
        'filingDate',
        'reportDate',
        'acceptanceDateTime',
    )
    rows = zip(*(recent[column] for column in columns), strict=True)
    return [Filing(cik, submissions['name'], *row) for row in rows]
