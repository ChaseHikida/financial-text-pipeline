"""Economics and quantitative-finance papers from arXiv."""

import asyncio
import logging
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass
from itertools import islice

import arxiv

from financial_text.downloader import Client, Source

logger = logging.getLogger(__name__)

CATEGORIES = [
    'econ.EM',
    'econ.GN',
    'econ.TH',
    'q-fin.CP',
    'q-fin.EC',
    'q-fin.GN',
    'q-fin.MF',
    'q-fin.PM',
    'q-fin.PR',
    'q-fin.RM',
    'q-fin.ST',
    'q-fin.TR',
]
PAGE_SIZE = 2000


@dataclass
class Paper:
    arxiv_id: str
    pdf_url: str
    title: str
    abstract: str
    authors: list[str]
    primary_category: str
    categories: list[str]
    published: str
    updated: str
    doi: str | None
    journal_ref: str | None


class ArxivPapers(Source[Paper]):
    name = 'arxiv_papers'
    requests_per_second = 10
    workers = 100

    def __init__(self, api: arxiv.Client | None = None) -> None:
        self._api = api or arxiv.Client(page_size=PAGE_SIZE, delay_seconds=15, num_retries=5)
        self._search = arxiv.Search(
            query=' OR '.join(f'cat:{category}' for category in CATEGORIES),
            max_results=None,  # Some versions of the library default to 100
            sort_by=arxiv.SortCriterion.SubmittedDate,
        )

    async def discover(self, client: Client) -> AsyncIterator[Paper]:
        # The arxiv library blocks while it fetches a page, so run it in a thread
        results = self._results()
        while page := await asyncio.to_thread(lambda: list(islice(results, PAGE_SIZE))):
            for result in page:
                yield _to_paper(result)

    def _results(self) -> Iterator[arxiv.Result]:
        """Yield every result, resuming whenever arXiv ends the listing early.

        Long listings often stop partway, with or without an error. Continuing from the
        last result until nothing comes back gets the rest.
        """
        offset = 0
        while True:
            fetched = 0
            try:
                for result in self._api.results(self._search, offset=offset):
                    fetched += 1
                    yield result
            except arxiv.ArxivError as error:
                logger.warning('arXiv listing stopped at %d: %s', offset + fetched, error)
            if not fetched:
                return
            offset += fetched

    def url(self, item: Paper) -> str:
        return item.pdf_url

    def key(self, item: Paper) -> str:
        return f'{self.name}/papers/{item.arxiv_id}.pdf'

    def validate(self, content: bytes) -> None:
        if not content.startswith(b'%PDF'):
            raise ValueError('not a PDF')


def _to_paper(result: arxiv.Result) -> Paper:
    return Paper(
        # Older ids look like "q-fin/0601001", and a slash would split the storage key
        arxiv_id=result.get_short_id().split('/')[-1],
        pdf_url=result.pdf_url,
        title=_squeeze(result.title),
        abstract=_squeeze(result.summary),
        authors=[author.name for author in result.authors],
        primary_category=result.primary_category,
        categories=result.categories,
        published=result.published.isoformat(),
        updated=result.updated.isoformat(),
        doi=result.doi,
        journal_ref=_squeeze(result.journal_ref),
    )


def _squeeze(text: str | None) -> str | None:
    """Collapse the line breaks and runs of spaces that arXiv leaves in its metadata."""
    return ' '.join(text.split()) if text else None
