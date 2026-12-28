import json
from datetime import UTC, datetime

import aiohttp
import arxiv
import pytest

from financial_text.sources.arxiv_papers import ArxivPapers
from financial_text.sources.openalex_works import MIN_PDF_SIZE, OpenAlexWorks
from financial_text.sources.sec_filings import CIKS_URL, SecFilings


class FakeClient:
    """Serves canned responses, and fails for any other address."""

    def __init__(self, pages):
        self.pages = pages

    async def get(self, url):
        if url not in self.pages:
            raise aiohttp.ClientConnectionError(url)
        return self.pages[url]

    async def get_json(self, url):
        return json.loads(await self.get(url))


async def gather(source, client=None):
    return [item async for item in source.discover(client)]


async def test_sec_filters_filings_and_visits_each_company_once():
    submissions = {
        'name': 'ACME',
        'filings': {
            'recent': {
                'accessionNumber': ['1-24', '2-24', '3-19'],
                'form': ['10-K', '4', '10-K'],
                'filingDate': ['2024-02-01', '2024-03-01', '2019-02-01'],
                'reportDate': ['2023-12-31', '', '2018-12-31'],
                'acceptanceDateTime': ['', '', ''],
            }
        },
    }
    client = FakeClient(
        {
            CIKS_URL: b'ACME CORP:0000000320:\nACME INC: OLD:0000000320:\nGONE:0000000999:\n',
            'https://data.sec.gov/submissions/CIK0000000320.json': json.dumps(submissions).encode(),
        }
    )
    source = SecFilings()
    (filing,) = await gather(source, client)
    assert source.url(filing) == 'https://www.sec.gov/Archives/edgar/data/320/1-24.txt'
    assert source.key(filing) == 'sec_filings/filings/0000000320_1-24.txt'


async def test_openalex_follows_cursors_and_skips_works_without_a_pdf():
    def work(name, location):
        return {
            'id': f'https://openalex.org/{name}',
            'title': name,
            'publication_year': 2020,
            'best_oa_location': location,
            'primary_topic': None,
        }

    class Pages:
        def __init__(self):
            self.pages = [
                {'results': [], 'meta': {'next_cursor': 'x'}},
                {
                    'results': [work('W1', {'pdf_url': 'http://a/1.pdf'}), work('W2', None)],
                    'meta': {'next_cursor': None},
                },
            ]

        async def get_json(self, url):
            return self.pages.pop(0)

    source = OpenAlexWorks()
    (item,) = await gather(source, Pages())
    assert source.key(item) == 'openalex_works/works/W1.pdf'


def test_openalex_rejects_files_that_are_not_papers():
    source = OpenAlexWorks()
    source.validate(b'%PDF' + bytes(MIN_PDF_SIZE))
    for content in (b'<html>', b'%PDF tiny'):
        with pytest.raises(ValueError):
            source.validate(content)


class FlakyArxiv:
    """Five results, served two at a time before the listing breaks off."""

    def results(self, search, offset):
        date = datetime(2020, 1, 1, tzinfo=UTC)
        for i in range(offset, min(offset + 2, 5)):
            yield arxiv.Result(
                entry_id=f'http://arxiv.org/abs/q-fin/{i}v1',
                title='A\n  title',
                published=date,
                updated=date,
            )
        if offset < 4:
            raise arxiv.ArxivError('http://arxiv.org', 0, 'listing broke')


def test_arxiv_search_is_not_capped():
    assert ArxivPapers(api=FlakyArxiv())._search.max_results in (None, float('inf'))


async def test_arxiv_resumes_without_gaps_or_repeats():
    papers = await gather(ArxivPapers(api=FlakyArxiv()))
    assert [paper.arxiv_id for paper in papers] == [f'{i}v1' for i in range(5)]
    assert papers[0].title == 'A title'
