"""Open-access economics and finance papers indexed by OpenAlex."""

from collections.abc import AsyncIterator
from dataclasses import dataclass
from urllib.parse import urlencode

from financial_text.downloader import Client, Source

API_URL = 'https://api.openalex.org/works'
FILTER = 'primary_topic.field.id:20,language:en'  # Economics, econometrics, and finance
PAGE_SIZE = 200

# Smaller files are usually cover pages or abstracts rather than papers
MIN_PDF_SIZE = 100_000


@dataclass
class Work:
    work_id: str
    title: str
    doi: str | None
    publication_year: int | None
    pdf_url: str
    primary_topic: str | None


class OpenAlexWorks(Source[Work]):
    name = 'openalex_works'
    requests_per_second = 50
    workers = 300

    async def discover(self, client: Client) -> AsyncIterator[Work]:
        cursor = '*'
        while cursor:
            query = urlencode({'filter': FILTER, 'per_page': PAGE_SIZE, 'cursor': cursor})
            page = await client.get_json(f'{API_URL}?{query}')
            for data in page['results']:
                if work := _to_work(data):
                    yield work
            cursor = page['meta']['next_cursor']

    def url(self, item: Work) -> str:
        return item.pdf_url

    def key(self, item: Work) -> str:
        return f'{self.name}/works/{item.work_id}.pdf'

    def validate(self, content: bytes) -> None:
        if not content.startswith(b'%PDF'):
            raise ValueError('not a PDF')
        if len(content) < MIN_PDF_SIZE:
            raise ValueError(f'only {len(content)} bytes')


def _to_work(data: dict) -> Work | None:
    """Convert an API record, or return None if it has no open-access PDF."""
    pdf_url = (data['best_oa_location'] or {}).get('pdf_url')
    if not pdf_url:
        return None
    return Work(
        work_id=data['id'].rsplit('/', 1)[-1],
        title=data['title'],
        doi=data.get('doi'),
        publication_year=data['publication_year'],
        pdf_url=pdf_url,
        primary_topic=(data['primary_topic'] or {}).get('display_name'),
    )
