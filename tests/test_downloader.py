import json
from collections import Counter
from dataclasses import dataclass

import aiohttp
import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer

from financial_text.downloader import Client, Source, collect
from financial_text.storage import LocalStorage


@dataclass
class Item:
    name: str


class Server:
    """A local site where /flaky fails twice before it works, and /missing never does."""

    def __init__(self):
        self.hits = Counter()
        self.agents = set()

    async def handle(self, request):
        name = request.match_info['name']
        self.hits[name] += 1
        self.agents.add(request.headers['User-Agent'])
        if name == 'missing':
            raise web.HTTPNotFound
        if name == 'flaky' and self.hits[name] <= 2:
            raise web.HTTPServiceUnavailable
        return web.Response(body=b'bad' if name == 'invalid' else name.encode())


@pytest.fixture
async def site():
    server = Server()
    app = web.Application()
    app.router.add_get('/{name}', server.handle)
    async with TestServer(app) as running:
        server.url = str(running.make_url('/'))
        yield server


def source(site, names):
    class Example(Source[Item]):
        name = 'example'
        requests_per_second = 1000
        workers = 2

        async def discover(self, client):
            for item in names:
                yield Item(item)

        def url(self, item):
            return site.url + item.name

        def key(self, item):
            return f'example/{item.name}'

        def validate(self, content):
            if content == b'bad':
                raise ValueError('bad content')

    return Example()


async def test_failures_are_skipped_and_the_rest_is_stored(site, tmp_path):
    names = ['a', 'missing', 'invalid', 'b']
    summary = await collect(source(site, names), LocalStorage(tmp_path), 'Me', progress=False)

    assert (summary.downloaded, summary.failed) == (2, 2)
    assert (tmp_path / 'example/a').read_bytes() == b'a'
    assert not (tmp_path / 'example/invalid').exists()
    metadata = json.loads((tmp_path / 'example/metadata.json').read_text())
    assert sorted(item['name'] for item in metadata) == ['a', 'b']
    assert site.agents == {'Me'}


async def test_limit(site, tmp_path):
    names = [str(i) for i in range(50)]
    summary = await collect(
        source(site, names), LocalStorage(tmp_path), 'Me', limit=7, progress=False
    )
    assert summary.downloaded == 7
    assert sum(site.hits.values()) == 7


async def test_metadata_survives_a_failed_discovery(site, tmp_path):
    def names():
        yield 'a'
        raise RuntimeError('listing broke')

    with pytest.raises(RuntimeError, match='listing broke'):
        await collect(source(site, names()), LocalStorage(tmp_path), 'Me', progress=False)
    assert (tmp_path / 'example/metadata.json').exists()


async def test_client_retries_only_transient_errors(site):
    async with aiohttp.ClientSession() as session:
        client = Client(session, requests_per_second=1000, backoff=0)
        assert await client.get(site.url + 'flaky') == b'flaky'
        assert site.hits['flaky'] == 3

        with pytest.raises(aiohttp.ClientResponseError):
            await client.get(site.url + 'missing')
        assert site.hits['missing'] == 1
