"""Command line: ``python -m aft {arxiv,openalex,sec}``."""

import argparse
import asyncio
import logging
import os

from tqdm.contrib.logging import logging_redirect_tqdm

from aft.downloader import collect
from aft.sources.arxiv_papers import ArxivPapers
from aft.sources.openalex_works import OpenAlexWorks
from aft.sources.sec_filings import SecFilings
from aft.storage import LocalStorage, S3Storage

SOURCES = {'arxiv': ArxivPapers, 'openalex': OpenAlexWorks, 'sec': SecFilings}


def main() -> None:
    parser = argparse.ArgumentParser(prog='aft', description='Download financial text.')
    parser.add_argument('source', choices=SOURCES)
    parser.add_argument('--limit', type=int, help='stop after this many items')
    parser.add_argument('--output', help='save to this directory instead of S3')
    args = parser.parse_args()

    contact = os.environ.get('AFT_CONTACT')
    if not contact:
        parser.error('set AFT_CONTACT to your name and email, which these sites ask for')

    if args.output:
        storage = LocalStorage(args.output)
    elif bucket := os.environ.get('AFT_S3_BUCKET'):
        storage = S3Storage(bucket)
    else:
        parser.error('set AFT_S3_BUCKET, or pass --output to save locally')

    logging.basicConfig(level=logging.INFO, format='%(levelname)s %(name)s: %(message)s')
    with logging_redirect_tqdm():
        summary = asyncio.run(collect(SOURCES[args.source](), storage, contact, args.limit))
    print(f'Downloaded {summary.downloaded:,} items. Skipped {summary.failed:,}.')


if __name__ == '__main__':
    main()
