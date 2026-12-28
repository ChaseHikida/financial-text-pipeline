# Financial text pipeline

[![CI](https://github.com/ChaseHikida/financial-text-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/ChaseHikida/financial-text-pipeline/actions/workflows/ci.yml)

Bulk downloaders for financial and economic text, built during a summer 2025 research internship at Stanford's Advanced Financial Technologies Lab. The lab needed a corpus limited to finance and economics to train a language model for financial prediction. This repository covers collecting that text, not the model.

## Sources

| Command | Source | What it collects |
| --- | --- | --- |
| `arxiv` | [arXiv](https://arxiv.org) | PDFs from the `econ` and `q-fin` categories |
| `openalex` | [OpenAlex](https://openalex.org) | Open-access economics and finance papers in English |
| `sec` | [SEC EDGAR](https://www.sec.gov/edgar) | 10-K, 10-Q, and 8-K filings from 2015–2016 and 2021–2025 |

Each run also saves a `metadata.json` describing every file it stored.

## How it works

```mermaid
flowchart LR
    A[Source<br/>lists items as it finds them] --> B[Bounded queue]
    B --> C[Workers<br/>download and validate]
    C --> D[(S3 or a local folder)]
```

Listing millions of SEC filings takes hours at the ten requests per second the SEC allows. Discovery and downloading therefore run at the same time: a source yields items as it finds them, and workers pick them up right away. The queue is bounded so that discovery can't run far ahead of the downloads.

Every source shares the code that is easy to get wrong ([`financial_text/downloader.py`](financial_text/downloader.py)):

- One rate limit covers both discovery and downloads.
- Timeouts, `429`s, and server errors are retried with exponential backoff. Permanent errors are not.
- A failed item is logged and skipped, and doesn't stop the run.
- Metadata is written even if a run is interrupted.

Adding a source means writing one class that lists items and says where each one is and goes. The [arXiv source](financial_text/sources/arxiv_papers.py) is a good example.

## Usage

Requires Python 3.12+.

```bash
git clone https://github.com/ChaseHikida/financial-text-pipeline.git
cd financial-text-pipeline
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"

export CONTACT_INFO="Your Name you@example.com"
python -m financial_text arxiv --limit 20 --output data
```

To store files in S3, set `S3_BUCKET` and leave out `--output`. Credentials come from the [standard AWS sources](https://boto3.amazonaws.com/v1/documentation/api/latest/guide/credentials.html). [`.env.example`](.env.example) lists every variable.

`pytest` runs the tests against a local server, so they need no network connection or AWS account.

## Limitations

- EDGAR's submissions endpoint lists only a company's most recent filings, at least a year's worth or 1,000. Older ones are in separate files that this doesn't read.
- An interrupted run starts over instead of resuming.
