"""Places to store downloads."""

import asyncio
from pathlib import Path

import boto3


class S3Storage:
    """Store files in an S3 bucket, with credentials from the standard AWS sources."""

    def __init__(self, bucket: str) -> None:
        self._bucket = bucket
        self._client = boto3.client('s3')

    async def put(self, key: str, content: bytes) -> None:
        await asyncio.to_thread(self._client.put_object, Bucket=self._bucket, Key=key, Body=content)


class LocalStorage:
    """Store files in a directory."""

    def __init__(self, root: str | Path) -> None:
        self._root = Path(root)

    async def put(self, key: str, content: bytes) -> None:
        path = self._root / key
        path.parent.mkdir(parents=True, exist_ok=True)
        await asyncio.to_thread(path.write_bytes, content)
