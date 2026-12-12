'''
Read and write Snappy Parquet frames in s3://seattle-x-persona/{bronze,silver,gold}
on the local AWS emulator.
'''

from __future__ import annotations

import configparser
import os
from pathlib import Path
from urllib.parse import urlparse

import pandas as pd
import pyarrow.fs as pafs

DEFAULT_ENDPOINT = 'https://127.0.0.1:9297'
DEFAULT_REGION = 'us-east-1'
BUCKET = 'seattle-x-persona'
EMULATOR_DIR = Path.home() / '.aws' / 'emulator' / '9297'
DEFAULT_CA = EMULATOR_DIR / 'ca.pem'
DEFAULT_CREDENTIALS = EMULATOR_DIR / 'emulator_credentials'


def _clean(value: str | None) -> str:
    if not value:
        return ''
    value = value.strip()
    if len(value) >= 2 and value[0] == value[-1] and value[0] in {'"', "'"}:
        return value[1:-1]
    return value


def _endpoint() -> str:
    '''
    Emulator URL. Port 4566 is a leftover LocalStack setting and is ignored.
    '''
    url = _clean(os.environ.get('AWS_ENDPOINT_URL'))
    if not url:
        return DEFAULT_ENDPOINT
    parsed = urlparse(url if '://' in url else f'https://{url}')
    if parsed.port == 4566:
        return DEFAULT_ENDPOINT
    return url


def _ca_path() -> str:
    return _clean(os.environ.get('AWS_CA_BUNDLE')) or str(DEFAULT_CA)


def _region() -> str:
    return (
        _clean(os.environ.get('AWS_DEFAULT_REGION'))
        or _clean(os.environ.get('AWS_REGION'))
        or DEFAULT_REGION
    )


def _credentials() -> tuple[str, str, str | None]:
    '''
    Prefer real environment keys. The placeholder pair test/test is ignored
    because the emulator regenerates keys on each start.
    '''
    key = _clean(os.environ.get('AWS_ACCESS_KEY_ID'))
    secret = _clean(os.environ.get('AWS_SECRET_ACCESS_KEY'))
    token = _clean(os.environ.get('AWS_SESSION_TOKEN')) or None
    if key and secret and key != 'test' and secret != 'test':
        return key, secret, token
    return _read_emulator_credentials()


def _read_emulator_credentials() -> tuple[str, str, str | None]:
    path = DEFAULT_CREDENTIALS
    if not path.is_file():
        raise FileNotFoundError(
            f'AWS emulator credentials not found at {path}. '
            'Start the emulator, or set AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY.'
        )
    parser = configparser.ConfigParser()
    if not parser.read(path) or not parser.sections():
        raise ValueError(f'Could not read emulator credentials from {path}')
    section = 'default' if parser.has_section('default') else parser.sections()[0]
    key = parser.get(section, 'aws_access_key_id').strip()
    secret = parser.get(section, 'aws_secret_access_key').strip()
    token = parser.get(section, 'aws_session_token', fallback='').strip() or None
    return key, secret, token


def storage_options() -> dict:
    '''
    Keyword arguments for pyarrow.fs.S3FileSystem.

    pandas forwards a storage_options dict on s3:// paths to fsspec, so callers
    pass these through a PyArrow filesystem instead.
    '''
    endpoint = _endpoint()
    parsed = urlparse(endpoint if '://' in endpoint else f'https://{endpoint}')
    scheme = parsed.scheme or 'https'
    host = parsed.hostname or '127.0.0.1'
    endpoint_override = f'{host}:{parsed.port}' if parsed.port else host
    key, secret, token = _credentials()
    options = {
        'endpoint_override': endpoint_override,
        'scheme': scheme,
        'region': _region(),
        'tls_ca_file_path': _ca_path(),
        'access_key': key,
        'secret_key': secret,
    }
    if token:
        options['session_token'] = token
    return options


def _filesystem(*, allow_bucket_creation: bool) -> pafs.S3FileSystem:
    options = storage_options()
    ca = Path(options['tls_ca_file_path'])
    if not ca.is_file():
        raise FileNotFoundError(
            f'AWS emulator CA bundle not found at {ca}. '
            'Start the emulator, or set AWS_CA_BUNDLE.'
        )
    return pafs.S3FileSystem(allow_bucket_creation=allow_bucket_creation, **options)


def _object_path(url: str) -> str:
    if url.startswith('s3://'):
        return url[len('s3://'):]
    return url


def ensure_bucket() -> None:
    '''
    Create s3://seattle-x-persona when the emulator account is still empty.
    '''
    filesystem = _filesystem(allow_bucket_creation=True)
    try:
        info = filesystem.get_file_info(BUCKET)
        missing = info.type == pafs.FileType.NotFound
    except OSError:
        missing = True
    if missing:
        filesystem.create_dir(BUCKET)


def write_frame(df: pd.DataFrame, url: str) -> None:
    ensure_bucket()
    df.to_parquet(
        _object_path(url),
        engine='pyarrow',
        compression='snappy',
        index=False,
        filesystem=_filesystem(allow_bucket_creation=False),
    )


def read_frame(url: str) -> pd.DataFrame:
    '''
    Read one Parquet object. A missing object raises, matching the old
    missing-csv behavior so callers can keep their try/except.
    '''
    return pd.read_parquet(
        _object_path(url),
        engine='pyarrow',
        filesystem=_filesystem(allow_bucket_creation=False),
    )
