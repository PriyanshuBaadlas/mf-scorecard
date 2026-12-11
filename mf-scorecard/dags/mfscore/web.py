"""HTTP session that retries temporary failures (timeouts, 429, 5xx) with growing waits."""
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from mfscore import config

_session = None


def session():
    global _session
    if _session is None:
        retry = Retry(
            total=config.HTTP_RETRIES,
            backoff_factor=config.HTTP_BACKOFF_SECONDS,
            status_forcelist=(429, 500, 502, 503, 504),
            allowed_methods=("GET",),
            raise_on_status=False,
        )
        _session = requests.Session()
        _session.headers["User-Agent"] = "mf-scorecard (course project)"
        _session.mount("https://", HTTPAdapter(max_retries=retry))
        _session.mount("http://", HTTPAdapter(max_retries=retry))
    return _session


def get(url, params=None):
    response = session().get(url, params=params, timeout=config.HTTP_TIMEOUT_SECONDS)
    response.raise_for_status()
    return response
