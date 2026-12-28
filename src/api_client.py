"""Small REST client with retries and an honest fallback to a bundled sample file."""
import json
import os
import time


def fetch_users(url, timeout=30, retries=3, fallback_path=None):
    """Return (records, source) where source is 'api' or 'fallback_file'.

    The source is returned so the pipeline can log where the data really came from.
    """
    import requests  # imported here so the module loads even where requests is missing

    last_error = None
    for attempt in range(retries):
        try:
            response = requests.get(url, timeout=timeout)
            response.raise_for_status()
            return response.json(), 'api'
        except Exception as exc:  # network errors, HTTP errors, bad JSON
            last_error = exc
            time.sleep(2 ** attempt)

    if fallback_path and os.path.exists(fallback_path):
        with open(fallback_path) as f:
            return json.load(f), 'fallback_file'
    raise RuntimeError(f'API call failed after {retries} attempts: {last_error}')
