"""Appels HTTP : retry, backoff, respect de Retry-After. Ne connaît pas la base."""
import logging
import random
import time

import requests

log = logging.getLogger(__name__)

RETRYABLE = {429, 500, 502, 503, 504}
TIMEOUT = 10
MAX_ATTEMPTS = 5
BASE = 1.0
CAP = 60.0


class PermanentError(Exception):
    """Erreur définitive (4xx, réponse invalide) : inutile de réessayer."""


def backoff(attempt: int, base: float = BASE, cap: float = CAP) -> float:
    """1 s, 2 s, 4 s... plafonné, plus un jitter aléatoire."""
    return min(cap, base * 2 ** (attempt - 1)) + random.uniform(0, 0.5)


def retry_delay(resp: requests.Response, attempt: int) -> float:
    """Écoute Retry-After s'il est présent, sinon backoff exponentiel."""
    retry_after = resp.headers.get("Retry-After")
    if retry_after:
        try:
            return min(CAP, float(retry_after))
        except ValueError:
            pass
    return backoff(attempt)


def get_with_retry(session: requests.Session, url: str,
                   max_attempts: int = MAX_ATTEMPTS, **kwargs) -> requests.Response:
    """GET avec retry sur erreurs réseau, 429 et 5xx. Les autres 4xx lèvent PermanentError."""
    for attempt in range(1, max_attempts + 1):
        try:
            resp = session.get(url, timeout=TIMEOUT, **kwargs)
        except (requests.ConnectionError, requests.Timeout) as e:
            if attempt == max_attempts:
                raise
            delay = backoff(attempt)
            log.warning("réseau (%s), tentative %d/%d, attente %.1f s",
                        type(e).__name__, attempt, max_attempts, delay)
            time.sleep(delay)
            continue
        if resp.status_code < 400:
            return resp
        if resp.status_code in RETRYABLE:
            if attempt == max_attempts:
                resp.raise_for_status()
            delay = retry_delay(resp, attempt)
            log.warning("HTTP %d, tentative %d/%d, attente %.1f s",
                        resp.status_code, attempt, max_attempts, delay)
            time.sleep(delay)
            continue
        raise PermanentError(f"HTTP {resp.status_code} sur {url} : {resp.text[:200]}")
