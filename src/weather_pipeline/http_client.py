import random
import time
from email.utils import parsedate_to_datetime
import requests
from .quota import Deferred


def retry_after(value):
    if not value:
        return 0
    try:
        return max(0,float(value))
    except ValueError:
        try:
            return max(0,parsedate_to_datetime(value).timestamp()-time.time())
        except (ValueError, TypeError, OverflowError):
            return 0


class HttpClient:
    def __init__(self, session, settings, scheduler):
        self.session = session
        self.settings = settings
        self.scheduler = scheduler

    def get(self, endpoint, params, batch_id, weight):
        cfg = self.settings
        for index in range(cfg.retry.max_attempts):
            attempt = self.scheduler.reserve(batch_id,weight)
            status = None
            wait = 0
            try:
                response = self.session.get(endpoint,params=params,timeout=(cfg.http.connect_timeout_seconds,cfg.http.read_timeout_seconds),allow_redirects=False)
                status = response.status_code
                if status == 200:
                    self.scheduler.quota.finish(attempt,status,'success')
                    return response.content
                wait = retry_after(response.headers.get('Retry-After'))
                self.scheduler.quota.finish(attempt,status,'http_error')
                if status in (401,403):
                    self.scheduler.quota.manifest.set_control('blocked',status)
                    raise Deferred(f'HTTP {status}: investigate access')
                if status == 429:
                    self.scheduler.quota.manifest.set_control('defer_until',time.time()+max(wait,86400))
                    raise Deferred('HTTP 429: ingestion deferred conservatively for at least 24 hours')
                if status not in (500,502,503,504):
                    raise RuntimeError(f'HTTP {status}: {response.text[:300]}')
                if wait > cfg.retry.max_delay_seconds:
                    self.scheduler.quota.manifest.set_control('defer_until',time.time()+wait)
                    raise Deferred('Long Retry-After received')
            except (requests.ConnectionError,requests.Timeout,requests.exceptions.ChunkedEncodingError) as exc:
                self.scheduler.quota.finish(attempt,status,type(exc).__name__)
            if index+1 == cfg.retry.max_attempts:
                raise RuntimeError(f'Retry limit reached, last status={status}')
            delay = min(cfg.retry.max_delay_seconds,cfg.retry.initial_delay_seconds*(2**index if cfg.retry.exponential_backoff else 1))
            if cfg.retry.jitter:
                delay = random.uniform(delay/2,delay)
            time.sleep(max(wait,delay))
