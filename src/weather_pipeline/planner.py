from calendar import monthrange
from datetime import date, timedelta
from dataclasses import dataclass
import hashlib
import json

DAY = timedelta(days=1)


def intervals(start, end, granularity='yearly'):
    if start > end:
        raise ValueError('Invalid interval')
    while start <= end:
        if granularity == 'yearly':
            last = date(start.year, 12, 31)
        elif granularity == 'monthly':
            last = date(start.year, start.month, monthrange(start.year, start.month)[1])
        elif granularity == 'weekly':
            last = start + timedelta(days=6)
        else:
            raise ValueError('Unknown granularity')
        last = min(last, end)
        yield start, last
        start = last + DAY


def missing_intervals(start, end, coverage):
    cursor = start
    for a, b in sorted(coverage):
        if b < cursor or a > end:
            continue
        if a > cursor:
            yield cursor, min(end, a - DAY)
        cursor = max(cursor, b + DAY)
        if cursor > end:
            return
    if cursor <= end:
        yield cursor, end


def fingerprint(data):
    return hashlib.sha256(json.dumps(data, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


@dataclass(frozen=True)
class Batch:
    source: str
    province_id: int
    province_name: str
    start: date
    end: date
    endpoint: str
    base_params: dict

    @property
    def params(self):
        return dict(self.base_params, start_date=self.start.isoformat(), end_date=self.end.isoformat())

    @property
    def signature(self):
        return fingerprint([self.source, self.province_id, self.endpoint, self.base_params])

    @property
    def batch_id(self):
        return fingerprint([self.signature, self.start.isoformat(), self.end.isoformat()])

    @property
    def hours(self):
        return ((self.end - self.start).days + 1) * 24

    @property
    def filename(self):
        return f'{self.start}_{self.end}.json'


def make_batch(source, province, settings, start, end):
    return Batch(source, province['id'], province['name'], start, end, str(settings.endpoint), {
        'latitude': province['latitude'], 'longitude': province['longitude'],
        settings.model_parameter: settings.model, 'timezone': settings.timezone,
        'hourly': ','.join(settings.hourly_variables),
    })
