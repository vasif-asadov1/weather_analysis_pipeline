from datetime import datetime, time, timedelta
import json
import math

WEATHER_UNITS = {'temperature_2m':'°C','relative_humidity_2m':'%','dew_point_2m':'°C','rain':'mm','precipitation':'mm','snowfall':'cm','wind_speed_10m':'km/h','wind_direction_10m':'°','pressure_msl':'hPa','surface_pressure':'hPa','cloud_cover':'%','shortwave_radiation':'W/m²','sunshine_duration':'s','weather_code':'wmo code'}


def number(value):
    return type(value) in (int, float) and math.isfinite(value)


def coordinates(lat, lon):
    if not number(lat) or not number(lon) or not -90 <= lat <= 90 or not -180 <= lon <= 180:
        raise ValueError('Invalid coordinates')


def parse(content):
    def reject(value):
        raise ValueError(f'Nonstandard JSON constant: {value}')
    return json.loads(content, parse_constant=reject)


def validate_environment(content, batch):
    obj = parse(content)
    if not isinstance(obj, dict) or obj.get('error'):
        raise ValueError('Unexpected API response')
    coordinates(obj.get('latitude'), obj.get('longitude'))
    if obj.get('utc_offset_seconds') != 0 or obj.get('timezone') not in ('UTC', 'GMT', 'Etc/UTC', 'Etc/GMT'):
        raise ValueError('Unexpected timezone')
    hourly, units = obj.get('hourly'), obj.get('hourly_units')
    if not isinstance(hourly, dict) or not isinstance(units, dict):
        raise ValueError('Missing hourly data or units')
    timestamps = hourly.get('time')
    if not isinstance(timestamps, list) or len(timestamps) != batch.hours:
        raise ValueError('Unexpected timestamp count')
    first = datetime.combine(batch.start, time())
    for i, stamp in enumerate(timestamps):
        if stamp != (first + timedelta(hours=i)).isoformat(timespec='minutes'):
            raise ValueError(f'Timestamp mismatch at index {i}: {stamp}')
    metrics = {}
    for field in batch.base_params['hourly'].split(','):
        values = hourly.get(field)
        if not isinstance(values, list) or len(values) != batch.hours:
            raise ValueError(f'Invalid array: {field}')
        expected = WEATHER_UNITS.get(field) if batch.source == 'weather' else 'μg/m³'
        unit = units.get(field)
        if not isinstance(unit, str) or not expected or unit.casefold().replace('µ','μ') != expected.casefold().replace('µ','μ'):
            raise ValueError(f'Unexpected unit for {field}: {unit}')
        if any(v is not None and not number(v) for v in values):
            raise ValueError(f'Invalid measurement: {field}')
        nonnull = sum(v is not None for v in values)
        metrics[field] = {'expected': batch.hours, 'actual': len(values), 'non_null': nonnull, 'null': len(values)-nonnull, 'unit':unit}
    return {'hours': len(timestamps), 'latitude': obj['latitude'], 'longitude': obj['longitude'], 'metrics': metrics, 'extra_fields': sorted(set(hourly) - set(metrics) - {'time'})}
