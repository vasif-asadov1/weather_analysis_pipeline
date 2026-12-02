from datetime import date
import json
import pytest
from weather_pipeline.planner import intervals, missing_intervals, Batch
from weather_pipeline.storage import publish, checksum, file_checksum
from weather_pipeline.validation import validate_environment
from weather_pipeline.quota import estimate_weight, QuotaManager, Deferred
from weather_pipeline.manifest import Manifest
from weather_pipeline.config import ProvinceConfig, Quota


def test_intervals():
    assert list(intervals(date(2020,12,31),date(2021,1,2))) == [(date(2020,12,31),date(2020,12,31)),(date(2021,1,1),date(2021,1,2))]
    assert len(list(intervals(date(2018,1,1),date(2026,10,25))))==9


def test_coverage():
    assert list(missing_intervals(date(2020,1,1),date(2020,1,5),[(date(2020,1,2),date(2020,1,4))]))==[(date(2020,1,1),date(2020,1,1)),(date(2020,1,5),date(2020,1,5))]


def test_no_overwrite(tmp_path):
    path=tmp_path/'a.json'
    publish(path,b'{}')
    with pytest.raises(FileExistsError):
        publish(path,b'[]')
    assert file_checksum(path)==checksum(b'{}')


def test_duplicate_provinces():
    with pytest.raises(ValueError):
        ProvinceConfig(active_province_ids=[6,6])


def test_quota_restart(tmp_path):
    path=tmp_path/'db.sqlite3'
    config=Quota(per_minute=2,per_hour=10,per_day=20,per_month=30)
    with Manifest(path) as m:
        QuotaManager(m,config).reserve('x',2)
    with Manifest(path) as m:
        with pytest.raises(Deferred):
            QuotaManager(m,config).reserve('y',1)


def test_environment():
    day=date(2020,1,1)
    batch=Batch('air_quality',6,'Ankara',day,day,'https://example.com',{'hourly':'pm10'})
    obj={'latitude':40,'longitude':33,'timezone':'GMT','utc_offset_seconds':0,'hourly_units':{'pm10':'μg/m³'},'hourly':{'time':[f'2020-01-01T{i:02}:00' for i in range(24)],'pm10':[None]*24}}
    assert validate_environment(json.dumps(obj).encode(),batch)['metrics']['pm10']['null']==24
    obj['hourly']['time'][1]=obj['hourly']['time'][0]
    with pytest.raises(ValueError):
        validate_environment(json.dumps(obj).encode(),batch)
    assert estimate_weight(batch)==1
