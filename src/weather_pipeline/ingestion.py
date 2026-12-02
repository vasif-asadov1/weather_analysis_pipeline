import argparse
from dataclasses import replace
from datetime import date
import fcntl
import logging
import os
from pathlib import Path
import sqlite3
import requests

from .config import load_config, PROJECT_ROOT
from .planner import intervals, missing_intervals, make_batch
from .manifest import Manifest
from .quota import QuotaManager, estimate_weight, Deferred
from .scheduler import Scheduler
from .http_client import HttpClient
from .reference import load_reference
from .storage import checksum, publish
from .validation import validate_environment
from .reporting import report


def process(batch, root, raw, manifest, client):
    path = raw / batch.source / f'province_id={batch.province_id}' / batch.filename
    row = manifest.reserve(batch,path.relative_to(root))
    if row['status']=='validated':
        return
    if path.exists():
        raise RuntimeError(f'Unexpected existing path: {path}')
    manifest.state(batch.batch_id,'in_progress')
    try:
        content = client.get(batch.endpoint,batch.params,batch.batch_id,estimate_weight(batch))
        metadata = validate_environment(content,batch)
        manifest.prepared(batch.batch_id,checksum(content),len(content),metadata)
        publish(path,content)
        manifest.state(batch.batch_id,'validated')
        logging.info('Validated %s %s %s (%s bytes)',batch.source,batch.province_id,batch.filename,len(content))
    except Deferred as exc:
        manifest.state(batch.batch_id,'deferred',str(exc))
        raise
    except KeyboardInterrupt:
        # Keep prepared metadata if publication may have completed.
        if not path.exists():
            manifest.state(batch.batch_id,'interrupted')
        raise
    except Exception as exc:
        if not path.exists():
            manifest.state(batch.batch_id,'failed',str(exc))
        raise


def run(args):
    cfg = load_config()
    settings = cfg.ingestion
    logging.basicConfig(level=os.environ.get('LOG_LEVEL',settings.logging.level))
    sources = [args.source] if args.source else ['weather','air_quality']
    if args.command=='plan':
        for source in sources:
            if not getattr(cfg.sources,source).enabled:
                continue
            period = settings.historical.source_overrides.get(source,settings.historical)
            chunks = list(intervals(period.start_date,period.end_date,settings.batching.preferred_granularity))
            print(source, 'primary batches:',len(chunks)*len(cfg.provinces.active_province_ids),'hours per province:',sum(((b-a).days+1)*24 for a,b in chunks))
        return 0
    root = PROJECT_ROOT
    raw = root/settings.storage.raw_dir
    database = root/settings.storage.manifest_db
    database.parent.mkdir(parents=True,exist_ok=True)
    with (database.parent/'ingestion.lock').open('a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        with Manifest(database) as manifest, requests.Session() as session:
            manifest.reconcile(root)
            if args.command=='report':
                report(manifest)
                return 0
            client = HttpClient(session,settings,Scheduler(QuotaManager(manifest,settings.quota),settings.pacing))
            try:
                provinces = load_reference(raw/'reference/turkiyeapi/provinces.json',cfg.sources.reference,client,manifest)
                ids = cfg.provinces.active_province_ids
                if set(ids)-provinces.keys():
                    raise ValueError(f'Unknown province IDs: {set(ids)-provinces.keys()}')
                if args.command=='reference':
                    print('Reference provinces:',len(provinces),'Selected:',len(ids))
                    print('Selected regional distribution:',{r:sum(provinces[i]['region']==r for i in ids) for r in sorted({provinces[i]['region'] for i in ids})})
                    return 0
                if args.command=='pilot':
                    if args.province not in ids or not args.source or not args.start or not args.end:
                        raise ValueError('Pilot requires active province, source, start and end')
                    period = settings.historical.source_overrides.get(args.source,settings.historical)
                    if not period.start_date <= args.start <= args.end <= period.end_date:
                        raise ValueError('Pilot must be within configured interval')
                    jobs = [(args.source,args.province,args.start,args.end)]
                else:
                    jobs = []
                    for source in sources:
                        period = settings.historical.source_overrides.get(source,settings.historical)
                        for pid in ids:
                            for start,end in intervals(period.start_date,period.end_date,settings.batching.preferred_granularity):
                                jobs.append((source,pid,start,end))
                for source,pid,start,end in jobs:
                    spec = getattr(cfg.sources,source)
                    if not spec.enabled:
                        continue
                    batch = make_batch(source,provinces[pid],spec,start,end)
                    for a,b in missing_intervals(start,end,manifest.coverage(batch.signature)):
                        process(replace(batch,start=a,end=b),root,raw,manifest,client)
                return 0
            except Deferred as exc:
                logging.warning('%s',exc)
                return 2
            finally:
                report(manifest)


def main():
    parser = argparse.ArgumentParser(description='Sequential environmental ingestion')
    parser.add_argument('command',choices=['plan','reference','pilot','backfill','report'])
    parser.add_argument('--source',choices=['weather','air_quality'])
    parser.add_argument('--province',type=int)
    parser.add_argument('--start',type=date.fromisoformat)
    parser.add_argument('--end',type=date.fromisoformat)
    args=parser.parse_args()
    try:
        return run(args)
    except KeyboardInterrupt:
        print('Interrupted; resume with the same command.')
        return 130
    except (ValueError,RuntimeError,OSError,sqlite3.Error,requests.RequestException) as exc:
        logging.error('%s',exc)
        return 1


if __name__=='__main__':
    raise SystemExit(main())
