import json


def report(manifest):
    for row in manifest.db.execute('SELECT source,status,COUNT(*) AS batches,COALESCE(SUM(size_bytes),0) AS bytes FROM batches GROUP BY source,status'):
        print(dict(row))
    print('Attempts and estimated weight:',tuple(manifest.db.execute('SELECT COUNT(*),COALESCE(SUM(weight),0) FROM attempts').fetchone()))
    for row in manifest.db.execute("SELECT source,province_id,start_date,end_date,metadata FROM batches WHERE status='validated'"):
        metadata = json.loads(row['metadata'])
        for field, stats in metadata['metrics'].items():
            if stats['null']:
                print(f"Missing values: {row['source']} {row['province_id']} {row['start_date']} {row['end_date']} {field}: {stats['null']}/{stats['actual']}")
