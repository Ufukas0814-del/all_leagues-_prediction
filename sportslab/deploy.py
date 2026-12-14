
"""Initialize a hosted instance from public deployment assets before WSGI starts."""
import gzip
import json
import hashlib
import shutil
from .store import Store, ROOT
from .model import ARTIFACTS, SCHEMA


def prepare():
    bundle = ROOT / 'deployment'
    store = Store()

    from .player_bundle import import_bundle

    if (bundle / 'players.json.gz').exists():
        imported = import_bundle(store, bundle / 'players.json.gz')
        print(f'Public player seed: {imported} new/updated rows', flush=True)

    metadata = bundle / 'snapshot.json'
    snapshot = json.loads(metadata.read_text(encoding='utf-8')) if metadata.exists() else None

    with store.connect() as c:
        existing = {
            r['id']: r['updated_at']
            for r in c.execute('SELECT id,updated_at FROM matches')
        }

    records = []
    stamps = {}

    with gzip.open(bundle / 'matches.jsonl.gz', 'rt', encoding='utf-8') as f:
        for line in f:
            entry = json.loads(line)
            record = entry.get('match', entry)
            stamp = entry.get('updated_at') or (
                snapshot['created_at'] if snapshot else None
            )

            if record['id'] not in existing or (
                stamp and stamp > existing[record['id']]
            ):
                records.append(record)
                if stamp:
                    stamps[record['id']] = stamp

    changed = store.upsert(records, observed_at=stamps)

    store.log_import(
        'deployment:public-seed',
        'ok',
        len(records),
        f'{changed} new/corrected records; newer live data and private journals retained'
    )

    for sport in ['football', 'basketball', 'tennis']:
        source = bundle / 'models' / sport
        pointer = ARTIFACTS / sport / 'active.json'

        version = json.loads(
            (source / 'active.json').read_text()
        )['version']

        bundled_manifest = json.loads(
            (source / version / 'manifest.json').read_text()
        )

        if pointer.exists():
            try:
                current_version = json.loads(
                    pointer.read_text()
                )['version']

                current = pointer.parent / current_version

                manifest = json.loads(
                    (current / 'manifest.json').read_text()
                )

                checksum = hashlib.sha256(
                    (current / 'models.joblib').read_bytes()
                ).hexdigest()

                if (
                    manifest['schema'] == SCHEMA
                    and manifest['sport'] == sport
                    and manifest['version'] == current_version
                    and checksum == manifest['artifact_sha256']
                    and manifest['calibrated_through']
                    >= bundled_manifest['calibrated_through']
                ):
                    print(
                        f'{sport}: existing validated model retained: {current_version}',
                        flush=True
                    )
                    continue

            except (OSError, ValueError, KeyError, TypeError):
                print(
                    f'{sport}: restoring bundled model',
                    flush=True
                )

        target = ARTIFACTS / sport / version
        target.mkdir(parents=True, exist_ok=True)

        for name in ['models.joblib', 'manifest.json']:
            shutil.copyfile(
                source / version / name,
                target / name
            )

        temp = pointer.with_suffix('.deploy.tmp')
        temp.write_text(
            json.dumps({'version': version}),
            encoding='utf-8'
        )
        temp.replace(pointer)

        print(f'{sport}: bundled model installed', flush=True)

    print('Matchday deployment assets ready', flush=True)


if __name__ == '__main__':
    prepare()
