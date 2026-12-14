"""Automatic data refresh, tracking and model training."""
import json
import logging
import shutil
import time

from .store import Store
from .locking import pipeline_lock
from .model import Predictor, train, ARTIFACTS
from .tracking import capture
from .ingest import Importer

TRACK_INTERVAL = 600
REFRESH_INTERVAL = 86400
TRAIN_INTERVAL = 86400
MIN_FREE_MB = 150

SPORTS = ['football', 'basketball', 'tennis']


def load_state(path):
    try:
        return json.loads(path.read_text())
    except (OSError, ValueError):
        return {}


def save_state(path, state):
    temp = path.with_suffix('.tmp')
    temp.write_text(json.dumps(state))
    temp.replace(path)


def free_mb(store):
    return shutil.disk_usage(
        store.path.parent
    ).free / (1024 * 1024)


def active_manifest(sport):
    try:
        folder = ARTIFACTS / sport
        version = json.loads(
            (folder / 'active.json').read_text()
        )['version']

        return json.loads(
            (folder / version / 'manifest.json').read_text()
        )
    except (OSError, ValueError, KeyError):
        return {}


def cycle(store):
    with pipeline_lock():
        importer = Importer(store)

        importer.job(
            'football:upcoming',
            importer.fixtures
        )

        store.settle()

        return capture(store, Predictor(store))


def maintenance(store):
    path = store.path.parent / 'worker_state.json'

    with pipeline_lock():
        state = load_state(path)
        now = time.time()

        if free_mb(store) < MIN_FREE_MB:
            logging.warning(
                'Maintenance skipped: low disk space'
            )
            return

        if now - state.get('last_refresh', 0) >= REFRESH_INTERVAL:
            logging.info('Starting full data refresh')

            state['last_refresh'] = now
            save_state(path, state)

            importer = Importer(store)
            importer.refresh(include_xg=True)

            store.settle()
            logging.info('Full refresh cycle completed')

        for sport in SPORTS:
            key = 'last_train_' + sport

            if now - state.get(key, 0) < TRAIN_INTERVAL:
                continue

            if free_mb(store) < MIN_FREE_MB:
                logging.warning(
                    'Training skipped: low disk space'
                )
                break

            state[key] = time.time()
            save_state(path, state)

            try:
                manifest = active_manifest(sport)

                if manifest.get('data_version') == store.version(sport):
                    logging.info(
                        '%s: data unchanged; training skipped',
                        sport
                    )
                    continue

                logging.info(
                    'Starting model training: %s',
                    sport
                )

                result = train(
                    store,
                    sport,
                    iterations=220
                )

                logging.info(
                    '%s: new model activated: %s',
                    sport,
                    result['version']
                )

            except Exception:
                logging.exception(
                    '%s: training failed',
                    sport
                )


def main():
    logging.basicConfig(level=logging.INFO)

    store = Store()

    logging.info('Automatic Sportslab worker started')

    while True:
        try:
            logging.info(
                'Tracking cycle: %s',
                cycle(store)
            )
        except Exception:
            logging.exception('Tracking cycle failed')

        try:
            maintenance(store)
        except Exception:
            logging.exception('Maintenance cycle failed')

        time.sleep(TRACK_INTERVAL)


if __name__ == '__main__':
    main()
# Enable Railway automatic deployment
# Railway auto deploy test
