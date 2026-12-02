
import logging
import random
import time
from datetime import datetime

from .quota import QuotaWait


class Scheduler:
    def __init__(self, quota, pacing):
        self.quota = quota
        self.pacing = pacing

    def reserve(self, batch_id, weight):
        last = self.quota.manifest.db.execute(
            "SELECT MAX(started) FROM attempts"
        ).fetchone()[0]

        if last is not None:
            delay = random.uniform(
                self.pacing.min_interval_seconds,
                self.pacing.max_interval_seconds,
            )

            time.sleep(
                max(0, last + delay - time.time())
            )

        while True:
            try:
                return self.quota.reserve(batch_id, weight)

            except QuotaWait as exc:
                resume_at = exc.eligible_at + 1

                wait_seconds = max(
                    1,
                    resume_at - time.time(),
                )

                logging.warning(
                    "Quota reached: %s",
                    exc,
                )

                logging.info(
                    "Automatically waiting %.1f seconds. "
                    "Expected resume: %s",
                    wait_seconds,
                    datetime.fromtimestamp(
                        resume_at
                    ).astimezone().isoformat(
                        timespec="seconds"
                    ),
                )

                time.sleep(wait_seconds)

                logging.info(
                    "Quota wait completed. "
                    "Rechecking availability."
                )
