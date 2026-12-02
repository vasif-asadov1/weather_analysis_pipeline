
import math
import time


class Deferred(RuntimeError):
    pass


class QuotaWait(Deferred):
    def __init__(self, eligible_at, message):
        super().__init__(message)
        self.eligible_at = eligible_at


def estimate_weight(batch):
    # Estimated provider quota consumption.
    return math.ceil(
        max(1, len(batch.base_params["hourly"].split(",")) / 10)
        * max(1, batch.hours / 24 / 14)
    )


class QuotaManager:
    def __init__(self, manifest, config):
        self.manifest = manifest

        self.windows = [
            (60, config.per_minute),
            (3600, config.per_hour),
            (86400, config.per_day),
            (31 * 86400, config.per_month),
        ]

    def reserve(self, batch_id, weight):
        if weight < 0:
            raise ValueError("Request weight cannot be negative")

        db = self.manifest.db

        with db:
            db.execute("BEGIN IMMEDIATE")
            now = time.time()

            if self.manifest.control("blocked"):
                raise Deferred(
                    "Provider access blocked; investigate before resuming"
                )

            until = float(
                self.manifest.control("defer_until") or 0
            )

            if until > now:
                raise Deferred(
                    f"Provider deferral until Unix time {until:.0f}"
                )

            eligible_at = now
            reasons = []

            for seconds, limit in self.windows:
                if weight > limit:
                    raise ValueError(
                        f"Request weight {weight} exceeds "
                        f"quota limit {limit}"
                    )

                used = db.execute(
                    """
                    SELECT COALESCE(SUM(weight), 0)
                    FROM attempts
                    WHERE started > ?
                    """,
                    (now - seconds,),
                ).fetchone()[0]

                if used + weight <= limit:
                    continue

                required_release = used + weight - limit

                rows = db.execute(
                    """
                    SELECT started, weight
                    FROM attempts
                    WHERE started > ?
                    ORDER BY started, id
                    """,
                    (now - seconds,),
                ).fetchall()

                released = 0

                for started, previous_weight in rows:
                    released += previous_weight

                    if released >= required_release:
                        eligible_at = max(
                            eligible_at,
                            started + seconds,
                        )
                        break

                reasons.append(
                    f"{seconds}s window: "
                    f"{used}+{weight}>{limit}"
                )

            if reasons:
                raise QuotaWait(
                    eligible_at,
                    "; ".join(reasons),
                )

            cursor = db.execute(
                """
                INSERT INTO attempts(
                    batch_id,
                    started,
                    weight,
                    outcome
                )
                VALUES (?, ?, ?, 'reserved')
                """,
                (batch_id, now, weight),
            )

            return cursor.lastrowid

    def finish(self, attempt, status, outcome):
        with self.manifest.db:
            self.manifest.db.execute(
                """
                UPDATE attempts
                SET status = ?, outcome = ?
                WHERE id = ?
                """,
                (status, outcome, attempt),
            )
