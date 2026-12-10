"""Locust load test for the model server (``POST /score`` and ``/score/batch``).

Example (model-server published on localhost:18000 by Docker Compose)::

    locust -f tests/load/locustfile.py --host http://localhost:18000 \
        --headless -u 50 -r 10 -t 2m --csv .cache/locust/score

Feature vectors come from random edits run through the production feature code, so the model
sees a mix of risky and harmless edits. Responses slower than ``WIKIPULSE_LOAD_SLA_MS`` (default 50 ms) count as failures.
"""

from __future__ import annotations

import os
import random
from datetime import UTC, datetime, timedelta
from typing import Any

from locust import HttpUser, between, task

from wikipulse.features import FEATURE_COLUMNS, WIKI_CODES, edit_features
from wikipulse.schemas import CleanEdit

SLA_MS = float(os.environ.get("WIKIPULSE_LOAD_SLA_MS", "50"))
WIKIS = list(WIKI_CODES)
UNSEEN = 604_800
COMMENTS = [
    "",
    "copyedit",
    "/* History */ expand",
    "Reverted edits by User_0001",
    "fix typo",
    "Undo revision",
]


def random_features(rng: random.Random) -> dict[str, float]:
    """One plausible feature vector, built with the production ``edit_features`` code path."""
    edit_type = "new" if rng.random() < 0.05 else "edit"
    len_old = 0 if edit_type == "new" else rng.randint(200, 80_000)
    len_new = (
        rng.randint(1, 5_000)
        if edit_type == "new"
        else max(0, len_old + rng.randint(-len_old, 5_000))
    )
    kind = rng.choices(["registered", "anonymous", "temporary"], weights=[70, 20, 10])[0]
    when = datetime.now(UTC) - timedelta(seconds=rng.randint(0, 3600))
    wiki = rng.choice(WIKIS)
    edit = CleanEdit(
        event_id="load",
        rc_id=1,
        wiki=wiki,
        rev_id=rng.randint(1, 10**9),
        rev_parent_id=0,
        page_title="Load test",
        namespace=0,
        edit_type=edit_type,
        user_hash="0" * 16,
        user_kind=kind,
        is_bot=False,
        is_minor=rng.random() < 0.2,
        len_old=len_old,
        len_new=len_new,
        comment=rng.choice(COMMENTS),
        event_time=when,
        received_at=when,
        schema_uri="/load/1.0.0",
    )
    features = edit_features(edit)
    user_1h = rng.randint(1, 30)
    page_1h = rng.randint(1, 10)
    features.update(
        user_edits_1h=float(user_1h),
        user_edits_24h=float(user_1h + rng.randint(0, 200)),
        page_edits_1h=float(page_1h),
        page_edits_24h=float(page_1h + rng.randint(0, 50)),
        page_distinct_users_24h=float(rng.randint(1, 20)),
        secs_since_user_last_edit=float(rng.choice([UNSEEN, rng.randint(1, 86_400)])),
        secs_since_page_last_edit=float(rng.choice([UNSEEN, rng.randint(1, 86_400)])),
    )
    return {name: features[name] for name in FEATURE_COLUMNS}


class ModelServerUser(HttpUser):
    """Mostly single scores (stream-scorer pattern) with occasional batches."""

    wait_time = between(0.01, 0.1)

    def on_start(self) -> None:
        self.rng = random.Random()
        self.client.get("/ready", name="/ready")

    def _payload(self) -> dict[str, Any]:
        return {
            "wiki": self.rng.choice(WIKIS),
            "rev_id": self.rng.randint(1, 10**9),
            "features": random_features(self.rng),
        }

    @task(10)
    def score(self) -> None:
        with self.client.post(
            "/score", json=self._payload(), name="/score", catch_response=True
        ) as resp:
            if resp.status_code != 200:
                resp.failure(f"HTTP {resp.status_code}")
            elif not 0.0 <= resp.json()["score"] <= 1.0:
                resp.failure("score out of range")
            elif resp.elapsed.total_seconds() * 1000 > SLA_MS:
                resp.failure(f"slower than {SLA_MS:.0f} ms")
            else:
                resp.success()

    @task(1)
    def score_batch(self) -> None:
        items = [self._payload() for _ in range(50)]
        with self.client.post(
            "/score/batch", json={"items": items}, name="/score/batch", catch_response=True
        ) as resp:
            if resp.status_code != 200 or len(resp.json()["results"]) != len(items):
                resp.failure(f"HTTP {resp.status_code}")
            else:
                resp.success()
