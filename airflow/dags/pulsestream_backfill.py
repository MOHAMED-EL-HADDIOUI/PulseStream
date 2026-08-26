"""PulseStream backfill DAG: manual trigger, regenerates + loads a sample corpus.

Schedule: None (manually triggered only).

Task graph:
    generate_samples -> load_samples

Parameters (set at trigger time):
    dir   -- writable directory for the generated CSV corpus
             (default /tmp/pulsestream_backfill; /opt/pulsestream is mounted
             read-only in the Airflow containers, so scripts/generate_samples.py
             cannot write there -- we reuse its generator functions instead and
             write into this directory)
    topic -- raw topic to load into: raw.events | raw.transactions

Only the corpus file matching the selected topic is generated, because
scripts/batch_csv_loader.py loads every .csv it finds in --dir into the same
topic and mixed files would not match a single Avro schema.
"""

from __future__ import annotations

import logging
import random
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

from airflow import DAG

log = logging.getLogger("pulsestream.backfill")

WORKDIR = "/opt/pulsestream"
DAYS = 7

# topic -> (generator fn name, output filename, kwargs)
GENERATORS: dict[str, tuple[str, str, dict[str, Any]]] = {
    "raw.events": ("gen_events", "events.csv", {"per_day": 6000, "device_count": 500}),
    "raw.transactions": ("gen_transactions", "transactions.csv", {"per_day": 3000}),
}

default_args = {
    "owner": "pulsestream",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="pulsestream_backfill",
    description="Manual backfill: generate N days of samples and load them into a raw topic",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args=default_args,
    params={
        "dir": "/tmp/pulsestream_backfill",
        "topic": "raw.events",
    },
    tags=["pulsestream", "backfill", "manual"],
) as dag:

    def _generate_samples(**context: Any) -> str:
        """Deterministically regenerate a 7-day corpus into params.dir.

        Reuses scripts/generate_samples.py's generator functions (same seed=7,
        same distributions) because the script itself writes into the repo,
        which is mounted read-only inside the Airflow containers.
        """
        params = context["params"]
        out_dir = Path(params["dir"])
        topic = params["topic"]
        if topic not in GENERATORS:
            raise ValueError(f"unsupported topic {topic!r}; choose one of {sorted(GENERATORS)}")

        out_dir.mkdir(parents=True, exist_ok=True)
        # Remove stale corpus files so batch_csv_loader never mixes schemas.
        for stale in list(out_dir.glob("*.csv")) + list(out_dir.glob("*.jsonl")):
            stale.unlink()

        import scripts.generate_samples as gs

        fn_name, filename, kwargs = GENERATORS[topic]
        generator = getattr(gs, fn_name)
        rng = random.Random(7)
        target = out_dir / filename
        generator(target, DAYS, rng=rng, **kwargs)
        log.info("generated %d-day corpus: %s", DAYS, target)
        return str(target)

    generate_samples = PythonOperator(
        task_id="generate_samples",
        python_callable=_generate_samples,
        doc_md=f"Generate {DAYS} days of deterministic samples (seed=7) for the "
        "selected topic into params.dir.",
    )

    load_samples = BashOperator(
        task_id="load_samples",
        bash_command=(
            "python scripts/batch_csv_loader.py --dir {{ params.dir }} --topic {{ params.topic }}"
        ),
        cwd=WORKDIR,
        doc_md="Stream the generated CSV corpus into the selected raw topic via "
        "the batch->stream bridge (Avro-framed through the Schema Registry).",
    )

    generate_samples >> load_samples
