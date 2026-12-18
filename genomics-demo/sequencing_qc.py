"""
Sequencing QC pipeline: a small Prefect demo. All data is synthetic.

    extract (x3 sequencers) -> validate (x3) -> combine -> coverage_by_hub + flag_low_coverage
                                                        -> load -> publish_report

Run it locally:   python sequencing_qc.py
Deploy it:        python sequencing_qc.py deploy   (or: prefect deploy --all, using prefect.yaml)
"""

import random
import sys
import time

from prefect import flow, task
from prefect.artifacts import create_markdown_artifact
from prefect.schedules import Cron

SEQUENCERS = ["novaseq-01", "novaseq-02", "novaseq-03"]
HUBS = ["North Thames", "Central and South", "North West", "East", "South West"]


# A task is just a Python function with a decorator.
# Retries, timeouts, caching etc. are arguments, not extra code.
@task(retries=3, retry_delay_seconds=2)
def extract(sequencer: str) -> list[dict]:
    """Pull today's per-sample QC metrics from one sequencer."""
    time.sleep(random.uniform(1, 3))  # pretend to call an API / database
    if random.random() < 0.2:
        raise ConnectionError(f"{sequencer} timed out")  # Prefect retries this for us
    rows = [
        {
            "sequencer": sequencer,
            "sample": f"SYN-{random.randint(0, 999_999):06d}",  # synthetic ID
            "hub": random.choice(HUBS),
            "coverage": round(random.gauss(38, 6), 1),  # mean depth, x
        }
        for _ in range(random.randint(80, 120))
    ]
    # The rows stay in this process. What reaches Prefect is what we choose
    # to log: a count, not the sample identifiers.
    print(f"Extracted {len(rows)} samples from {sequencer}")
    return rows


@task
def validate(rows: list[dict]) -> list[dict]:
    """Drop anything that fails basic checks."""
    time.sleep(1)
    good = [r for r in rows if r["coverage"] > 0]
    print(f"{len(good)}/{len(rows)} samples passed validation")
    return good


@task
def combine(batches: list[list[dict]]) -> list[dict]:
    """Merge the validated batches into one dataset."""
    return [row for batch in batches for row in batch]


@task
def coverage_by_hub(rows: list[dict]) -> dict[str, float]:
    """Mean coverage per Genomic Laboratory Hub."""
    time.sleep(2)
    by_hub: dict[str, list[float]] = {}
    for r in rows:
        by_hub.setdefault(r["hub"], []).append(r["coverage"])
    return {hub: round(sum(v) / len(v), 1) for hub, v in by_hub.items()}


@task
def flag_low_coverage(rows: list[dict], min_coverage: float) -> list[dict]:
    """Anything under the minimum depth goes back for re-sequencing."""
    time.sleep(2)
    flagged = [r for r in rows if r["coverage"] < min_coverage]
    print(f"Flagged {len(flagged)} samples under {min_coverage:g}x")
    return flagged


@task
def load(means: dict[str, float], flagged: list[dict]) -> int:
    """Write results to the warehouse."""
    time.sleep(1)
    return len(means) + len(flagged)


@task
def publish_report(means: dict[str, float], flagged: list[dict], rows_loaded: int):
    """Publish a summary that shows up in the Prefect UI (Artifacts tab)."""
    # Aggregates only: the artifact is stored by Prefect, so no sample IDs go in it.
    table = "\n".join(f"| {h} | {v:.1f}x |" for h, v in sorted(means.items()))
    create_markdown_artifact(
        key="sequencing-qc-report",
        description="Sequencing QC summary",
        markdown=(
            "# Sequencing QC\n\n"
            f"| Hub | Mean coverage |\n|---|---|\n{table}\n\n"
            f"**{len(flagged)}** samples flagged for re-sequencing. "
            f"**{rows_loaded}** rows loaded."
        ),
    )


# A flow is the entrypoint: also just a decorated function.
# Its arguments become parameters you can change per run in the UI.
@flow(name="sequencing-qc", log_prints=True)
def sequencing_qc(min_coverage: float = 30):
    # .submit() runs tasks concurrently; passing results between tasks
    # is what draws the dependency graph. No DAG definition needed.
    validated = [validate.submit(extract.submit(s)) for s in SEQUENCERS]
    rows = combine.submit(validated)

    means = coverage_by_hub.submit(rows)
    flagged = flag_low_coverage.submit(rows, min_coverage)

    loaded = load.submit(means, flagged)
    publish_report.submit(means, flagged, loaded).wait()


if __name__ == "__main__":
    if sys.argv[1:] == ["deploy"]:
        # Deployment = this flow + where the code lives + where it runs + when.
        flow.from_source(
            source="https://github.com/mthatt/mihir-demos.git",
            entrypoint="genomics-demo/sequencing_qc.py:sequencing_qc",
        ).deploy(
            name="sequencing-qc-ecs",
            work_pool_name="my-ecs-pool-new",
            image="prefecthq/prefect:3-python3.12",
            build=False,
            schedule=Cron("0 * * * *", timezone="Europe/London"),  # hourly
            parameters={"min_coverage": 30},
            tags=["demo"],
        )
    else:
        sequencing_qc()
