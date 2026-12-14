"""
Daily transactions pipeline: a small Prefect demo.

    extract (x3 sources) -> validate (x3) -> combine -> summarise + flag_suspicious
                                                     -> load -> publish_report

Run it locally:   python daily_transactions.py
Deploy it:        python daily_transactions.py deploy   (or: prefect deploy --all, using prefect.yaml)
"""

import random
import sys
import time

from prefect import flow, task
from prefect.artifacts import create_markdown_artifact
from prefect.schedules import Cron

SOURCES = ["core-banking", "cards", "payments"]
BRANCHES = ["Auckland", "Wellington", "Christchurch", "Hamilton"]


# A task is just a Python function with a decorator.
# Retries, timeouts, caching etc. are arguments, not extra code.
@task(retries=3, retry_delay_seconds=2)
def extract(source: str) -> list[dict]:
    """Pull today's transactions from one source system."""
    time.sleep(random.uniform(1, 3))  # pretend to call an API / database
    if random.random() < 0.2:
        raise ConnectionError(f"{source} timed out")  # Prefect retries this for us
    rows = [
        {
            "source": source,
            "branch": random.choice(BRANCHES),
            "amount": round(random.uniform(5, 12_000), 2),
        }
        for _ in range(random.randint(80, 120))
    ]
    print(f"Extracted {len(rows)} rows from {source}")
    return rows


@task
def validate(rows: list[dict]) -> list[dict]:
    """Drop anything that fails basic checks."""
    time.sleep(1)
    good = [r for r in rows if r["amount"] > 0]
    print(f"{len(good)}/{len(rows)} rows passed validation")
    return good


@task
def combine(batches: list[list[dict]]) -> list[dict]:
    """Merge the validated batches into one dataset."""
    return [row for batch in batches for row in batch]


@task
def summarise(rows: list[dict]) -> dict[str, float]:
    """Total value per branch."""
    time.sleep(2)
    totals: dict[str, float] = {}
    for r in rows:
        totals[r["branch"]] = round(totals.get(r["branch"], 0) + r["amount"], 2)
    return totals


@task
def flag_suspicious(rows: list[dict], threshold: float) -> list[dict]:
    """Anything over the threshold goes to review."""
    time.sleep(2)
    flagged = [r for r in rows if r["amount"] >= threshold]
    print(f"Flagged {len(flagged)} transactions over ${threshold:,.0f}")
    return flagged


@task
def load(totals: dict[str, float], flagged: list[dict]) -> int:
    """Write results to the warehouse."""
    time.sleep(1)
    return len(totals) + len(flagged)


@task
def publish_report(totals: dict[str, float], flagged: list[dict], rows_loaded: int):
    """Publish a summary that shows up in the Prefect UI (Artifacts tab)."""
    table = "\n".join(f"| {b} | ${v:,.2f} |" for b, v in sorted(totals.items()))
    create_markdown_artifact(
        key="daily-transactions-report",
        description="Daily transactions summary",
        markdown=(
            "# Daily transactions\n\n"
            f"| Branch | Total |\n|---|---|\n{table}\n\n"
            f"**{len(flagged)}** transactions flagged for review. "
            f"**{rows_loaded}** rows loaded."
        ),
    )


# A flow is the entrypoint: also just a decorated function.
# Its arguments become parameters you can change per run in the UI.
@flow(name="daily-transactions", log_prints=True)
def daily_transactions(threshold: float = 10_000):
    # .submit() runs tasks concurrently; passing results between tasks
    # is what draws the dependency graph. No DAG definition needed.
    validated = [validate.submit(extract.submit(s)) for s in SOURCES]
    rows = combine.submit(validated)

    totals = summarise.submit(rows)
    flagged = flag_suspicious.submit(rows, threshold)

    loaded = load.submit(totals, flagged)
    publish_report.submit(totals, flagged, loaded).wait()


if __name__ == "__main__":
    if sys.argv[1:] == ["deploy"]:
        # Deployment = this flow + where the code lives + where it runs + when.
        flow.from_source(
            source="https://github.com/mthatt/mihir-demos.git",
            entrypoint="asb-demo/daily_transactions.py:daily_transactions",
        ).deploy(
            name="daily-transactions-ecs",
            work_pool_name="my-ecs-pool-new",
            image="prefecthq/prefect:3-python3.12",
            build=False,
            schedule=Cron("0 * * * *", timezone="Pacific/Auckland"),  # hourly
            parameters={"threshold": 10_000},
            tags=["demo"],
        )
    else:
        daily_transactions()
