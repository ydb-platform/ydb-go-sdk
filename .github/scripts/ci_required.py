import json
import os
import subprocess
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlencode


QUEUE_LIMIT = timedelta(hours=1)
PASSING = {"success", "skipped"}
NO_RUNNER_MESSAGE = "The job was not acquired by Runner of type hosted even after multiple attempts"


# Counts are used only when a runner exception may allow an unfinished workflow through.
WORKFLOWS = {
    "benchmarks.yml": {"compare": 1},
    "breaking.yml": {"broken-changes": 1},
    "changelog.yml": {"changelog": 1},
    "check-codegen.yml": {"test": 1},
    "check-slo-label.yml": {"check-slo-label": 1},
    "codeql-analysis.yml": {"CodeQL": 2},
    "examples.yml": {
        "basic-ydb": 2, "basic-ydb-database-sql": 6, "basic-postgres": 2, "basic-sqlite": 2,
    },
    "lint.yml": {
        "golangci-lint": 1, "golangci-lint-examples": 1, "golangci-lint-slo": 1, "autoformat check": 1,
    },
    "slo.yml": {"Run YDB SLO Tests": 8},
    "tests.yml": {"unit": 6, "integration": 6, "arrow-integration": 1, "experiment": 1},
}
LABEL_TRIGGERS = {
    "benchmarks.yml": {"labeled"},
    "changelog.yml": {"labeled", "unlabeled"},
    "check-slo-label.yml": {"labeled", "unlabeled"},
    "slo.yml": {"labeled"},
}


def timestamp(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def unassigned(job):
    return (
        job["runner_id"] == 0
        and not job["runner_name"]
        and not job["steps"]
        and bool(job["labels"])
    )


def runner_unavailable(job, now, annotations=()):
    if not unassigned(job):
        return False
    if job["status"] == "queued":
        # GitHub can populate started_at while the job is still unassigned.
        return now - timestamp(job["created_at"]) >= QUEUE_LIMIT
    if job["status"] != "completed" or job["conclusion"] not in {"cancelled", "failure"}:
        return False
    return any(
        item["path"] == ".github"
        and item["annotation_level"] == "failure"
        and item["message"] == NO_RUNNER_MESSAGE
        for item in annotations
    )


def latest_jobs(jobs):
    return {
        job["name"]: job
        for job in sorted(jobs, key=lambda job: (job["run_attempt"], job["id"]))
    }


def assess_jobs(groups, jobs, now, annotations):
    latest = latest_jobs(jobs)
    pending, failed, waived = [], [], []
    for group, expected in groups.items():
        names = {name for name in latest if name == group or name.startswith(f"{group} (")}
        skipped = names == {group} and latest[group]["conclusion"] == "skipped"
        if len(names) != expected and not skipped:
            pending.append(f"{group} jobs missing")

    for name, job in latest.items():
        if job["status"] == "completed" and job["conclusion"] in PASSING:
            continue
        if runner_unavailable(job, now, annotations.get(job["id"], ())):
            waived.append(name)
        elif job["status"] == "completed":
            failed.append(f"{name} ({job['conclusion']})")
        else:
            pending.append(name)
    return pending, failed, waived


def matching_runs(event, runs, ambiguous_head=False, label_history=()):
    pr = event["pull_request"]
    head = pr["head"]
    number = event["number"]
    action = event["action"]
    latest = {}
    for run in runs:
        workflow = run["path"].removeprefix(".github/workflows/")
        if run["event"] != "pull_request" or workflow not in WORKFLOWS:
            continue
        if (
            run["head_sha"] != head["sha"]
            or run["head_branch"] != head["ref"]
            or (run["head_repository"] or {}).get("id") != head["repo"]["id"]
            or run["created_at"] < pr["created_at"]
        ):
            continue
        linked = run["pull_requests"]
        if linked and {pull["number"] for pull in linked} != {number}:
            continue
        if not linked and ambiguous_head:
            continue
        if workflow not in latest or run["run_number"] > latest[workflow]["run_number"]:
            latest[workflow] = run

    for workflow, triggers in LABEL_TRIGGERS.items():
        changes = (
            change["created_at"] for change in label_history
            if change["event"] in triggers
            and (change["actor"] or {}).get("login") != "github-actions[bot]"
        )
        if workflow in latest and latest[workflow]["created_at"] < max(changes, default=""):
            del latest[workflow]

    if action not in {"labeled", "unlabeled"}:
        return {
            workflow: run for workflow, run in latest.items() if run["created_at"] >= pr["updated_at"]
        }

    # Only workflows subscribed to this label event publish a new run.
    label = event["label"]["name"]
    title = f"PR #{number} / {action} / {label} / {pr['updated_at']}"
    return {
        workflow: run
        for workflow, run in latest.items()
        if action not in LABEL_TRIGGERS.get(workflow, ()) or run["display_title"] == title
    }


def assess_run(workflow, run, now, rows):
    if run is None:
        return ["workflow not reported"], [], []
    completed = run["status"] == "completed"
    if completed and run["conclusion"] in PASSING:
        return [], [], []
    if not completed:
        started = timestamp(run.get("run_started_at") or run["created_at"])
        if now - started < QUEUE_LIMIT:
            return ["workflow running"], [], []

    attempt = run["run_attempt"]
    all_jobs = rows(f"actions/runs/{run['id']}/jobs", "jobs", filter="all", per_page=100)
    if any(job["run_attempt"] > attempt for job in all_jobs):
        return ["new workflow attempt reported"], [], []
    jobs = [job for job in all_jobs if job["run_attempt"] == attempt]
    if not jobs:
        if completed:
            return [], [f"workflow ({run['conclusion']}) has no jobs in attempt {attempt}"], []
        return ["workflow has no jobs in this attempt"], [], []

    annotations = {}
    for job in jobs:
        if (
            job["status"] == "completed"
            and job["conclusion"] in {"failure", "cancelled"}
            and unassigned(job)
        ):
            check = job["check_run_url"].rsplit("/", 1)[-1]
            annotations[job["id"]] = rows(f"check-runs/{check}/annotations", None, per_page=100)

    if completed and attempt > 1:
        # A rerun of failed jobs may inherit successful jobs from an earlier attempt.
        names = {job["name"] for job in jobs}
        prior = latest_jobs(job for job in all_jobs if job["run_attempt"] < attempt)
        jobs.extend(
            job for name, job in prior.items()
            if name not in names and job["status"] == "completed" and job["conclusion"] in PASSING
        )

    pending, failed, waived = assess_jobs(WORKFLOWS[workflow], jobs, now, annotations)
    if completed and not failed and (pending or not waived):
        return [], pending or [f"workflow ({run['conclusion']})"], waived
    if not completed and not pending and not waived:
        pending.append("workflow running")
    return pending, failed, waived


def github_rows(endpoint, key, **params):
    repo = os.environ["GITHUB_REPOSITORY"]
    query = urlencode(params)
    result = subprocess.check_output(
        ["gh", "api", "--paginate", "--slurp", f"repos/{repo}/{endpoint}?{query}"],
        text=True,
    )
    return [row for page in json.loads(result) for row in (page[key] if key else page)]


def main():
    event = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text())
    head = event["pull_request"]["head"]
    source = f"{head['repo']['owner']['login']}:{head['ref']}"
    previous = None
    while True:
        now = datetime.now(timezone.utc)
        runs = github_rows(
            "actions/runs", "workflow_runs", head_sha=head["sha"], event="pull_request", per_page=100,
        )
        ambiguous_head = False
        if any(not run["pull_requests"] for run in runs):
            pulls = github_rows("pulls", None, state="all", head=source, per_page=100)
            ambiguous_head = any(
                pull["number"] != event["number"]
                and pull["head"]["sha"] == head["sha"]
                and (pull["closed_at"] is None or pull["closed_at"] >= event["pull_request"]["created_at"])
                for pull in pulls
            )
        selected = matching_runs(event, runs, ambiguous_head)
        pending, failed, waived = [], [], []
        for workflow in WORKFLOWS:
            running, failures, exceptions = assess_run(
                workflow, selected.get(workflow), now, github_rows,
            )
            pending.extend(f"{workflow}: {job}" for job in running)
            failed.extend(f"{workflow}: {job}" for job in failures)
            waived.extend(f"{workflow}: {job}" for job in exceptions)

        if not pending and not failed:
            # A different label can change the set of runs while this gate is polling.
            label_history = github_rows(f"issues/{event['number']}/events", None, per_page=100)
            current_runs = matching_runs(event, runs, ambiguous_head, label_history)
            pending.extend(
                f"{workflow}: waiting for a label-triggered run"
                for workflow in sorted(selected.keys() - current_runs.keys())
            )

        current = (pending, waived)
        if current != previous:
            for job in waived:
                print(f"Runner unavailable, excluding {job}", flush=True)
            if pending:
                print("Waiting for " + ", ".join(pending), flush=True)
            previous = current
        if failed:
            print("Failed: " + ", ".join(failed), flush=True)
            return 1
        if not pending:
            print("All required GitHub Actions checks passed.", flush=True)
            return 0
        time.sleep(60)


if __name__ == "__main__":
    raise SystemExit(main())
