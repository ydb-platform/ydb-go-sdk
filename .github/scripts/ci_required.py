import json
import os
import subprocess
import time
from datetime import datetime, timedelta, timezone
from functools import cache
from pathlib import Path
from urllib.parse import urlencode

from ci_workflows import DEFAULT_EVENTS, discover_workflows


QUEUE_LIMIT = timedelta(hours=1)
PASSING = {"success", "skipped"}
NO_RUNNER_MESSAGE = "The job was not acquired by Runner of type hosted even after multiple attempts"


LABEL_EVENTS = {"labeled", "unlabeled"}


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


def pr_runs(event, runs, ambiguous_head):
    pr = event["pull_request"]
    head = pr["head"]
    retargeted = (event.get("changes") or {}).get("base", {}).get("ref")
    earliest = pr["updated_at"] if retargeted else pr["created_at"]
    for run in runs:
        if (
            run["event"] != "pull_request"
            or run["head_sha"] != head["sha"]
            or run["head_branch"] != head["ref"]
            or (run["head_repository"] or {}).get("id") != head["repo"]["id"]
            or run["created_at"] < earliest
        ):
            continue
        linked = {pull["number"] for pull in run["pull_requests"]}
        if linked == {event["number"]} or (not linked and not ambiguous_head):
            yield run


def pr_activities(event, gate_runs, label_history):
    pr = event["pull_request"]
    prefix = f"PR #{event['number']} / "
    action = event["action"]
    updated = pr["updated_at"]
    label = (event.get("label") or {}).get("name", "-")
    activities = [(updated, action, f"{prefix}{action} / {label} / {updated}")]
    for run in gate_runs:
        title = run["display_title"]
        if title.startswith(prefix):
            previous_action, _, rest = title.removeprefix(prefix).partition(" / ")
            _, separator, recorded = rest.rpartition(" / ")
            if separator:
                activities.append((recorded, previous_action, title))

    head_updated = min(
        (date for date, action, _ in activities if action in DEFAULT_EVENTS),
        default=pr["created_at"],
    )
    activities.extend(
        (change["created_at"], change["event"], None)
        for change in label_history
        if change["event"] in LABEL_EVENTS
        and change["created_at"] >= head_updated
        and (change["actor"] or {}).get("login") != "github-actions[bot]"
    )
    # A title carries exact event provenance if the API records two events in the same second.
    return sorted(activities, key=lambda activity: (activity[0], activity[2] is not None), reverse=True)


def matching_runs(event, runs, workflows, gate, *, ambiguous_head=False, label_history=()):
    latest, gate_runs = {}, []
    for run in pr_runs(event, runs, ambiguous_head):
        name = run["path"].removeprefix(".github/workflows/")
        if name == gate:
            gate_runs.append(run)
        elif name in workflows and (name not in latest or run["run_number"] > latest[name]["run_number"]):
            latest[name] = run

    activities = pr_activities(event, gate_runs, label_history)
    head_activity_known = any(activity[1] in DEFAULT_EVENTS for activity in activities)
    selected = {}
    for name, workflow in workflows.items():
        run = latest.get(name)
        if not workflow.applicable:
            if run is not None:
                selected[name] = run
            continue
        trigger = next((activity for activity in activities if activity[1] in workflow.events), None)
        if trigger is None:
            # A label gate can appear before the gate for the current head is registered.
            if run is not None or (not head_activity_known and workflow.events & DEFAULT_EVENTS):
                selected[name] = run
            continue
        date, action, title = trigger
        if run is not None and run["created_at"] < date:
            run = None
        if run is not None and action in LABEL_EVENTS and workflow.marks_labels and title:
            if run["display_title"] != title:
                run = None
        selected[name] = run
    return selected


def assess_run(groups, run, now, rows):
    if run is None:
        return ["workflow not reported"], [], []
    completed = run["status"] == "completed"
    if completed and run["conclusion"] in PASSING:
        return [], [], []
    if not completed:
        started = timestamp(run.get("run_started_at") or run["created_at"])
        if groups is None or now - started < QUEUE_LIMIT:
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

    pending, failed, waived = assess_jobs(groups or {}, jobs, now, annotations)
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
    gate = Path(os.environ["GITHUB_WORKFLOW_REF"].split("@", 1)[0]).name

    @cache
    def changed_paths():
        if event["pull_request"].get("commits", 0) > 1000:
            return None
        files = github_rows(f"pulls/{event['number']}/files", None, per_page=100)
        if len(files) < event["pull_request"].get("changed_files", 0):
            return None
        # GitHub only considers the first 300 files when applying workflow path filters.
        return tuple(file["filename"] for file in files[:300])

    workflows = discover_workflows(
        Path(".github/workflows"), gate, event["pull_request"]["base"]["ref"], changed_paths,
    )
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
        selected = matching_runs(event, runs, workflows, gate, ambiguous_head=ambiguous_head)
        pending, failed, waived = [], [], []
        for workflow, run in selected.items():
            running, failures, exceptions = assess_run(workflows[workflow].jobs, run, now, github_rows)
            pending.extend(f"{workflow}: {job}" for job in running)
            failed.extend(f"{workflow}: {job}" for job in failures)
            waived.extend(f"{workflow}: {job}" for job in exceptions)

        if not pending and not failed:
            # A different label can change the set of runs while this gate is polling.
            label_history = github_rows(f"issues/{event['number']}/events", None, per_page=100)
            current_runs = matching_runs(
                event, runs, workflows, gate, ambiguous_head=ambiguous_head, label_history=label_history,
            )
            pending.extend(
                f"{workflow}: waiting for a label-triggered run"
                for workflow, run in current_runs.items() if run is None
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
