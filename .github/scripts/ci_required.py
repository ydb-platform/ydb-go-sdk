import json
import os
import subprocess
import time
from collections import Counter
from functools import cache
from pathlib import Path
from typing import NamedTuple
from urllib.parse import urlencode

from ci_workflows import DEFAULT_EVENTS, discover_workflows


PASSING = {"success", "skipped"}
NO_RUNNER_MESSAGE = "The job was not acquired by Runner of type hosted even after multiple attempts"


LABEL_EVENTS = {"labeled", "unlabeled"}
BASE_CHANGE_EVENTS = {"base_ref_changed", "automatic_base_change_succeeded"}


class Activity(NamedTuple):
    date: str
    action: str
    label: str
    title: str


def unassigned(job):
    return (
        job["runner_id"] == 0
        and not job["runner_name"]
        and not job["steps"]
        and bool(job["labels"])
    )


def runner_acquisition_failed(job):
    return job["status"] == "completed" and job["conclusion"] in {"cancelled", "failure"} and unassigned(job)


def runner_unavailable(job, annotations=()):
    return runner_acquisition_failed(job) and any(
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


def assess_jobs(groups, jobs, annotations):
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
        if runner_unavailable(job, annotations.get(job["id"], ())):
            waived.append(name)
        elif job["status"] == "completed":
            failed.append(f"{name} ({job['conclusion']})")
        else:
            pending.append(name)
    return pending, failed, waived


def last_base_change(event, history):
    dates = [change["created_at"] for change in history if change["event"] in BASE_CHANGE_EVENTS]
    if (event.get("changes") or {}).get("base", {}).get("ref"):
        dates.append(event["pull_request"]["updated_at"])
    return max(dates, default="")


def pr_runs(event, runs, base_changed_at):
    pr = event["pull_request"]
    head = pr["head"]
    for run in runs:
        if (
            run["event"] != "pull_request"
            or run["head_sha"] != head["sha"]
            or run["head_branch"] != head["ref"]
            or (run["head_repository"] or {}).get("id") != head["repo"]["id"]
            or run["created_at"] < pr["created_at"]
            or run["created_at"] <= base_changed_at
        ):
            continue
        linked = {pull["number"]: pull for pull in run["pull_requests"]}
        if not linked:
            yield run
        elif set(linked) == {event["number"]}:
            base = (linked[event["number"]].get("base") or {}).get("ref")
            if base is None or base == pr["base"]["ref"]:
                yield run


def activity_from_run(title, prefix, base):
    if not title.startswith(prefix):
        return None
    title_content, has_base, recorded_base = title.removeprefix(prefix).rpartition(" @ ")
    if not has_base or recorded_base != base:
        return None
    action, _, rest = title_content.partition(" / ")
    label, has_date, date = rest.rpartition(" / ")
    return Activity(date, action, label, title) if has_date else None


def pr_activities(event, run_activities, history, base_changed_at):
    pr = event["pull_request"]
    prefix = f"PR #{event['number']} / "
    suffix = f" @ {pr['base']['ref']}"
    action = event["action"]
    updated = pr["updated_at"]
    label = (event.get("label") or {}).get("name", "-")
    activities = list(run_activities)
    if updated > base_changed_at:
        activities.append(Activity(updated, action, label, f"{prefix}{action} / {label} / {updated}{suffix}"))

    head_updated = max(
        (activity.date for activity in activities if activity.action in DEFAULT_EVENTS),
        default="",
    )
    for change in history:
        date = change["created_at"]
        if change["event"] == "reopened" and date > max(head_updated, base_changed_at):
            activities.append(Activity(date, "reopened", "-", f"{prefix}reopened / - / {date}{suffix}"))
            head_updated = date

    head_event_labels = {item["name"].casefold() for item in pr.get("labels", ())}
    have_head_event_snapshot = event["action"] in DEFAULT_EVENTS and head_updated == updated and "labels" in pr
    known_titles = {activity.title for activity in activities}
    label_changes = [
        change for change in history
        if change["event"] in LABEL_EVENTS and (change["actor"] or {}).get("login") != "github-actions[bot]"
    ]
    label_actions_at_head = {
        change["label"]["name"].casefold(): change["event"]
        for change in label_changes if change["created_at"] == head_updated
    }
    observed_labels = []
    same_second_on_head = False
    for change in label_changes:
        date, action = change["created_at"], change["event"]
        if date < head_updated or date <= base_changed_at:
            continue
        name = change["label"]["name"]
        title = f"{prefix}{action} / {name} / {date}{suffix}"
        if date == head_updated:
            label = name.casefold()
            ends_labeled = label_actions_at_head[label] == "labeled"
            changed_after_head = have_head_event_snapshot and (label in head_event_labels) != ends_labeled
            same_second_on_head |= title in known_titles or changed_after_head
        if date > head_updated or same_second_on_head:
            observed_labels.append(Activity(date, action, name, title))
    # Prefer the issue timeline for labels added within the same second.
    ordered = sorted(
        [*reversed(observed_labels), *activities],
        key=lambda activity: (activity.date, activity.action in LABEL_EVENTS), reverse=True,
    )
    return ordered, Counter(activity.title for activity in observed_labels)


def triggers_workflow(activity, workflow):
    return activity.action in workflow.events and (
        workflow.skip_label is None or activity.action not in LABEL_EVENTS or activity.label.casefold() == workflow.skip_label
    )


def expected_skip(event, workflow, trigger, observed_labels):
    pr = event["pull_request"]
    if workflow.skip_label is None or "labels" not in pr:
        return None
    current_label = (event.get("label") or {}).get("name", "-")
    if (trigger.date, trigger.action, trigger.label) == (pr["updated_at"], event["action"], current_label):
        return None
    if trigger.date > pr["updated_at"]:
        return trigger.action == "labeled" if trigger.action in LABEL_EVENTS else None
    if trigger.date == pr["updated_at"] and event["action"] in DEFAULT_EVENTS and observed_labels[trigger.title]:
        return trigger.action == "labeled"
    return any(label["name"].casefold() == workflow.skip_label for label in pr["labels"])


def matching_runs(event, runs, workflows, gate, *, ambiguous_head=False, label_history=()):
    base_changed_at = last_base_change(event, label_history)
    by_workflow, run_activities = {}, []
    prefix = f"PR #{event['number']} / "
    base = event["pull_request"]["base"]["ref"]
    for run in pr_runs(event, runs, base_changed_at):
        name = run["path"].removeprefix(".github/workflows/")
        if name == gate or (name in workflows and workflows[name].marks_activity):
            activity = activity_from_run(run["display_title"], prefix, base)
            if activity is None or activity.date <= base_changed_at:
                continue
            if name != gate and not triggers_workflow(activity, workflows[name]):
                continue
            run_activities.append(activity)
        elif ambiguous_head and not run["pull_requests"]:
            continue
        if name in workflows:
            by_workflow.setdefault(name, []).append(run)

    relevant_labels = {workflow.skip_label for workflow in workflows.values() if workflow.events & LABEL_EVENTS}
    if None not in relevant_labels:
        label_history = [
            change for change in label_history
            if change["event"] not in LABEL_EVENTS or change["label"]["name"].casefold() in relevant_labels
        ]
    activities, observed_labels = pr_activities(event, run_activities, label_history, base_changed_at)
    head_activity_known = any(activity.action in DEFAULT_EVENTS for activity in activities)
    selected = {}
    for name, workflow in workflows.items():
        candidates = sorted(by_workflow.get(name, ()), key=lambda run: run["run_number"], reverse=True)
        latest = candidates[0] if candidates else None
        if not workflow.applicable:
            if latest is not None:
                selected[name] = [latest]
            continue
        relevant = [activity for activity in activities if triggers_workflow(activity, workflow)]
        if not relevant:
            # A label gate can appear before the gate for the current head is registered.
            if not head_activity_known and workflow.events & DEFAULT_EVENTS:
                selected[name] = [latest] if latest is not None and not base_changed_at else []
            elif latest is not None:
                selected[name] = [latest]
            continue
        date, action, _, title = relevant[0]
        candidates = [run for run in candidates if run["created_at"] >= date]
        if action in LABEL_EVENTS:
            label_titles = {
                activity.title for activity in relevant
                if activity.date == date and activity.action in LABEL_EVENTS
            }
            if len(label_titles) > 1 and not label_titles <= observed_labels.keys():
                selected[name] = []
                continue
        if workflow.marks_activity:
            candidates = [run for run in candidates if run["display_title"] == title]
            skip = expected_skip(event, workflow, relevant[0], observed_labels)
            if skip is not None:
                # The jobs API has no event label snapshot. Reject a result that predates the current label policy.
                candidates = [
                    run for run in candidates
                    if run["status"] != "completed" or (run["conclusion"] == "skipped") == skip
                ]
            # The registration order cannot distinguish identical titles in the same second.
            selected[name] = candidates if len(candidates) >= observed_labels[title] else []
        else:
            selected[name] = candidates[:1]
    return selected


def assess_run(groups, run, rows):
    if run is None:
        return ["workflow not reported"], [], []
    if run["status"] != "completed":
        return ["workflow running"], [], []
    if run["conclusion"] in PASSING:
        return [], [], []

    attempt = run["run_attempt"]
    all_jobs = rows(f"actions/runs/{run['id']}/jobs", "jobs", filter="all", per_page=100)
    if any(job["run_attempt"] > attempt for job in all_jobs):
        return ["new workflow attempt reported"], [], []
    jobs = [job for job in all_jobs if job["run_attempt"] == attempt]
    if not jobs:
        return [], [f"workflow ({run['conclusion']}) has no jobs in attempt {attempt}"], []
    if any(job["status"] != "completed" for job in jobs):
        return ["workflow jobs still running"], [], []

    annotations = {}
    for job in jobs:
        if runner_acquisition_failed(job):
            check = job["check_run_url"].rsplit("/", 1)[-1]
            annotations[job["id"]] = rows(f"check-runs/{check}/annotations", None, per_page=100)

    if attempt > 1:
        # A rerun of failed jobs may inherit successful jobs from an earlier attempt.
        names = {job["name"] for job in jobs}
        prior = latest_jobs(job for job in all_jobs if job["run_attempt"] < attempt)
        jobs.extend(
            job for name, job in prior.items()
            if name not in names and job["status"] == "completed" and job["conclusion"] in PASSING
        )

    pending, failed, waived = assess_jobs(groups or {}, jobs, annotations)
    if not failed and (pending or not waived):
        return [], pending or [f"workflow ({run['conclusion']})"], waived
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
        runs = github_rows(
            "actions/runs", "workflow_runs", head_sha=head["sha"], event="pull_request", per_page=100,
        )
        ambiguous_head = False
        if any(not workflow.marks_activity for workflow in workflows.values()) and any(
            not run["pull_requests"] for run in runs
        ):
            pulls = github_rows("pulls", None, state="all", head=source, per_page=100)
            ambiguous_head = any(
                pull["number"] != event["number"]
                and pull["head"]["sha"] == head["sha"]
                and (pull["closed_at"] is None or pull["closed_at"] >= event["pull_request"]["created_at"])
                for pull in pulls
            )
        # A label change can reach the issue timeline before its runs appear in Actions.
        history = github_rows(f"issues/{event['number']}/events", None, per_page=100)
        selected = matching_runs(event, runs, workflows, gate, ambiguous_head=ambiguous_head, label_history=history)
        pending, failed, waived = [], [], []
        for workflow, matches in selected.items():
            for run in matches or [None]:
                running, failures, exceptions = assess_run(workflows[workflow].jobs, run, github_rows)
                pending.extend(f"{workflow}: {job}" for job in running)
                failed.extend(f"{workflow}: {job}" for job in failures)
                waived.extend(f"{workflow}: {job}" for job in exceptions)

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
