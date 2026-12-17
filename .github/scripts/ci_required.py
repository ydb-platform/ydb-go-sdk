import json
import os
import subprocess
import time
from pathlib import Path
from urllib.parse import urlencode


WORKFLOWS = {
    "benchmarks.yml": {"labeled"},
    "breaking.yml": set(),
    "changelog.yml": {"labeled", "unlabeled"},
    "check-codegen.yml": set(),
    "check-slo-label.yml": {"labeled", "unlabeled"},
    "codeql-analysis.yml": set(),
    "examples.yml": set(),
    "lint.yml": set(),
    "slo.yml": {"labeled"},
    "tests.yml": set(),
}
LABEL_EVENTS = {"labeled", "unlabeled"}
CODECOV_BOT_ID = 22429695
CODECOV_WORKFLOW = ".github/workflows/codecov-notify.yml"
PASSING = {"success", "skipped"}


def matching_runs(event, runs):
    pull_request = event["pull_request"]
    head = pull_request["head"]["sha"]
    prefix = f"PR #{event['number']} / "
    action = event["action"]
    label = event.get("label", {}).get("name", "-")
    title = f"{prefix}{action} / {label} / {pull_request['updated_at']}"
    latest_runs = {}
    for run in runs:
        if run["head_sha"] != head or not run["display_title"].startswith(prefix):
            continue
        path = run["path"]
        previous = latest_runs.get(path)
        if previous is None or run["run_number"] > previous["run_number"]:
            latest_runs[path] = run

    selected = {}
    for workflow, label_events in WORKFLOWS.items():
        run = latest_runs.get(f".github/workflows/{workflow}")
        fresh = action not in LABEL_EVENTS or action in label_events
        if run and (not fresh or run["display_title"] == title):
            selected[workflow] = run
    return selected


def completed_result(run):
    return run["conclusion"] if run and run["status"] == "completed" else None


def external_results(head, expected, checks, statuses):
    latest_checks = {}
    for check in checks:
        name = check["name"]
        if check["head_sha"] != head or name not in expected:
            continue
        if (check["app"] or {}).get("slug") != expected[name]:
            continue
        previous = latest_checks.get(name)
        if previous is None or check["id"] > previous["id"]:
            latest_checks[name] = check
    results = {name: completed_result(latest_checks.get(name)) for name in expected}
    # Codecov can fall back to commit statuses. GitHub lists these newest first.
    seen_statuses = set()
    for status in statuses:
        name = status["context"]
        if name in seen_statuses or name not in expected or expected[name] != "codecov":
            continue
        if (status["creator"] or {}).get("id") != CODECOV_BOT_ID:
            continue
        seen_statuses.add(name)
        check = latest_checks.get(name)
        checked_at = (check["completed_at"] or check.get("started_at") or "") if check else ""
        if status["updated_at"] >= checked_at:
            results[name] = None if status["state"] == "pending" else status["state"]
    return results


def codecov_notification(tests, notifications):
    title = f"Codecov / tests run {tests['id']} / attempt {tests['run_attempt']}"
    candidates = (
        run for run in notifications
        if run["path"] == CODECOV_WORKFLOW and run["display_title"] == title
    )
    latest = max(candidates, key=lambda run: run["run_number"], default=None)
    return completed_result(latest)


def verdict(head, runs, checks, *, statuses=(), notifications=()):
    results = {name: completed_result(runs.get(name)) for name in WORKFLOWS}
    if all(result in PASSING for result in results.values()):
        expected = {"CodeQL": "github-advanced-security"}
        if results["tests.yml"] == "success":
            notified = codecov_notification(runs["tests.yml"], notifications)
            results["Codecov notification"] = "not sent" if notified == "skipped" else notified
            if notified == "success":
                expected.update({"codecov/patch": "codecov", "codecov/project": "codecov"})
        results.update(external_results(head, expected, checks, statuses))

    pending = [name for name, result in results.items() if result is None]
    failed = [
        f"{name} ({result})"
        for name, result in results.items()
        if result is not None and result not in PASSING
    ]
    return pending, failed


def github_rows(endpoint, key, **params):
    response = subprocess.check_output(
        ["gh", "api", "--paginate", "--slurp", f"{endpoint}?{urlencode(params)}"],
        text=True,
    )
    return [row for page in json.loads(response) for row in (page[key] if key else page)]


def main():
    event = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text())
    repo = os.environ["GITHUB_REPOSITORY"]
    head = event["pull_request"]["head"]["sha"]
    previous_pending = None
    while True:
        runs = github_rows(
            f"repos/{repo}/actions/runs", "workflow_runs",
            head_sha=head, event="pull_request", per_page=100,
        )
        selected = matching_runs(event, runs)
        checks, statuses, notifications = [], [], []
        if all(completed_result(selected.get(name)) in PASSING for name in WORKFLOWS):
            checks = github_rows(f"repos/{repo}/commits/{head}/check-runs", "check_runs", per_page=100)
            tests = selected["tests.yml"]
            if tests["conclusion"] == "success":
                notifications = github_rows(
                    f"repos/{repo}/actions/runs", "workflow_runs",
                    event="workflow_run", created=f">={tests['updated_at']}", per_page=100,
                )
                if codecov_notification(tests, notifications) == "success":
                    statuses = github_rows(f"repos/{repo}/commits/{head}/statuses", None, per_page=100)
        pending, failed = verdict(head, selected, checks, statuses=statuses, notifications=notifications)
        if failed:
            print("Failed: " + ", ".join(failed), flush=True)
            return 1
        if not pending:
            print("All applicable CI checks passed.", flush=True)
            return 0
        if pending != previous_pending:
            print("Waiting for: " + ", ".join(pending), flush=True)
            previous_pending = pending
        time.sleep(30)


if __name__ == "__main__":
    raise SystemExit(main())
