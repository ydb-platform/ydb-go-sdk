import json
import os
import subprocess
from functools import cache


PASSING = {"success", "skipped"}
NO_RUNNER_MESSAGE = "The job was not acquired by Runner of type hosted even after multiple attempts"


def runner_unavailable(job, history):
    if (
        job["status"] != "completed" or job["conclusion"] not in {"failure", "cancelled"}
        or job["runner_id"] not in {0, None} or job["runner_name"] or job["steps"] or not job["labels"]
    ):
        return False
    if job["runner_id"] is None:
        # A partial rerun may carry the result without the original check annotations.
        completed, created = job.get("completed_at"), job.get("created_at")
        if not completed or not created or completed >= created:
            return False
        originals = [
            previous for previous in history()
            if previous["run_attempt"] < job["run_attempt"] and previous["runner_id"] == 0
            and all(previous.get(field) == job[field] for field in ("name", "conclusion", "completed_at"))
        ]
        return len(originals) == 1 and runner_unavailable(originals[0], history)
    check = job["check_run_url"].rsplit("/", 1)[-1]
    return any(
        item["path"] == ".github" and item["annotation_level"] == "failure" and item["message"] == NO_RUNNER_MESSAGE
        for item in github_rows(f"check-runs/{check}/annotations?per_page=100", None)
    )


def assess_jobs(jobs, expected, history):
    by_id = {job["id"]: job for job in jobs}
    failures, waived = [], []
    for name, count in expected.items():
        group = [job for job in by_id.values() if job["name"] == name or job["name"].startswith(f"{name} (")]
        skipped = len(group) == 1 and group[0]["name"] == name and group[0]["conclusion"] == "skipped"
        distinct = len({job["name"] for job in group})
        if not skipped and (len(group) != count or distinct != count):
            failures.append(f"{name}: expected {count} jobs, found {len(group)} ({distinct} distinct)")
        for job in group:
            if job["status"] == "completed" and job["conclusion"] in PASSING:
                continue
            if runner_unavailable(job, history):
                waived.append(job["name"])
            else:
                failures.append(f"{job['name']}: {job['conclusion'] or job['status']}")
    return failures, waived


def github_rows(endpoint, key):
    repo = os.environ["GITHUB_REPOSITORY"]
    result = subprocess.check_output(["gh", "api", "--paginate", "--slurp", f"repos/{repo}/{endpoint}"], text=True)
    return [row for page in json.loads(result) for row in (page[key] if key else page)]


def main():
    run = os.environ["GITHUB_RUN_ID"]
    attempt = int(os.environ["GITHUB_RUN_ATTEMPT"])
    jobs = github_rows(f"actions/runs/{run}/attempts/{attempt}/jobs?per_page=100", "jobs")
    expected = json.loads(os.environ["EXPECTED_JOBS"])
    if not expected:
        print("No required jobs configured.")
        return 1

    @cache
    def history():
        return github_rows(f"actions/runs/{run}/jobs?filter=all&per_page=100", "jobs")

    # GitHub includes carried jobs in the current attempt's inventory.
    failures, waived = assess_jobs([job for job in jobs if job["run_attempt"] == attempt], expected, history)
    for name in waived:
        print(f"Runner unavailable, excluding {name}")
    for failure in failures:
        print(failure)
    return int(bool(failures))


if __name__ == "__main__":
    raise SystemExit(main())
