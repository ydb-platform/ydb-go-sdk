import unittest
from datetime import datetime, timedelta, timezone

from ci_required import assess_jobs, assess_run, matching_runs, runner_unavailable


CREATED = datetime(2026, 12, 17, 12, tzinfo=timezone.utc)
ACQUISITION_FAILURE = {
    "path": ".github",
    "annotation_level": "failure",
    "message": "The job was not acquired by Runner of type hosted even after multiple attempts",
}


def job(name="unit (1.27.x, macOS)", **overrides):
    fields = {
        "id": 123,
        "run_attempt": 1,
        "name": name,
        "status": "queued",
        "conclusion": None,
        "created_at": CREATED.isoformat(),
        "started_at": CREATED.isoformat(),
        "runner_id": 0,
        "runner_name": "",
        "labels": ["macOS-latest"],
        "steps": [],
    }
    return fields | overrides


class RunnerUnavailableTest(unittest.TestCase):
    def test_only_waives_unassigned_queue_after_one_hour(self):
        queued = job()
        self.assertFalse(runner_unavailable(queued, CREATED + timedelta(minutes=59, seconds=59)))
        self.assertTrue(runner_unavailable(queued, CREATED + timedelta(hours=1)))
        assigned = job(status="in_progress", runner_id=9, runner_name="runner 9")
        self.assertFalse(runner_unavailable(assigned, CREATED + timedelta(hours=2)))
        self.assertFalse(runner_unavailable(job(status="pending"), CREATED + timedelta(hours=2)))

    def test_only_waives_terminal_cancellation_with_runner_acquisition_failure(self):
        cancelled = job(status="completed", conclusion="cancelled")
        self.assertFalse(runner_unavailable(cancelled, CREATED + timedelta(hours=2)))
        self.assertTrue(runner_unavailable(cancelled, CREATED, [ACQUISITION_FAILURE]))
        assigned = job(status="completed", conclusion="failure", runner_id=9, steps=[{"number": 1}])
        self.assertFalse(runner_unavailable(assigned, CREATED, [ACQUISITION_FAILURE]))


class MatrixAdmissionTest(unittest.TestCase):
    def test_queue_exemption_still_requires_the_other_matrix_cells(self):
        queued = job()
        groups = {"unit": 2}
        now = CREATED + timedelta(hours=1)
        pending, failed, waived = assess_jobs(groups, [queued], now, {})
        self.assertIn("unit jobs missing", pending)
        self.assertEqual([], failed)
        self.assertEqual([queued["name"]], waived)

        linux = job("unit (1.27.x, ubuntu)", id=124, status="completed", conclusion="success")
        self.assertEqual(
            ([], [], [queued["name"]]),
            assess_jobs(groups, [queued, linux], now, {}),
        )

    def test_skipped_matrix_preserves_a_real_failure_in_another_job(self):
        skipped = job("unit", status="completed", conclusion="skipped")
        failed = job("lint", id=124, status="completed", conclusion="failure", runner_id=9)
        self.assertEqual(
            ([], ["lint (failure)"], []),
            assess_jobs({"unit": 6, "lint": 1}, [skipped, failed], CREATED, {}),
        )


class WorkflowSelectionTest(unittest.TestCase):
    def setUp(self):
        self.event = {
            "action": "labeled",
            "number": 42,
            "label": {"name": "SLO"},
            "pull_request": {
                "created_at": "2026-12-17T11:00:00Z",
                "updated_at": "2026-12-17T12:00:00Z",
                "head": {"sha": "abc", "ref": "topic", "repo": {"id": 123}},
            },
        }

    def run_record(self, name, **overrides):
        fields = {
            "path": f".github/workflows/{name}",
            "event": "pull_request",
            "head_sha": "abc",
            "head_branch": "topic",
            "head_repository": {"id": 123},
            "pull_requests": [{"number": 42}],
            "created_at": "2026-12-17T11:55:00Z",
            "run_number": 1,
            "display_title": "Earlier title",
        }
        return fields | overrides

    def test_a_label_change_waits_for_new_slo_but_reuses_same_head_tests(self):
        tests = self.run_record("tests.yml")
        stale = self.run_record("slo.yml")
        current = self.run_record(
            "slo.yml",
            created_at="2026-12-17T12:00:01Z",
            run_number=2,
            display_title="PR #42 / labeled / SLO / 2026-12-17T12:00:00Z",
        )
        self.assertEqual({"tests.yml": tests}, matching_runs(self.event, [tests, stale]))
        self.assertEqual(
            {"tests.yml": tests, "slo.yml": current},
            matching_runs(self.event, [stale, current, tests]),
        )

    def test_an_unassociated_fork_run_cannot_satisfy_two_prs(self):
        fork = self.run_record("tests.yml", pull_requests=[])
        other_pr = self.run_record("lint.yml", pull_requests=[{"number": 43}])
        other_sha = self.run_record("lint.yml", head_sha="different")
        self.assertEqual(
            {"tests.yml": fork},
            matching_runs(self.event, [fork, other_pr, other_sha]),
        )
        self.assertEqual({}, matching_runs(self.event, [fork], ambiguous_head=True))

    def test_reopening_a_pr_cannot_reuse_old_success_before_ci_is_scheduled(self):
        self.event["action"] = "reopened"
        old = self.run_record("tests.yml")
        fresh = self.run_record("tests.yml", created_at="2026-12-17T12:00:00Z", run_number=2)
        self.assertEqual({}, matching_runs(self.event, [old]))
        self.assertEqual({"tests.yml": fresh}, matching_runs(self.event, [old, fresh]))


    def test_an_unrelated_unlabel_does_not_hide_a_new_slo_request(self):
        self.event["action"] = "unlabeled"
        self.event["label"]["name"] = "unrelated"
        old = self.run_record("slo.yml")
        label_history = [{
            "event": "labeled",
            "created_at": "2026-12-17T11:59:00Z",
            "label": {"name": "SLO"},
            "actor": {"login": "maintainer"},
        }]
        self.assertEqual({}, matching_runs(self.event, [old], label_history=label_history))


class RunAdmissionTest(unittest.TestCase):
    def test_completed_workflow_requires_real_runner_evidence_to_waive_a_failure(self):
        run = {"id": 8, "status": "completed", "conclusion": "cancelled", "run_attempt": 1}
        mac = job("compare", status="completed", conclusion="cancelled", id=9)
        mac["check_run_url"] = "https://api.github.com/repos/example/sdk/check-runs/9"

        def rows(endpoint, key, **params):
            if endpoint == "actions/runs/8/jobs":
                return [mac]
            return [ACQUISITION_FAILURE]

        self.assertEqual(([], [], ["compare"]), assess_run("benchmarks.yml", run, CREATED, rows))

    def test_nonstarted_job_with_an_ordinary_cancellation_fails_the_workflow(self):
        run = {"id": 8, "status": "completed", "conclusion": "cancelled", "run_attempt": 1}
        mac = job("compare", status="completed", conclusion="cancelled", id=9)
        mac["check_run_url"] = "https://api.github.com/repos/example/sdk/check-runs/9"

        def rows(endpoint, key, **params):
            if endpoint == "actions/runs/8/jobs":
                return [mac]
            return []

        self.assertEqual(
            ([], ["compare (cancelled)"], []),
            assess_run("benchmarks.yml", run, CREATED + timedelta(hours=2), rows),
        )


    def test_a_queued_rerun_cannot_pass_using_the_previous_attempts_runner_failure(self):
        run = {"id": 8, "status": "queued", "created_at": CREATED.isoformat(), "run_attempt": 2}
        old = job("compare", status="completed", conclusion="cancelled", id=9)
        old["check_run_url"] = "https://api.github.com/repos/example/sdk/check-runs/9"

        def rows(endpoint, key, **params):
            if endpoint == "actions/runs/8/jobs":
                return [old]
            return [ACQUISITION_FAILURE]

        pending, failed, waived = assess_run("benchmarks.yml", run, CREATED + timedelta(hours=2), rows)
        self.assertTrue(pending)
        self.assertEqual([], failed)
        self.assertEqual([], waived)

    def test_completed_retry_can_keep_successful_jobs_from_the_previous_attempt(self):
        run = {"id": 8, "status": "completed", "conclusion": "cancelled", "run_attempt": 2}
        current = job(
            "golangci-lint",
            status="completed",
            conclusion="cancelled",
            id=9,
            run_attempt=2,
            check_run_url="https://api.github.com/repos/example/sdk/check-runs/9",
        )
        other_jobs = [
            job(name, id=number, status="completed", conclusion="success", runner_id=9)
            for number, name in enumerate(
                ["golangci-lint-examples", "golangci-lint-slo", "autoformat check"], 10,
            )
        ]

        def rows(endpoint, key, **params):
            if endpoint == "actions/runs/8/jobs":
                return [current, *other_jobs]
            return [ACQUISITION_FAILURE]

        self.assertEqual(
            ([], [], ["golangci-lint"]),
            assess_run("lint.yml", run, CREATED, rows),
        )
