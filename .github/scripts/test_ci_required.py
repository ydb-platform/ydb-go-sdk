import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from ci_required import assess_jobs, assess_run, matching_runs, runner_unavailable
from ci_workflows import DEFAULT_EVENTS, Workflow, discover_workflows, matrix_size, workflow_jobs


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
                "base": {"ref": "master"},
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

    def test_a_discovered_workflow_is_required_before_its_run_is_registered(self):
        self.event["action"] = "synchronize"
        catalog = {
            "new-check.yaml": Workflow(DEFAULT_EVENTS, {"verify": 1}),
        }
        self.assertEqual(
            {"new-check.yaml": None},
            matching_runs(self.event, [], catalog, "gate.yml"),
        )

    def test_actually_scheduled_workflow_is_waited_even_if_local_path_filter_excludes_it(self):
        catalog = {
            "docs.yml": Workflow(DEFAULT_EVENTS, {"docs": 1}, applicable=False),
        }
        run = self.run_record("docs.yml")
        self.assertEqual({}, matching_runs(self.event, [], catalog, "gate.yml"))
        self.assertEqual({"docs.yml": run}, matching_runs(self.event, [run], catalog, "gate.yml"))

    def test_label_event_cannot_skip_sync_only_workflow_while_sync_gate_is_unreported(self):
        catalog = {"sync.yml": Workflow(frozenset({"synchronize"}), {"test": 1})}
        self.assertEqual(
            {"sync.yml": None},
            matching_runs(self.event, [], catalog, "gate.yml"),
        )

    def test_retargeting_cannot_reuse_checks_from_the_previous_base(self):
        self.event["action"] = "edited"
        self.event["changes"] = {"base": {"ref": {"from": "release-1"}}}
        catalog = {"tests.yml": Workflow(DEFAULT_EVENTS, {"test": 1})}
        earlier = self.run_record("tests.yml")
        self.assertEqual(
            {"tests.yml": None},
            matching_runs(self.event, [earlier], catalog, "gate.yml"),
        )

    def test_a_label_change_waits_for_new_slo_but_reuses_same_head_tests(self):
        tests = self.run_record("tests.yml")
        stale = self.run_record("slo.yml")
        current = self.run_record(
            "slo.yml",
            created_at="2026-12-17T12:00:01Z",
            run_number=2,
            display_title="PR #42 / labeled / SLO / 2026-12-17T12:00:00Z",
        )
        catalog = {
            "tests.yml": Workflow(DEFAULT_EVENTS, {"unit": 6}),
            "slo.yml": Workflow(DEFAULT_EVENTS | {"labeled"}, {"slo": 1}, marks_labels=True),
        }
        self.assertEqual(
            {"tests.yml": tests, "slo.yml": None},
            matching_runs(self.event, [tests, stale], catalog, "gate.yml"),
        )
        self.assertEqual(
            {"tests.yml": tests, "slo.yml": current},
            matching_runs(self.event, [stale, current, tests], catalog, "gate.yml"),
        )

    def test_an_unassociated_fork_run_cannot_satisfy_two_prs(self):
        fork = self.run_record("tests.yml", pull_requests=[])
        other_pr = self.run_record("lint.yml", pull_requests=[{"number": 43}])
        other_sha = self.run_record("lint.yml", head_sha="different")
        catalog = {
            "tests.yml": Workflow(DEFAULT_EVENTS, {"unit": 6}),
            "lint.yml": Workflow(DEFAULT_EVENTS, {"lint": 1}),
        }
        self.assertEqual(
            {"tests.yml": fork, "lint.yml": None},
            matching_runs(self.event, [fork, other_pr, other_sha], catalog, "gate.yml"),
        )
        self.assertEqual(
            {"tests.yml": None, "lint.yml": None},
            matching_runs(self.event, [fork], catalog, "gate.yml", ambiguous_head=True),
        )

    def test_reopening_a_pr_cannot_reuse_old_success_before_ci_is_scheduled(self):
        self.event["action"] = "reopened"
        old = self.run_record("tests.yml")
        fresh = self.run_record("tests.yml", created_at="2026-12-17T12:00:00Z", run_number=2)
        catalog = {"tests.yml": Workflow(DEFAULT_EVENTS, {"unit": 6})}
        self.assertEqual(
            {"tests.yml": None}, matching_runs(self.event, [old], catalog, "gate.yml"),
        )
        self.assertEqual(
            {"tests.yml": fresh}, matching_runs(self.event, [old, fresh], catalog, "gate.yml"),
        )

    def test_new_label_workflow_can_use_run_creation_time_without_a_special_name(self):
        catalog = {"extra.yml": Workflow(frozenset({"labeled"}), {"extra": 1})}
        fresh = self.run_record("extra.yml", created_at="2026-12-17T12:00:01Z")
        self.assertEqual(
            {"extra.yml": fresh}, matching_runs(self.event, [fresh], catalog, "gate.yml"),
        )
        self.assertEqual(
            {"extra.yml": None},
            matching_runs(self.event, [self.run_record("extra.yml")], catalog, "gate.yml"),
        )

    def test_previous_gate_activity_keeps_custom_trigger_workflow_in_scope(self):
        catalog = {"extra.yml": Workflow(frozenset({"ready_for_review"}), {"extra": 1})}
        prior = self.run_record(
            "gate.yml",
            display_title="PR #42 / ready_for_review / - / 2026-12-17T11:54:00Z",
        )
        self.assertEqual(
            {"extra.yml": None},
            matching_runs(self.event, [prior], catalog, "gate.yml"),
        )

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
        catalog = {"slo.yml": Workflow(DEFAULT_EVENTS | {"labeled"}, {"slo": 1})}
        self.assertEqual(
            {"slo.yml": None},
            matching_runs(self.event, [old], catalog, "gate.yml", label_history=label_history),
        )


class RunAdmissionTest(unittest.TestCase):
    def test_completed_workflow_requires_real_runner_evidence_to_waive_a_failure(self):
        run = {"id": 8, "status": "completed", "conclusion": "cancelled", "run_attempt": 1}
        mac = job("compare", status="completed", conclusion="cancelled", id=9)
        mac["check_run_url"] = "https://api.github.com/repos/example/sdk/check-runs/9"

        def rows(endpoint, key, **params):
            if endpoint == "actions/runs/8/jobs":
                return [mac]
            return [ACQUISITION_FAILURE]

        self.assertEqual(([], [], ["compare"]), assess_run({"compare": 1}, run, CREATED, rows))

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
            assess_run({"compare": 1}, run, CREATED + timedelta(hours=2), rows),
        )


    def test_a_queued_rerun_cannot_pass_using_the_previous_attempts_runner_failure(self):
        run = {"id": 8, "status": "queued", "created_at": CREATED.isoformat(), "run_attempt": 2}
        old = job("compare", status="completed", conclusion="cancelled", id=9)
        old["check_run_url"] = "https://api.github.com/repos/example/sdk/check-runs/9"

        def rows(endpoint, key, **params):
            if endpoint == "actions/runs/8/jobs":
                return [old]
            return [ACQUISITION_FAILURE]

        pending, failed, waived = assess_run({"compare": 1}, run, CREATED + timedelta(hours=2), rows)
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
            assess_run({record["name"]: 1 for record in [current, *other_jobs]}, run, CREATED, rows),
        )


class WorkflowDiscoveryTest(unittest.TestCase):
    def test_new_pull_request_workflow_is_discovered_from_its_file(self):
        with TemporaryDirectory() as directory:
            workflows = Path(directory)
            (workflows / "new-check.yaml").write_text(
                "on: [pull_request, push]\n"
                "jobs:\n"
                "  verify:\n"
                "    strategy:\n"
                "      matrix:\n"
                "        os: [linux, windows]\n"
                "        version: [old, new]\n"
            )
            (workflows / "release.yml").write_text(
                "on:\n  pull_request:\n    branches: [release-*]\njobs: {build: {}}\n"
            )
            (workflows / "gate.yml").write_text(
                "on: pull_request\njobs: {ci-required: {}}\n"
            )

            catalog = discover_workflows(workflows, "gate.yml", "master", lambda: [])

        self.assertEqual(["new-check.yaml"], [name for name, spec in catalog.items() if spec.applicable])
        self.assertNotIn("gate.yml", catalog)
        self.assertEqual({"opened", "reopened", "synchronize"}, catalog["new-check.yaml"].events)
        self.assertEqual({"verify": 4}, catalog["new-check.yaml"].jobs)


    def test_path_filters_use_the_changed_files_and_preserve_negated_patterns(self):
        with TemporaryDirectory() as directory:
            workflows = Path(directory)
            (workflows / "docs.yml").write_text(
                "on:\n  pull_request:\n    paths: ['docs/**', '!docs/drafts/**']\njobs: {docs: {}}\n"
            )
            (workflows / "release.yml").write_text(
                "on:\n  pull_request:\n    branches-ignore: [master]\njobs: {build: {}}\n"
            )
            excluded = discover_workflows(workflows, "gate.yml", "master", lambda: ["docs/drafts/a.md"])
            included = discover_workflows(workflows, "gate.yml", "master", lambda: ["docs/public/a.md"])

        self.assertFalse(any(spec.applicable for spec in excluded.values()))
        self.assertEqual({"docs.yml"}, {name for name, spec in included.items() if spec.applicable})

    def test_static_and_runtime_matrices_have_different_inventory_guarantees(self):
        self.assertEqual(
            4,
            matrix_size({
                "os": ["linux", "windows"],
                "version": ["old", "new"],
                "exclude": [{"os": "windows", "version": "old"}],
                "include": [{"os": "windows", "version": "old"}],
            }),
        )
        self.assertIsNone(matrix_size("${{ fromJSON(needs.plan.outputs.matrix) }}"))


    def test_overlapping_job_names_disable_early_runner_waiver(self):
        definition = {
            "jobs": {
                "test": {"strategy": {"matrix": {"os": ["linux", "windows"]}}},
                "smoke": {"name": "test (smoke)"},
            },
        }
        self.assertIsNone(workflow_jobs(definition))
