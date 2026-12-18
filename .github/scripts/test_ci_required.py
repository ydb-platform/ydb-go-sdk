import io
import json
import subprocess
import unittest
from contextlib import redirect_stdout
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from ci_required import assess_jobs, assess_run, main, matching_runs, runner_unavailable
from ci_workflows import DEFAULT_EVENTS, Workflow, discover_workflows, matrix_size, workflow_jobs


CREATED = datetime(2026, 12, 17, 12, tzinfo=timezone.utc)
ACQUISITION_FAILURE = {
    "path": ".github",
    "annotation_level": "failure",
    "message": "The job was not acquired by Runner of type hosted even after multiple attempts",
}
REQUIRED_PR_WORKFLOWS = {
    "breaking.yml", "changelog.yml", "check-codegen.yml", "codeql-analysis.yml",
    "examples.yml", "lint.yml", "tests.yml",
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
    def test_unassigned_queue_is_not_proof_of_runner_failure(self):
        self.assertFalse(runner_unavailable(job()))

    def test_only_waives_terminal_cancellation_with_runner_acquisition_failure(self):
        cancelled = job(status="completed", conclusion="cancelled")
        self.assertFalse(runner_unavailable(cancelled))
        self.assertTrue(runner_unavailable(cancelled, [ACQUISITION_FAILURE]))
        assigned = job(status="completed", conclusion="failure", runner_id=9, steps=[{"number": 1}])
        self.assertFalse(runner_unavailable(assigned, [ACQUISITION_FAILURE]))

    def test_runner_failure_requires_the_matching_annotation(self):
        failed = job(status="completed", conclusion="failure")
        self.assertTrue(runner_unavailable(failed, [ACQUISITION_FAILURE]))
        for field, value in (("path", "test.go"), ("annotation_level", "warning"), ("message", "Test failed")):
            with self.subTest(field=field):
                self.assertFalse(runner_unavailable(failed, [ACQUISITION_FAILURE | {field: value}]))


class MatrixAdmissionTest(unittest.TestCase):
    def test_runner_exemption_still_requires_the_other_matrix_cells(self):
        mac = job(status="completed", conclusion="cancelled")
        groups = {"unit": 2}
        annotations = {mac["id"]: [ACQUISITION_FAILURE]}
        pending, failed, waived = assess_jobs(groups, [mac], annotations)
        self.assertIn("unit jobs missing", pending)
        self.assertEqual([], failed)
        self.assertEqual([mac["name"]], waived)

        linux = job("unit (1.27.x, ubuntu)", id=124, status="completed", conclusion="success")
        self.assertEqual(
            ([], [], [mac["name"]]),
            assess_jobs(groups, [mac, linux], annotations),
        )

    def test_skipped_matrix_preserves_a_real_failure_in_another_job(self):
        skipped = job("unit", status="completed", conclusion="skipped")
        failed = job("lint", id=124, status="completed", conclusion="failure", runner_id=9)
        self.assertEqual(
            ([], ["lint (failure)"], []),
            assess_jobs({"unit": 6, "lint": 1}, [skipped, failed], {}),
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
            {"new-check.yaml": []},
            matching_runs(self.event, [], catalog, "gate.yml"),
        )

    def test_actually_scheduled_workflow_is_waited_even_if_local_path_filter_excludes_it(self):
        catalog = {
            "docs.yml": Workflow(DEFAULT_EVENTS, {"docs": 1}, applicable=False),
        }
        run = self.run_record("docs.yml")
        self.assertEqual({}, matching_runs(self.event, [], catalog, "gate.yml"))
        self.assertEqual({"docs.yml": [run]}, matching_runs(self.event, [run], catalog, "gate.yml"))

    def test_label_event_cannot_skip_sync_only_workflow_while_sync_gate_is_unreported(self):
        catalog = {"sync.yml": Workflow(frozenset({"synchronize"}), {"test": 1})}
        self.assertEqual(
            {"sync.yml": []},
            matching_runs(self.event, [], catalog, "gate.yml"),
        )

    def test_retargeting_cannot_reuse_checks_from_the_previous_base(self):
        self.event["action"] = "edited"
        self.event["changes"] = {"base": {"ref": {"from": "release-1"}}}
        catalog = {"tests.yml": Workflow(DEFAULT_EVENTS, {"test": 1})}
        earlier = self.run_record("tests.yml")
        self.assertEqual(
            {"tests.yml": []},
            matching_runs(self.event, [earlier], catalog, "gate.yml"),
        )

    def test_a_label_after_retargeting_still_waits_for_ci_on_the_new_base(self):
        catalog = {
            "tests.yml": Workflow(DEFAULT_EVENTS, {"test": 1}),
            "slo.yml": Workflow(DEFAULT_EVENTS | {"labeled"}, {"slo": 1}, marks_activity=True),
        }
        history = [
            {"event": "base_ref_changed", "created_at": "2026-12-17T11:25:00Z"},
            {"event": "base_ref_changed", "created_at": "2026-12-17T11:59:00Z"},
        ]
        previous = self.run_record("tests.yml", pull_requests=[], created_at="2026-12-17T12:00:02Z")
        slo = self.run_record(
            "slo.yml", pull_requests=[], created_at="2026-12-17T12:00:01Z",
            display_title="PR #42 / labeled / SLO / 2026-12-17T12:00:00Z @ master",
        )
        self.assertEqual(
            {"tests.yml": [], "slo.yml": [slo]},
            matching_runs(self.event, [previous, slo], catalog, "gate.yml", label_history=history),
        )

        synchronized = self.run_record(
            "gate.yml", pull_requests=[], created_at="2026-12-17T12:01:02Z",
            display_title="PR #42 / synchronize / - / 2026-12-17T12:01:00Z @ master",
        )
        new_tests = self.run_record("tests.yml", pull_requests=[], created_at="2026-12-17T12:01:01Z", run_number=2)
        new_slo = self.run_record(
            "slo.yml", pull_requests=[], created_at="2026-12-17T12:01:01Z", run_number=2,
            display_title="PR #42 / synchronize / - / 2026-12-17T12:01:00Z @ master",
        )
        self.assertEqual(
            {"tests.yml": [new_tests], "slo.yml": [new_slo]},
            matching_runs(self.event, [previous, slo, synchronized, new_tests, new_slo], catalog, "gate.yml", label_history=history),
        )

    def test_a_run_linked_to_the_previous_base_does_not_replace_ci_for_the_new_base(self):
        self.event["action"] = "synchronize"
        catalog = {"tests.yml": Workflow(DEFAULT_EVENTS, {"test": 1})}
        earlier = self.run_record(
            "tests.yml", pull_requests=[{"number": 42, "base": {"ref": "release-1"}}],
            created_at="2026-12-17T12:00:02Z", run_number=2,
        )
        fresh = self.run_record(
            "tests.yml", pull_requests=[{"number": 42, "base": {"ref": "master"}}],
            created_at="2026-12-17T12:00:01Z",
        )
        self.assertEqual({"tests.yml": [fresh]}, matching_runs(self.event, [fresh, earlier], catalog, "gate.yml"))

    def test_automatic_retargeting_discards_older_ci_and_activities(self):
        catalog = {"tests.yml": Workflow(DEFAULT_EVENTS, {"test": 1})}
        prior_gate = self.run_record(
            "gate.yml", display_title="PR #42 / synchronize / - / 2026-12-17T11:53:00Z @ master",
        )
        previous = self.run_record("tests.yml", pull_requests=[])
        history = [{"event": "automatic_base_change_succeeded", "created_at": "2026-12-17T11:54:00Z"}]
        self.assertEqual(
            {"tests.yml": []},
            matching_runs(self.event, [prior_gate, previous], catalog, "gate.yml", label_history=history),
        )

    def test_a_label_change_waits_for_new_slo_but_reuses_same_head_tests(self):
        tests = self.run_record("tests.yml")
        stale = self.run_record("slo.yml")
        current = self.run_record(
            "slo.yml",
            created_at="2026-12-17T12:00:01Z",
            run_number=2,
            display_title="PR #42 / labeled / SLO / 2026-12-17T12:00:00Z @ master",
        )
        catalog = {
            "tests.yml": Workflow(DEFAULT_EVENTS, {"unit": 6}),
            "slo.yml": Workflow(DEFAULT_EVENTS | {"labeled"}, {"slo": 1}, marks_activity=True),
        }
        self.assertEqual(
            {"tests.yml": [tests], "slo.yml": []},
            matching_runs(self.event, [tests, stale], catalog, "gate.yml"),
        )
        self.assertEqual(
            {"tests.yml": [tests], "slo.yml": [current]},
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
            {"tests.yml": [fork], "lint.yml": []},
            matching_runs(self.event, [fork, other_pr, other_sha], catalog, "gate.yml"),
        )
        self.assertEqual(
            {"tests.yml": [], "lint.yml": []},
            matching_runs(self.event, [fork], catalog, "gate.yml", ambiguous_head=True),
        )

    def test_explicit_activity_disambiguates_two_prs_from_the_same_fork_head(self):
        catalog = {"tests.yml": Workflow(DEFAULT_EVENTS, {"test": 1}, marks_activity=True)}
        matching = self.run_record(
            "tests.yml", pull_requests=[], created_at="2026-12-17T11:59:59Z",
            display_title="PR #42 / synchronize / - / 2026-12-17T11:59:58Z @ master",
        )
        other = self.run_record(
            "tests.yml", pull_requests=[], created_at="2026-12-17T12:00:02Z", run_number=2,
            display_title="PR #43 / synchronize / - / 2026-12-17T12:00:00Z @ master",
        )
        self.assertEqual({"tests.yml": []}, matching_runs(self.event, [other], catalog, "gate.yml"))
        self.assertEqual(
            {"tests.yml": [matching]}, matching_runs(self.event, [matching, other], catalog, "gate.yml", ambiguous_head=True),
        )

    def test_reopening_a_pr_cannot_reuse_old_success_before_ci_is_scheduled(self):
        self.event["action"] = "reopened"
        old = self.run_record("tests.yml")
        fresh = self.run_record("tests.yml", created_at="2026-12-17T12:00:00Z", run_number=2)
        catalog = {"tests.yml": Workflow(DEFAULT_EVENTS, {"unit": 6})}
        self.assertEqual(
            {"tests.yml": []}, matching_runs(self.event, [old], catalog, "gate.yml"),
        )
        self.assertEqual(
            {"tests.yml": [fresh]}, matching_runs(self.event, [old, fresh], catalog, "gate.yml"),
        )

    def test_new_label_workflow_can_use_run_creation_time_without_a_special_name(self):
        catalog = {"extra.yml": Workflow(frozenset({"labeled"}), {"extra": 1})}
        fresh = self.run_record("extra.yml", created_at="2026-12-17T12:00:01Z")
        self.assertEqual(
            {"extra.yml": [fresh]}, matching_runs(self.event, [fresh], catalog, "gate.yml"),
        )
        self.assertEqual(
            {"extra.yml": []},
            matching_runs(self.event, [self.run_record("extra.yml")], catalog, "gate.yml"),
        )

    def test_previous_gate_activity_keeps_custom_trigger_workflow_in_scope(self):
        catalog = {"extra.yml": Workflow(frozenset({"ready_for_review"}), {"extra": 1})}
        prior = self.run_record(
            "gate.yml",
            display_title="PR #42 / ready_for_review / - / 2026-12-17T11:54:00Z @ master",
        )
        self.assertEqual(
            {"extra.yml": []},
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
            {"slo.yml": []},
            matching_runs(self.event, [old], catalog, "gate.yml", label_history=label_history),
        )

    def test_a_late_run_for_an_older_label_cannot_satisfy_the_new_label(self):
        self.event["label"]["name"] = "no slo"
        catalog = {"benchmarks.yml": Workflow(DEFAULT_EVENTS | {"labeled"}, {"compare": 1}, marks_activity=True)}
        older = self.run_record(
            "benchmarks.yml",
            created_at="2026-12-17T12:00:04Z",
            display_title="PR #42 / labeled / no slo / 2026-12-17T12:00:00Z @ master",
        )
        history = [{
            "event": "labeled",
            "created_at": "2026-12-17T12:00:01Z",
            "label": {"name": "run_benchmarks"},
            "actor": {"login": "maintainer"},
        }]
        self.assertEqual(
            {"benchmarks.yml": []},
            matching_runs(self.event, [older], catalog, "gate.yml", label_history=history),
        )

    def test_matching_label_run_is_selected_before_comparing_run_numbers(self):
        catalog = {"slo.yml": Workflow(DEFAULT_EVENTS | {"labeled"}, {"slo": 1}, marks_activity=True)}
        matching = self.run_record(
            "slo.yml", created_at="2026-12-17T12:00:01Z",
            display_title="PR #42 / labeled / SLO / 2026-12-17T12:00:00Z @ master",
        )
        other = self.run_record(
            "slo.yml", created_at="2026-12-17T12:00:01Z", run_number=2,
            display_title="PR #42 / labeled / no slo / 2026-12-17T12:00:00Z @ master",
        )
        history = [
            {"event": "labeled", "created_at": "2026-12-17T12:00:00Z", "label": {"name": label},
             "actor": {"login": "maintainer"}}
            for label in ("no slo", "SLO")
        ]
        self.assertEqual(
            {"slo.yml": [matching]},
            matching_runs(self.event, [matching, other], catalog, "gate.yml", label_history=history),
        )

    def test_issue_timeline_orders_two_labels_from_the_same_second(self):
        catalog = {"slo.yml": Workflow(DEFAULT_EVENTS | {"labeled"}, {"slo": 1}, marks_activity=True)}
        second = self.run_record(
            "slo.yml", created_at="2026-12-17T12:00:01Z",
            display_title="PR #42 / labeled / no slo / 2026-12-17T12:00:00Z @ master",
        )
        history = [
            {"event": "labeled", "created_at": "2026-12-17T12:00:00Z", "label": {"name": label},
             "actor": {"login": "maintainer"}}
            for label in ("SLO", "no slo")
        ]
        self.assertEqual(
            {"slo.yml": [second]},
            matching_runs(self.event, [second], catalog, "gate.yml", label_history=history),
        )

    def test_incomplete_timeline_cannot_override_a_label_from_the_current_event(self):
        catalog = {"slo.yml": Workflow(DEFAULT_EVENTS | {"labeled"}, {"slo": 1}, marks_activity=True)}
        earlier = self.run_record(
            "slo.yml", created_at="2026-12-17T12:00:01Z",
            display_title="PR #42 / labeled / no slo / 2026-12-17T12:00:00Z @ master",
        )
        history = [{
            "event": "labeled", "created_at": "2026-12-17T12:00:00Z",
            "label": {"name": "no slo"}, "actor": {"login": "maintainer"},
        }]
        self.assertEqual(
            {"slo.yml": []},
            matching_runs(self.event, [earlier], catalog, "gate.yml", label_history=history),
        )

    def test_label_history_from_the_same_second_does_not_replace_a_new_head_event(self):
        self.event["action"] = "synchronize"
        del self.event["label"]
        catalog = {"slo.yml": Workflow(DEFAULT_EVENTS | {"labeled"}, {"slo": 1}, marks_activity=True)}
        fresh = self.run_record(
            "slo.yml", created_at="2026-12-17T12:00:01Z",
            display_title=f"PR #42 / {self.event['action']} / - / 2026-12-17T12:00:00Z @ master",
        )
        history = [{
            "event": "labeled", "created_at": "2026-12-17T12:00:00Z",
            "label": {"name": "SLO"}, "actor": {"login": "maintainer"},
        }]
        self.assertEqual(
            {"slo.yml": [fresh]},
            matching_runs(self.event, [fresh], catalog, "gate.yml", label_history=history),
        )

        labeled = self.run_record(
            "slo.yml", created_at="2026-12-17T12:00:02Z", run_number=2,
            display_title="PR #42 / labeled / SLO / 2026-12-17T12:00:00Z @ master",
        )
        self.assertEqual(
            {"slo.yml": [labeled]},
            matching_runs(self.event, [fresh, labeled], catalog, "gate.yml", label_history=history),
        )

        later = history[0] | {"label": {"name": "second label"}}
        self.assertEqual(
            {"slo.yml": []},
            matching_runs(self.event, [fresh, labeled], catalog, "gate.yml", label_history=[*history, later]),
        )

    def test_reopening_in_issue_timeline_blocks_old_ci_before_reopen_runs_appear(self):
        catalog = {"tests.yml": Workflow(DEFAULT_EVENTS, {"test": 1}, marks_activity=True)}
        old = self.run_record(
            "tests.yml", display_title="PR #42 / opened / - / 2026-12-17T11:54:00Z @ master",
        )
        history = [{"event": "reopened", "created_at": "2026-12-17T11:59:59Z"}]
        self.assertEqual(
            {"tests.yml": []},
            matching_runs(self.event, [old], catalog, "gate.yml", label_history=history),
        )

    def test_synchronize_waits_for_a_label_added_in_the_same_second_after_it(self):
        self.event["action"] = "synchronize"
        self.event["pull_request"]["labels"] = []
        del self.event["label"]
        catalog = {"slo.yml": Workflow(DEFAULT_EVENTS | {"labeled"}, {"slo": 1}, marks_activity=True)}
        synchronized = self.run_record(
            "slo.yml", created_at="2026-12-17T12:00:01Z",
            display_title="PR #42 / synchronize / - / 2026-12-17T12:00:00Z @ master",
        )
        history = [{
            "event": "labeled", "created_at": "2026-12-17T12:00:00Z",
            "label": {"name": "SLO"}, "actor": {"login": "maintainer"},
        }]
        self.assertEqual(
            {"slo.yml": []}, matching_runs(self.event, [synchronized], catalog, "gate.yml", label_history=history),
        )
        self.event["pull_request"]["labels"] = [{"name": "SLO"}]
        self.assertEqual(
            {"slo.yml": [synchronized]},
            matching_runs(self.event, [synchronized], catalog, "gate.yml", label_history=history),
        )

    def test_repeated_label_in_one_second_requires_both_runs_to_be_reported(self):
        catalog = {"slo.yml": Workflow(DEFAULT_EVENTS | {"labeled"}, {"slo": 1}, marks_activity=True)}
        title = "PR #42 / labeled / SLO / 2026-12-17T12:00:00Z @ master"
        first = self.run_record("slo.yml", created_at="2026-12-17T12:00:01Z", display_title=title)
        next_run = self.run_record("slo.yml", created_at="2026-12-17T12:00:02Z", run_number=2, display_title=title)
        history = [
            {"event": action, "created_at": "2026-12-17T12:00:00Z", "label": {"name": "SLO"},
             "actor": {"login": "maintainer"}}
            for action in ("labeled", "unlabeled", "labeled")
        ]
        self.assertEqual({"slo.yml": []}, matching_runs(self.event, [first], catalog, "gate.yml", label_history=history))
        self.assertEqual(
            {"slo.yml": [next_run, first]}, matching_runs(self.event, [first, next_run], catalog, "gate.yml", label_history=history),
        )

    def test_a_late_label_run_does_not_replace_ci_triggered_by_reopening(self):
        self.event["action"] = "reopened"
        del self.event["label"]
        catalog = {"slo.yml": Workflow(DEFAULT_EVENTS | {"labeled"}, {"slo": 1}, marks_activity=True)}
        fresh = self.run_record(
            "slo.yml", created_at="2026-12-17T12:00:01Z",
            display_title=f"PR #42 / {self.event['action']} / - / 2026-12-17T12:00:00Z @ master",
        )
        late = self.run_record(
            "slo.yml", created_at="2026-12-17T12:00:02Z", run_number=2,
            display_title="PR #42 / labeled / SLO / 2026-12-17T11:59:59Z @ master",
        )
        self.assertEqual({"slo.yml": [fresh]}, matching_runs(self.event, [fresh, late], catalog, "gate.yml"))

    def test_a_late_fork_run_cannot_replace_the_reopened_run_on_the_new_base(self):
        self.event["action"] = "reopened"
        del self.event["label"]
        catalog = {"tests.yml": Workflow(DEFAULT_EVENTS, {"test": 1}, marks_activity=True)}
        fresh = self.run_record(
            "tests.yml", pull_requests=[], created_at="2026-12-17T12:00:01Z",
            display_title="PR #42 / reopened / - / 2026-12-17T12:00:00Z @ master",
        )
        late = self.run_record(
            "tests.yml", pull_requests=[], created_at="2026-12-17T12:00:02Z", run_number=2,
            display_title="PR #42 / reopened / - / 2026-12-17T12:00:00Z @ release-1",
        )
        self.assertEqual({"tests.yml": [fresh]}, matching_runs(self.event, [fresh, late], catalog, "gate.yml"))


class RunAdmissionTest(unittest.TestCase):
    def test_workflow_stays_pending_while_a_runner_is_still_queued(self):
        run = {"id": 8, "status": "in_progress", "created_at": CREATED.isoformat(), "run_attempt": 1}
        jobs = [job(), job("unit (1.27.x, ubuntu)", id=124, status="completed", conclusion="success")]

        def rows(endpoint, key, **params):
            return jobs

        pending, failed, waived = assess_run({"unit": 2}, run, rows)

        self.assertTrue(pending)
        self.assertEqual([], failed)
        self.assertEqual([], waived)

    def test_completed_workflow_record_cannot_turn_a_queued_job_into_failure(self):
        run = {"id": 8, "status": "completed", "conclusion": "failure", "run_attempt": 1}

        def rows(endpoint, key, **params):
            return [job()]

        pending, failed, waived = assess_run({"unit": 1}, run, rows)

        self.assertTrue(pending)
        self.assertEqual([], failed)
        self.assertEqual([], waived)

    def test_completed_workflow_requires_real_runner_evidence_to_waive_a_failure(self):
        run = {"id": 8, "status": "completed", "conclusion": "failure", "run_attempt": 1}
        mac = job("compare", status="completed", conclusion="cancelled", id=9)
        mac["check_run_url"] = "https://api.github.com/repos/example/sdk/check-runs/9"

        def rows(endpoint, key, **params):
            if endpoint == "actions/runs/8/jobs":
                return [mac]
            return [ACQUISITION_FAILURE]

        for conclusion in ("cancelled", "failure"):
            with self.subTest(conclusion=conclusion):
                mac["conclusion"] = conclusion
                self.assertEqual(([], [], ["compare"]), assess_run({"compare": 1}, run, rows))
        self.assertEqual(([], ["compare jobs missing"], ["compare"]), assess_run({"compare": 2}, run, rows))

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
            assess_run({"compare": 1}, run, rows),
        )


    def test_a_queued_rerun_cannot_pass_using_the_previous_attempts_runner_failure(self):
        run = {"id": 8, "status": "queued", "created_at": CREATED.isoformat(), "run_attempt": 2}
        old = job("compare", status="completed", conclusion="cancelled", id=9)
        old["check_run_url"] = "https://api.github.com/repos/example/sdk/check-runs/9"

        def rows(endpoint, key, **params):
            if endpoint == "actions/runs/8/jobs":
                return [old]
            return [ACQUISITION_FAILURE]

        pending, failed, waived = assess_run({"compare": 1}, run, rows)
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
            assess_run({record["name"]: 1 for record in [current, *other_jobs]}, run, rows),
        )


class GateTest(unittest.TestCase):
    def test_slo_and_benchmarks_do_not_block_the_gate(self):
        optional = {"benchmarks.yml", "check-slo-label.yml", "slo.yml"}
        directory = Path(__file__).resolve().parents[1] / "workflows"
        catalog = discover_workflows(directory, "ci-required.yml", "master", lambda: [])
        runs = [
            gate_run(
                path=f".github/workflows/{name}",
                display_title="PR #42 / synchronize / - / 2026-12-17T12:00:00Z @ master",
            )
            for name, spec in sorted(catalog.items()) if spec.applicable and name not in optional
        ]
        runs.extend([
            gate_run(
                id=9, path=".github/workflows/check-slo-label.yml", conclusion="failure",
                display_title="PR #42 / synchronize / - / 2026-12-17T12:00:00Z @ master",
            ),
            gate_run(
                id=10, path=".github/workflows/benchmarks.yml", status="queued", conclusion=None,
                display_title="PR #42 / synchronize / - / 2026-12-17T12:00:00Z @ master",
            ),
        ])
        responses = {
            "actions/runs": runs,
            "issues/42/events": [],
            "actions/runs/9/jobs": [job("check-slo-label", status="completed", conclusion="failure", runner_id=9)],
        }

        def rows(endpoint, key, **params):
            return responses[endpoint]

        code, output, _ = run_gate(gate_event(), None, rows)

        self.assertEqual(0, code, output)

    def test_a_job_failure_blocks_the_gate_even_with_a_runner_exception(self):
        mac = job("mac", id=9, status="completed", conclusion="cancelled", check_run_url="/check-runs/9")
        linux = job("linux", id=10, status="completed", conclusion="failure", runner_id=9)
        responses = {
            "actions/runs": [gate_run(conclusion="failure")],
            "issues/42/events": [],
            "actions/runs/8/jobs": [mac, linux],
            "check-runs/9/annotations": [ACQUISITION_FAILURE],
        }

        def rows(endpoint, key, **params):
            if endpoint == "actions/runs/8/jobs":
                self.assertEqual("all", params.get("filter"))
            return responses[endpoint]

        workflows = {"tests.yml": Workflow(DEFAULT_EVENTS, {"mac": 1, "linux": 1})}
        code, output, _ = run_gate(gate_event(), workflows, rows)

        self.assertEqual(1, code)
        self.assertIn("Runner unavailable, excluding tests.yml: mac", output)
        self.assertIn("Failed: tests.yml: linux (failure)", output)

    def test_gate_waits_for_the_latest_label_from_the_issue_timeline(self):
        earlier = gate_run(
            path=".github/workflows/changelog.yml",
            display_title="PR #42 / labeled / no changelog / 2026-12-17T12:00:00Z @ master",
            created_at="2026-12-17T12:00:04Z", conclusion="skipped",
        )
        latest = gate_run(
            path=".github/workflows/changelog.yml",
            display_title="PR #42 / unlabeled / no changelog / 2026-12-17T12:00:01Z @ master",
            created_at="2026-12-17T12:00:05Z", run_number=2,
        )
        snapshots = iter([[earlier], [earlier, latest]])
        history = [{
            "event": "unlabeled", "created_at": "2026-12-17T12:00:01Z",
            "label": {"name": "no changelog"}, "actor": {"login": "maintainer"},
        }]

        def rows(endpoint, key, **params):
            if endpoint == "actions/runs":
                return next(snapshots)
            self.assertEqual("issues/42/events", endpoint)
            return history

        event = gate_event(action="labeled", label={"name": "no changelog"})
        directory = Path(__file__).resolve().parents[1] / "workflows"
        workflow = discover_workflows(directory, "ci-required.yml", "master", lambda: [])["changelog.yml"]
        code, output, waits = run_gate(event, {"changelog.yml": workflow}, rows, expected_waits=1)

        self.assertEqual(0, code)
        self.assertEqual(1, len(waits))
        self.assertIn("Waiting for changelog.yml: workflow not reported", output)

    def test_gate_accepts_skipped_changelog_after_the_skip_label_is_added(self):
        failing = gate_run(
            path=".github/workflows/changelog.yml", conclusion="failure",
            display_title="PR #42 / synchronize / - / 2026-12-17T11:59:58Z @ master",
        )
        directory = Path(__file__).resolve().parents[1] / "workflows"
        workflow = discover_workflows(directory, "ci-required.yml", "master", lambda: [])["changelog.yml"]

        for label in ("no changelog", "No Changelog"):
            with self.subTest(label=label):
                skipped = gate_run(
                    id=9, path=".github/workflows/changelog.yml", run_number=2, conclusion="skipped",
                    display_title=f"PR #42 / labeled / {label} / 2026-12-17T12:00:00Z @ master",
                )
                snapshots = iter([[failing], [failing, skipped]])

                def rows(endpoint, key, **params):
                    if endpoint == "actions/runs":
                        return next(snapshots)
                    if endpoint == "actions/runs/8/jobs":
                        return [job("changelog", status="completed", conclusion="failure", runner_id=9)]
                    self.assertEqual("issues/42/events", endpoint)
                    return []

                event = gate_event(action="labeled", label={"name": label})
                code, output, waits = run_gate(event, {"changelog.yml": workflow}, rows, expected_waits=1)

                self.assertEqual(0, code, output)
                self.assertEqual(1, len(waits))

    def test_optional_labels_do_not_replace_a_failing_changelog(self):
        failing = gate_run(
            path=".github/workflows/changelog.yml", conclusion="failure",
            display_title="PR #42 / unlabeled / no changelog / 2026-12-17T11:59:58Z @ master",
        )
        directory = Path(__file__).resolve().parents[1] / "workflows"
        workflow = discover_workflows(directory, "ci-required.yml", "master", lambda: [])["changelog.yml"]

        for action, label in (("labeled", "SLO"), ("unlabeled", "no slo"), ("labeled", "run_benchmarks")):
            with self.subTest(action=action, label=label):
                skipped = gate_run(
                    id=9, path=".github/workflows/changelog.yml", run_number=2, conclusion="skipped",
                    display_title=f"PR #42 / {action} / {label} / 2026-12-17T12:00:00Z @ master",
                )
                responses = {
                    "actions/runs": [failing, skipped],
                    "issues/42/events": [],
                    "actions/runs/8/jobs": [job("changelog", status="completed", conclusion="failure", runner_id=9)],
                }

                def rows(endpoint, key, **params):
                    return responses[endpoint]

                event = gate_event(action=action, label={"name": label})
                code, output, _ = run_gate(event, {"changelog.yml": workflow}, rows)

                self.assertEqual(1, code, output)
                self.assertIn("Failed: changelog.yml: changelog (failure)", output)

    def test_optional_label_does_not_satisfy_an_unreported_changelog(self):
        skipped = gate_run(
            path=".github/workflows/changelog.yml", run_number=2, conclusion="skipped",
            display_title="PR #42 / labeled / SLO / 2026-12-17T12:00:00Z @ master",
        )
        synchronized = gate_run(
            path=".github/workflows/changelog.yml",
            display_title="PR #42 / synchronize / - / 2026-12-17T11:59:58Z @ master",
        )
        snapshots = iter([[skipped], [skipped, synchronized]])

        def rows(endpoint, key, **params):
            if endpoint == "actions/runs":
                return next(snapshots)
            self.assertEqual("issues/42/events", endpoint)
            return []

        event = gate_event(action="labeled", label={"name": "SLO"})
        directory = Path(__file__).resolve().parents[1] / "workflows"
        workflow = discover_workflows(directory, "ci-required.yml", "master", lambda: [])["changelog.yml"]
        code, output, waits = run_gate(event, {"changelog.yml": workflow}, rows, expected_waits=1)

        self.assertEqual(0, code)
        self.assertEqual(1, len(waits))
        self.assertIn("Waiting for changelog.yml: workflow not reported", output)

    def test_optional_label_history_does_not_reassign_an_older_changelog_label(self):
        synchronized = gate_run(
            path=".github/workflows/changelog.yml", conclusion="skipped",
            display_title="PR #42 / synchronize / - / 2026-12-17T12:00:00Z @ master",
        )
        history = [
            {"event": action, "created_at": "2026-12-17T12:00:00Z", "label": {"name": label},
             "actor": {"login": "maintainer"}}
            for action, label in (("labeled", "SLO"), ("unlabeled", "SLO"), ("labeled", "no changelog"))
        ]
        responses = {"actions/runs": [synchronized], "issues/42/events": history}

        def rows(endpoint, key, **params):
            return responses[endpoint]

        event = gate_event()
        event["pull_request"]["labels"] = [{"name": "no changelog"}]
        directory = Path(__file__).resolve().parents[1] / "workflows"
        workflow = discover_workflows(directory, "ci-required.yml", "master", lambda: [])["changelog.yml"]
        code, output, _ = run_gate(event, {"changelog.yml": workflow}, rows)

        self.assertEqual(0, code, output)

    def test_gate_waits_if_a_changelog_result_disagrees_with_new_label_state(self):
        directory = Path(__file__).resolve().parents[1] / "workflows"
        workflow = discover_workflows(directory, "ci-required.yml", "master", lambda: [])["changelog.yml"]
        for action in ("labeled", "unlabeled"):
            with self.subTest(action=action):
                adding_skip = action == "labeled"
                synchronized = gate_run(
                    path=".github/workflows/changelog.yml",
                    conclusion="failure" if adding_skip else "skipped",
                    display_title="PR #42 / synchronize / - / 2026-12-17T12:00:00Z @ master",
                )
                latest = gate_run(
                    id=9, path=".github/workflows/changelog.yml", run_number=2,
                    conclusion="skipped" if adding_skip else "failure",
                    display_title=f"PR #42 / {action} / no changelog / 2026-12-17T12:00:00Z @ master",
                )
                snapshots = iter([[synchronized], [synchronized, latest]])
                history = [{
                    "event": action, "created_at": "2026-12-17T12:00:00Z", "label": {"name": label},
                    "actor": {"login": "maintainer"},
                } for label in ("no changelog", "SLO")]

                def rows(endpoint, key, **params):
                    if endpoint == "actions/runs":
                        return next(snapshots)
                    if endpoint in {"actions/runs/8/jobs", "actions/runs/9/jobs"}:
                        return [job("changelog", status="completed", conclusion="failure", runner_id=9)]
                    self.assertEqual("issues/42/events", endpoint)
                    return history

                event = gate_event(action=action, label={"name": "SLO"})
                event["pull_request"]["labels"] = [{"name": "no changelog"}, {"name": "SLO"}] if adding_skip else []
                code, output, waits = run_gate(event, {"changelog.yml": workflow}, rows, expected_waits=1)

                self.assertEqual(0 if adding_skip else 1, code, output)
                self.assertEqual(1, len(waits))


class WorkflowDiscoveryTest(unittest.TestCase):
    def test_all_lint_jobs_run_regardless_of_pr_labels(self):
        workflow = Path(__file__).resolve().parents[1] / "workflows" / "lint.yml"
        self.assertNotIn("no lint", workflow.read_text().casefold())

    def test_changelog_runs_on_its_own_label_changes_and_honors_the_skip(self):
        workflow = Path(__file__).resolve().parents[1] / "workflows" / "changelog.yml"
        definition = json.loads(subprocess.check_output(["yq", "-o=json", ".", str(workflow)]))
        self.assertEqual(
            {"opened", "reopened", "synchronize", "labeled", "unlabeled"},
            set(definition["on"]["pull_request"]["types"]),
        )
        condition = definition["jobs"]["changelog"]["if"]
        self.assertIn("github.event.label.name == 'no changelog'", condition)
        self.assertIn("!contains(github.event.pull_request.labels.*.name, 'no changelog')", condition)

    def test_repository_pr_workflows_record_the_event_and_base(self):
        directory = Path(__file__).resolve().parents[1] / "workflows"
        catalog = discover_workflows(directory, "ci-required.yml", "master", lambda: [])
        self.assertEqual(set(), REQUIRED_PR_WORKFLOWS - {name for name, spec in catalog.items() if spec.applicable})
        self.assertEqual([], [name for name in sorted(REQUIRED_PR_WORKFLOWS) if not catalog[name].marks_activity])
        marker = (
            "format('PR #{0} / {1} / {2} / {3} @ {4}', github.event.number, github.event.action, "
            "github.event.label.name || '-', github.event.pull_request.updated_at, github.event.pull_request.base.ref)"
        )
        for name in sorted(REQUIRED_PR_WORKFLOWS | {"ci-required.yml"}):
            with self.subTest(workflow=name):
                content = (directory / name).read_text()
                run_name = content.split("\nrun-name:", 1)[1].split("\non:", 1)[0]
                self.assertIn(marker, " ".join(run_name.split()))

    def test_new_pull_request_workflow_is_discovered_from_its_file(self):
        with TemporaryDirectory() as directory:
            workflows = Path(directory)
            (workflows / "new-check.yaml").write_text(
                "on: [pull_request, push]\n"
                "run-name: 'PR #{0} / {1} / {2} / {3} @ {4}'\n"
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
        self.assertTrue(catalog["new-check.yaml"].marks_activity)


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
        axes = {"os": ["linux", "windows"], "version": ["old", "new"]}
        removed = [{"os": "windows", "version": "old"}]
        self.assertEqual(
            3,
            matrix_size({**axes, "exclude": removed}),
        )
        self.assertEqual(4, matrix_size({**axes, "exclude": removed, "include": removed}))
        self.assertEqual(2, matrix_size({"include": [{"os": "windows"}, {"os": "linux"}]}))
        self.assertIsNone(matrix_size("${{ fromJSON(needs.plan.outputs.matrix) }}"))


    def test_overlapping_job_names_disable_early_runner_waiver(self):
        definition = {
            "jobs": {
                "test": {"strategy": {"matrix": {"os": ["linux", "windows"]}}},
                "smoke": {"name": "test (smoke)"},
            },
        }
        self.assertIsNone(workflow_jobs(definition))


def gate_event(**overrides):
    return {
        "action": "synchronize",
        "number": 42,
        "pull_request": {
            "created_at": "2026-12-17T11:00:00Z",
            "updated_at": "2026-12-17T12:00:00Z",
            "base": {"ref": "master"},
            "head": {"sha": "abc", "ref": "topic", "repo": {"id": 123, "owner": {"login": "fork"}}},
        },
    } | overrides


def gate_run(**overrides):
    return {
        "id": 8, "path": ".github/workflows/tests.yml", "run_number": 1, "run_attempt": 1,
        "event": "pull_request", "head_sha": "abc", "head_branch": "topic", "head_repository": {"id": 123},
        "pull_requests": [{"number": 42}], "created_at": "2026-12-17T12:00:01Z",
        "status": "completed", "conclusion": "success",
    } | overrides


def run_gate(event, workflows, rows, expected_waits=0):
    output = io.StringIO()
    waits = []

    def discover(directory, gate, base, changed_paths):
        if workflows is not None:
            return workflows
        directory = Path(__file__).resolve().parents[1] / "workflows"
        return discover_workflows(directory, gate, base, changed_paths)

    def wait(seconds):
        if len(waits) == expected_waits:
            raise AssertionError("Unexpected attempt to wait for GitHub Actions")
        waits.append(seconds)
    with TemporaryDirectory() as directory:
        event_path = Path(directory) / "event.json"
        event_path.write_text(json.dumps(event))
        with (
            patch.dict("os.environ", {
                "GITHUB_EVENT_PATH": str(event_path),
                "GITHUB_WORKFLOW_REF": "example/sdk/.github/workflows/ci-required.yml@refs/pull/42/merge",
            }),
            patch("ci_required.discover_workflows", new=discover),
            patch("ci_required.github_rows", new=rows),
            patch("ci_required.time.sleep", new=wait),
            redirect_stdout(output),
        ):
            code = main()
    return code, output.getvalue(), waits
