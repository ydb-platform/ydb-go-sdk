import io
import json
import subprocess
import unittest
from contextlib import redirect_stdout
from functools import cache
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from ci_required import assess_run, main, matching_runs, runner_unavailable
from ci_workflows import DEFAULT_EVENTS, Workflow, discover_workflows, matrix_size, workflow_jobs


WORKFLOWS = Path(__file__).resolve().parents[1] / "workflows"
GATE = "ci-required.yml"
GATE_REF = f"example/sdk/.github/workflows/{GATE}@refs/pull/42/merge"
TESTS = "tests.yml"
CHANGELOG = "changelog.yml"
EXTRA = "extra-check.yaml"
REQUIRED = {TESTS, CHANGELOG, "breaking.yml", "check-codegen.yml", "codeql-analysis.yml", "examples.yml", "lint.yml"}
OPTIONAL = {"benchmarks.yml", "check-slo-label.yml", "slo.yml"}
CURRENT = "2026-12-17T12:00:00Z"
EARLIER = "2026-12-17T11:59:58Z"
LATER = "2026-12-17T12:00:02Z"
ACQUISITION_FAILURE = {
    "path": ".github",
    "annotation_level": "failure",
    "message": "The job was not acquired by Runner of type hosted even after multiple attempts",
}


class RunnerTest(unittest.TestCase):
    def test_only_confirmed_acquisition_failures_allow_a_waiver(self):
        samples = {
            "queued": (job(status="queued", conclusion=None), [ACQUISITION_FAILURE], False),
            "ordinary cancellation": (job(conclusion="cancelled"), [], False),
            "confirmed cancellation": (job(conclusion="cancelled"), [ACQUISITION_FAILURE], True),
            "confirmed failure": (job(), [ACQUISITION_FAILURE], True),
            "assigned runner": (job(runner_id=7, steps=[{"number": 1}]), [ACQUISITION_FAILURE], False),
        }
        for name, (record, annotations, expected) in samples.items():
            with self.subTest(name=name):
                self.assertEqual(expected, runner_unavailable(record, annotations))
        for field, value in (("path", "test.go"), ("annotation_level", "warning"), ("message", "Test failed")):
            with self.subTest(field=field):
                self.assertFalse(runner_unavailable(job(), [ACQUISITION_FAILURE | {field: value}]))

    def test_waiver_requires_all_other_matrix_cells_to_pass(self):
        mac = job("unit (macOS)")
        linux = job("unit (ubuntu)", id=10, conclusion="success", runner_id=9)
        for jobs, failures in (([mac], ["unit jobs missing"]), ([mac, linux], [])):
            with self.subTest(jobs=len(jobs)):
                rows = job_rows(jobs, annotations=[ACQUISITION_FAILURE])
                result = assess_run({"unit": 2}, run(conclusion="failure"), rows)
                self.assertEqual(([], failures, [mac["name"]]), result)

    def test_a_skipped_matrix_preserves_a_real_failure(self):
        jobs = [job("unit", conclusion="skipped"), job("lint", id=10, runner_id=9)]
        result = assess_run({"unit": 6, "lint": 1}, run(conclusion="failure"), job_rows(jobs))
        self.assertEqual(([], ["lint (failure)"], []), result)

    def test_incomplete_run_or_current_attempt_is_pending(self):
        cases = {
            "queued retry": (run(status="queued", run_attempt=2), [job(conclusion="cancelled")]),
            "running workflow": (run(status="in_progress", conclusion=None), [job(status="queued", conclusion=None)]),
            "queued job": (run(conclusion="failure"), [job(status="queued", conclusion=None)]),
            "newer attempt reported": (run(conclusion="failure"), [job(run_attempt=2, status="queued", conclusion=None)]),
        }
        for name, (record, jobs) in cases.items():
            with self.subTest(name=name):
                pending, failed, waived = assess_run({"unit": 1}, record, job_rows(jobs, [ACQUISITION_FAILURE]))
                self.assertTrue(pending)
                self.assertEqual(([], []), (failed, waived))

    def test_terminal_failure_or_cancellation_blocks_without_the_annotation(self):
        for conclusion in ("failure", "cancelled"):
            with self.subTest(conclusion=conclusion):
                rows = job_rows([job(conclusion=conclusion)])
                result = assess_run({"unit": 1}, run(conclusion=conclusion), rows)
                self.assertEqual(([], [f"unit ({conclusion})"], []), result)

    def test_completed_retry_keeps_successful_jobs_from_the_previous_attempt(self):
        mac = job("mac", run_attempt=3, conclusion="cancelled")
        linux = job("linux", id=10, conclusion="success", runner_id=9)
        failed_linux = job("linux", id=11, run_attempt=2, runner_id=9)
        record = run(run_attempt=3, conclusion="cancelled")
        for jobs, failures in (([mac, linux], []), ([mac, linux, failed_linux], ["linux jobs missing"])):
            with self.subTest(failures=failures):
                result = assess_run({"mac": 1, "linux": 1}, record, job_rows(jobs, [ACQUISITION_FAILURE]))
                self.assertEqual(([], failures, ["mac"]), result)


class SelectionTest(unittest.TestCase):
    def test_missing_required_run_stays_pending(self):
        workflow = Workflow(frozenset({"synchronize"}), {"unit": 1})
        catalog = {TESTS: workflow}
        self.assertEqual({TESTS: []}, select([], catalog=catalog))
        self.assertEqual({TESTS: []}, select([], event=pr_event("labeled", "topic"), catalog=catalog))

    def test_path_excluded_workflow_is_waited_for_if_scheduled(self):
        catalog = {EXTRA: Workflow(DEFAULT_EVENTS, {"docs": 1}, applicable=False)}
        scheduled = run(EXTRA)
        self.assertEqual({}, select([], catalog=catalog))
        self.assertEqual({EXTRA: [scheduled]}, select([scheduled], catalog=catalog))

    def test_retarget_discards_previous_runs_until_ci_on_the_new_base(self):
        old = run(action="synchronize", at=EARLIER, pull_requests=[])
        fresh = run(action="synchronize", at=LATER, created_at=LATER, pull_requests=[])
        late_old = old | {"run_number": 4, "created_at": LATER}
        edited = pr_event("edited", changes={"base": {"ref": {"from": "release-1"}}})
        self.assertEqual({TESTS: []}, select([old], event=edited))
        for action in ("base_ref_changed", "automatic_base_change_succeeded"):
            with self.subTest(action=action):
                history = [change(action)]
                event = pr_event("labeled", "SLO")
                self.assertEqual({TESTS: []}, select([old, late_old], event=event, history=history))
                self.assertEqual({TESTS: [fresh]}, select([late_old, fresh], event=event, history=history))

    def test_retarget_also_discards_delayed_unmarked_runs_after_edit(self):
        old = run(action=None, pull_requests=[])
        old_gate = run(GATE, action="synchronize", at=EARLIER, pull_requests=[])
        new = run(action=None, pull_requests=[], run_number=2, created_at=LATER)
        synchronized = run(GATE, action="synchronize", at=LATER, created_at=LATER, pull_requests=[])
        catalog = {TESTS: Workflow(DEFAULT_EVENTS, {"unit": 1})}
        history = [change("base_ref_changed", at=EARLIER)]
        event = pr_event("labeled", "topic")
        self.assertEqual({TESTS: []}, select([old, old_gate], event, catalog, history))
        self.assertEqual({TESTS: [new]}, select([old, new, synchronized], event, catalog, history))

    def test_run_must_match_pr_head_and_base(self):
        fresh = run(action="reopened", pull_requests=[])
        candidates = {
            "unrelated PR": run(action="reopened", pr=43, pull_requests=[]),
            "unrelated head": run(action="reopened", head_sha="different"),
            "unrelated base": run(action="reopened", base="release-1", pull_requests=[]),
            "unrelated linked base": run(action="reopened", pull_requests=[{"number": 42, "base": {"ref": "release-1"}}]),
        }
        for reason, invalid in candidates.items():
            with self.subTest(reason=reason):
                runs = [fresh, invalid | {"run_number": 2}]
                self.assertEqual({TESTS: [fresh]}, select(runs, pr_event("reopened"), ambiguous_head=True))

    def test_unmarked_fork_run_needs_an_unambiguous_head(self):
        catalog = {TESTS: Workflow(DEFAULT_EVENTS, {"unit": 1})}
        fork = run(action=None, pull_requests=[])
        unrelated = run(action=None, pr=43, run_number=2)
        self.assertEqual({TESTS: [fork]}, select([fork, unrelated], catalog=catalog))
        self.assertEqual({TESTS: []}, select([fork], catalog=catalog, ambiguous_head=True))

    def test_reopening_waits_for_current_activity(self):
        old = run(action="opened", at=EARLIER)
        fresh = run(action="reopened")
        for event, history in ((pr_event("reopened"), []), (pr_event("labeled", "SLO"), [change("reopened")])):
            with self.subTest(event=event["action"]):
                self.assertEqual({TESTS: []}, select([old], event, history=history))
                self.assertEqual({TESTS: [fresh]}, select([old, fresh], event, history=history))

    def test_label_refresh_requires_the_right_event_but_reuses_unchanged_ci(self):
        catalog = default_catalog(TESTS, CHANGELOG)
        tests = run(action="synchronize", at=EARLIER)
        late = run(CHANGELOG, "labeled", "no changelog", at=EARLIER, run_number=2)
        fresh = run(CHANGELOG, "unlabeled", "no changelog")
        event = pr_event("unlabeled", "no changelog")
        self.assertEqual({TESTS: [tests], CHANGELOG: []}, select([tests, late], event, catalog))
        self.assertEqual({TESTS: [tests], CHANGELOG: [fresh]}, select([tests, late, fresh], event, catalog))

    def test_a_late_label_run_does_not_replace_changelog_when_reopened(self):
        fresh = run(CHANGELOG, "reopened")
        late = run(CHANGELOG, "labeled", "no changelog", at=EARLIER, run_number=2)
        selected = select([fresh, late], pr_event("reopened"), default_catalog(CHANGELOG))
        self.assertEqual({CHANGELOG: [fresh]}, selected)

    def test_same_second_label_selection_uses_the_authoritative_timeline(self):
        catalog = {EXTRA: Workflow(DEFAULT_EVENTS | {"labeled"}, {"unit": 1}, marks_activity=True)}
        newest = run(EXTRA, "labeled", "b")
        delayed = run(EXTRA, "labeled", "a", run_number=2)
        history = [change("labeled", "a"), change("labeled", "b")]
        for runs, timeline, expected in (
            ([newest, delayed], history, [newest]),
            ([delayed], history[:1], []),
            ([delayed, newest], list(reversed(history)), [delayed]),
        ):
            with self.subTest(timeline=timeline, runs=len(runs)):
                self.assertEqual({EXTRA: expected}, select(runs, pr_event("labeled", "b"), catalog, timeline))

    def test_same_second_labels_need_evidence_that_they_belong_to_the_current_head(self):
        catalog = {EXTRA: Workflow(DEFAULT_EVENTS | {"labeled"}, {"unit": 1}, marks_activity=True)}
        initial = run(EXTRA, "synchronize")
        labeled = run(EXTRA, "labeled", "topic", run_number=2)
        history = [change("labeled", "topic")]
        cases = (
            ([initial], history, None, [initial]),
            ([initial], history, [], []),
            ([initial], history, ["topic"], [initial]),
            ([initial, labeled], history, None, [labeled]),
            ([initial, labeled], [*history, change("labeled", "next")], None, []),
        )
        for runs, timeline, labels, expected in cases:
            with self.subTest(labels=labels, runs=len(runs), history=len(timeline)):
                self.assertEqual({EXTRA: expected}, select(runs, pr_event(labels=labels), catalog, timeline))

    def test_repeated_label_in_one_second_requires_both_runs(self):
        catalog = default_catalog(CHANGELOG)
        a = run(CHANGELOG, "labeled", "no changelog")
        b = a | {"run_number": 2}
        history = [change(action, "no changelog") for action in ("labeled", "unlabeled", "labeled")]
        event = pr_event("labeled", "no changelog")
        self.assertEqual({CHANGELOG: []}, select([a], event, catalog, history))
        self.assertEqual({CHANGELOG: [b, a]}, select([a, b], event, catalog, history))

    def test_unmarked_runs_can_satisfy_discovered_label_triggers(self):
        catalog = {EXTRA: Workflow(frozenset({"labeled"}), {"unit": 1})}
        old = run(EXTRA, action=None, created_at=EARLIER)
        fresh = run(EXTRA, action=None, run_number=2)
        event = pr_event("labeled", "topic")
        self.assertEqual({EXTRA: []}, select([old], event, catalog))
        self.assertEqual({EXTRA: [fresh]}, select([old, fresh], event, catalog))

    def test_gate_records_custom_events_before_their_workflow_is_registered(self):
        catalog = {EXTRA: Workflow(frozenset({"ready_for_review"}), {"unit": 1})}
        trigger = run(GATE, "ready_for_review", at=EARLIER)
        self.assertEqual({EXTRA: []}, select([trigger], pr_event("labeled", "topic"), catalog))


class GateTest(unittest.TestCase):
    def test_optional_workflows_do_not_block_the_gate(self):
        required = [run(name) for name, spec in catalog().items() if spec.applicable and name not in OPTIONAL]
        failed = run("check-slo-label.yml", id=9, conclusion="failure")
        queued = run("benchmarks.yml", id=10, status="queued", conclusion=None)
        responses = {"actions/runs/9/jobs": [job("check-slo-label", runner_id=7)]}
        self.assert_gate(0, [[*required, failed, queued]], responses=responses)

    def test_real_failure_blocks_the_gate_even_with_a_waiver(self):
        workflows = {TESTS: Workflow(DEFAULT_EVENTS, {"mac": 1, "linux": 1})}
        rows = job_rows([job("mac", conclusion="cancelled"), job("linux", id=10, runner_id=7)], [ACQUISITION_FAILURE])
        output = self.assert_gate(1, [[run(TESTS, conclusion="failure")]], workflows=workflows, jobs_api=rows)
        self.assertIn("Runner unavailable, excluding tests.yml: mac", output)
        self.assertIn("Failed: tests.yml: linux (failure)", output)

    def test_gate_waits_for_current_changelog_after_the_skip_label_changes(self):
        for action, label in (("labeled", "no changelog"), ("labeled", "No Changelog"), ("unlabeled", "no changelog")):
            with self.subTest(action=action, label=label):
                adding_skip = action == "labeled"
                older = run(CHANGELOG, "synchronize", at=EARLIER, conclusion="failure" if adding_skip else "skipped")
                latest = run(CHANGELOG, action, label, id=9, run_number=2, conclusion="skipped" if adding_skip else "failure")
                self.assert_gate(
                    0 if adding_skip else 1, [[older], [older, latest]], event=pr_event(action, label),
                    workflows=default_catalog(CHANGELOG), responses=changelog_failures(),
                )

    def test_gate_honors_the_issue_timeline_after_a_delayed_older_run(self):
        older = run(CHANGELOG, "labeled", "no changelog", conclusion="skipped", run_number=2)
        latest = run(CHANGELOG, "unlabeled", "no changelog", at=LATER, created_at=LATER)
        self.assert_gate(
            0, [[older], [older, latest]], event=pr_event("labeled", "no changelog"),
            workflows=default_catalog(CHANGELOG), history=[change("unlabeled", "no changelog", at=LATER)],
        )

    def test_optional_labels_neither_replace_a_failure_nor_satisfy_a_missing_changelog(self):
        failure = run(CHANGELOG, "unlabeled", "no changelog", at=EARLIER, conclusion="failure")
        sync = run(CHANGELOG, "synchronize", at=EARLIER)
        for action, label in (("labeled", "SLO"), ("unlabeled", "no slo"), ("labeled", "run_benchmarks")):
            with self.subTest(label=label):
                skipped = run(CHANGELOG, action, label, conclusion="skipped", run_number=2)
                params = {"event": pr_event(action, label), "workflows": default_catalog(CHANGELOG)}
                self.assert_gate(1, [[failure, skipped]], responses=changelog_failures(), **params)
                self.assert_gate(0, [[skipped], [skipped, sync]], **params)

    def test_old_label_history_at_synchronize_does_not_invalidate_current_changelog(self):
        workflows = default_catalog(CHANGELOG)
        cases = (
            ([change("labeled", "SLO"), change("unlabeled", "SLO"), change("labeled", "no changelog")],
             ["no changelog"], "skipped"),
            ([change("labeled", "no changelog"), change("unlabeled", "no changelog")], [], "success"),
        )
        for history, labels, conclusion in cases:
            with self.subTest(labels=labels):
                self.assert_gate(
                    0, [[run(CHANGELOG, conclusion=conclusion)]], event=pr_event(labels=labels),
                    workflows=workflows, history=history,
                )

    def test_changelog_waits_when_a_same_second_result_disagrees_with_new_label_state(self):
        for action in ("labeled", "unlabeled"):
            with self.subTest(action=action):
                adding_skip = action == "labeled"
                older = run(CHANGELOG, conclusion="failure" if adding_skip else "skipped")
                latest = run(
                    CHANGELOG, action, "no changelog", id=9, run_number=2,
                    conclusion="skipped" if adding_skip else "failure",
                )
                labels = ["no changelog", "SLO"] if adding_skip else []
                self.assert_gate(
                    0 if adding_skip else 1, [[older], [older, latest]], event=pr_event(action, "SLO", labels=labels),
                    workflows=default_catalog(CHANGELOG), history=[change(action, name) for name in ("no changelog", "SLO")],
                    responses=changelog_failures(),
                )

    def assert_gate(self, code, snapshots, **kwargs):
        actual, output, waits = run_gate(snapshots, **kwargs)
        self.assertEqual(code, actual, output)
        self.assertEqual(len(snapshots) - 1, len(waits), output)
        return output


class WorkflowDiscoveryTest(unittest.TestCase):
    def test_repository_has_the_required_workflows_with_provenance(self):
        workflows = catalog()
        self.assertLessEqual(REQUIRED, {name for name, spec in workflows.items() if spec.applicable})
        self.assertFalse(OPTIONAL & workflows.keys())
        self.assertTrue(all(workflows[name].marks_activity for name in REQUIRED))
        marker = (
            "format('PR #{0} / {1} / {2} / {3} @ {4}', github.event.number, github.event.action, "
            "github.event.label.name || '-', github.event.pull_request.updated_at, github.event.pull_request.base.ref)"
        )
        for name in sorted(REQUIRED | {GATE}):
            with self.subTest(workflow=name):
                definition = " ".join(load_workflow(name)["run-name"].split())
                self.assertIn(marker, definition)

    def test_lint_has_no_skip_label_and_changelog_uses_only_its_own_label(self):
        self.assertNotIn("no lint", (WORKFLOWS / "lint.yml").read_text().casefold())
        changelog = load_workflow(CHANGELOG)
        self.assertEqual(DEFAULT_EVENTS | {"labeled", "unlabeled"}, set(changelog["on"]["pull_request"]["types"]))
        condition = changelog["jobs"]["changelog"]["if"]
        self.assertIn("github.event.label.name == 'no changelog'", condition)
        self.assertIn("!contains(github.event.pull_request.labels.*.name, 'no changelog')", condition)

    def test_discovery_includes_new_checks_and_honors_trigger_filters(self):
        with TemporaryDirectory() as directory:
            workflows = Path(directory)
            (workflows / GATE).write_text("on: pull_request\njobs: {gate: {}}\n")
            (workflows / EXTRA).write_text(
                "on: [pull_request, push]\nrun-name: 'PR #{0} / {1} / {2} / {3} @ {4}'\n"
                "jobs: {verify: {strategy: {matrix: {os: [linux, windows], version: [old, new]}}}}\n",
            )
            (workflows / "release.yml").write_text("on: {pull_request: {branches: [release-*]}}\njobs: {check: {}}\n")
            (workflows / "no-master.yml").write_text("on: {pull_request: {branches-ignore: [master]}}\njobs: {check: {}}\n")
            (workflows / "docs.yml").write_text(
                "on: {pull_request: {paths: ['docs/**', '!docs/drafts/**']}}\njobs: {docs: {}}\n",
            )
            for path, expected in (("docs/drafts/a.md", {EXTRA}), ("docs/public/a.md", {EXTRA, "docs.yml"})):
                with self.subTest(path=path):
                    discovered = discover_workflows(workflows, GATE, "master", lambda: [path])
                    self.assertEqual(expected, {name for name, spec in discovered.items() if spec.applicable})
                    self.assertNotIn(GATE, discovered)
            self.assertEqual(Workflow(DEFAULT_EVENTS, {"verify": 4}, marks_activity=True), discovered[EXTRA])

    def test_matrix_inventory_must_be_static_and_unambiguous(self):
        axes = {"os": ["linux", "windows"], "version": ["old", "new"]}
        removed = [{"os": "windows", "version": "old"}]
        self.assertEqual(3, matrix_size({**axes, "exclude": removed}))
        self.assertEqual(4, matrix_size({**axes, "exclude": removed, "include": removed}))
        self.assertEqual(2, matrix_size({"include": [{"os": "windows"}, {"os": "linux"}]}))
        self.assertIsNone(matrix_size("${{ fromJSON(needs.plan.outputs.matrix) }}"))
        overlapping = {"jobs": {"test": {"strategy": {"matrix": axes}}, "smoke": {"name": "test (smoke)"}}}
        self.assertIsNone(workflow_jobs(overlapping))


def pr_event(action="synchronize", label=None, *, labels=None, **fields):
    body = {
        "created_at": "2026-12-17T11:00:00Z", "updated_at": CURRENT, "base": {"ref": "master"},
        "head": {"sha": "abc", "ref": "topic", "repo": {"id": 123, "owner": {"login": "fork"}}},
    }
    if labels is not None:
        body["labels"] = [{"name": name} for name in labels]
    result = {"number": 42, "action": action, "pull_request": body} | fields
    if label is not None:
        result["label"] = {"name": label}
    return result


def run(workflow=TESTS, action="synchronize", label="-", *, at=CURRENT, base="master", pr=42, **fields):
    title = f"PR #{pr} / {action} / {label} / {at} @ {base}" if action else "Unmarked run"
    return {
        "id": 8, "path": f".github/workflows/{workflow}", "run_number": 1, "run_attempt": 1,
        "event": "pull_request", "head_sha": "abc", "head_branch": "topic", "head_repository": {"id": 123},
        "pull_requests": [{"number": pr}], "created_at": "2026-12-17T12:00:01Z",
        "display_title": title, "status": "completed", "conclusion": "success",
    } | fields


def change(action, label=None, *, at=CURRENT):
    record = {"event": action, "created_at": at}
    if label is not None:
        record |= {"label": {"name": label}, "actor": {"login": "maintainer"}}
    return record


def job(name="unit", *, id=9, **fields):
    return {
        "id": id, "name": name, "run_attempt": 1, "status": "completed", "conclusion": "failure",
        "created_at": EARLIER, "runner_id": 0, "runner_name": "", "steps": [], "labels": ["macOS-latest"],
        "check_run_url": f"/check-runs/{id}",
    } | fields


def job_rows(jobs, annotations=()):
    def rows(endpoint, key, **params):
        if endpoint == "actions/runs/8/jobs" and key == "jobs" and params.get("filter") == "all":
            return jobs
        if endpoint == "check-runs/9/annotations" and key is None:
            return annotations
        raise AssertionError(f"Unexpected API request: {endpoint}, {key}, {params}")
    return rows


def changelog_failures():
    jobs = [job("changelog", runner_id=7)]
    return {f"actions/runs/{run_id}/jobs": jobs for run_id in (8, 9)}


def load_workflow(name):
    return json.loads(subprocess.check_output(["yq", "-o=json", ".", str(WORKFLOWS / name)]))


@cache
def catalog():
    return discover_workflows(WORKFLOWS, GATE, "master", lambda: [])


def default_catalog(*names):
    workflows = catalog()
    return {name: workflows[name] for name in names}


def select(runs, event=None, catalog=None, history=(), **kwargs):
    if catalog is None:
        catalog = {TESTS: Workflow(DEFAULT_EVENTS, {"unit": 1}, marks_activity=True)}
    return matching_runs(event or pr_event(), runs, catalog, GATE, label_history=history, **kwargs)


def run_gate(snapshots, *, event=None, workflows=None, history=(), responses=None, jobs_api=None):
    pending_reads = iter(snapshots)
    waits = []
    output = io.StringIO()

    def rows(endpoint, key, **params):
        if endpoint == "actions/runs":
            return next(pending_reads)
        if endpoint == "issues/42/events":
            return history
        if jobs_api is not None:
            return jobs_api(endpoint, key, **params)
        return (responses or {})[endpoint]

    def wait(seconds):
        if len(waits) >= len(snapshots) - 1:
            raise AssertionError(f"Unexpected poll: {output.getvalue()}")
        waits.append(seconds)

    def discover(directory, gate, base, changed_paths):
        if workflows is not None:
            return workflows
        return discover_workflows(WORKFLOWS, gate, base, changed_paths)

    with TemporaryDirectory() as directory:
        event_path = Path(directory) / "event.json"
        event_path.write_text(json.dumps(event or pr_event()))
        with (
            patch.dict("os.environ", {"GITHUB_EVENT_PATH": str(event_path), "GITHUB_WORKFLOW_REF": GATE_REF}),
            patch("ci_required.discover_workflows", new=discover),
            patch("ci_required.github_rows", new=rows),
            patch("ci_required.time.sleep", new=wait),
            redirect_stdout(output),
        ):
            code = main()
    return code, output.getvalue(), waits
