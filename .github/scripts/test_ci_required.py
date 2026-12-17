import unittest

from ci_required import matching_runs
from ci_required import verdict as gate_verdict


WORKFLOWS = (
    "benchmarks.yml",
    "breaking.yml",
    "changelog.yml",
    "check-codegen.yml",
    "check-slo-label.yml",
    "codeql-analysis.yml",
    "examples.yml",
    "lint.yml",
    "slo.yml",
    "tests.yml",
)
HEAD = "a" * 40
UPDATED_AT = "2026-12-17T10:00:00Z"


def pull_request_event(action="synchronize", label=None):
    return {
        "action": action,
        "label": {"name": label} if label else {},
        "number": 123,
        "pull_request": {
            "head": {"sha": HEAD},
            "updated_at": UPDATED_AT,
        },
    }


def workflow_run(workflow, *, run_id=1, title=None, head=HEAD, conclusion="success"):
    return {
        "display_title": title or f"PR #123 / synchronize / - / {UPDATED_AT}",
        "path": f".github/workflows/{workflow}",
        "head_sha": head,
        "id": run_id,
        "run_attempt": 1,
        "run_number": run_id,
        "run_started_at": "2026-12-17T10:01:00Z",
        "updated_at": "2026-12-17T10:10:00Z",
        "status": "in_progress" if conclusion is None else "completed",
        "conclusion": conclusion,
    }


def notification(conclusion="success"):
    return {
        "path": ".github/workflows/codecov-notify.yml",
        "display_title": "Codecov / tests run 1 / attempt 1",
        "status": "completed",
        "conclusion": conclusion,
        "run_number": 1,
    }


def verdict(event, runs, checks, *, statuses=(), notifications=None):
    if notifications is None:
        notifications = [notification()]
    head = event["pull_request"]["head"]["sha"]
    return gate_verdict(
        head, matching_runs(event, runs), checks, statuses=statuses, notifications=notifications,
    )


class RequiredCITest(unittest.TestCase):
    def test_missing_workflows_keep_gate_pending(self):
        pending, failed = verdict(pull_request_event(), [], [])

        self.assertIn("tests.yml", pending)
        self.assertEqual([], failed)

    def test_workflows_must_finish_successfully_or_be_skipped(self):
        outcomes = {
            "benchmarks.yml": "skipped",
            "examples.yml": "failure",
            "slo.yml": None,
            "tests.yml": "cancelled",
        }
        runs = [workflow_run(name, conclusion=outcomes.get(name, "success")) for name in WORKFLOWS]

        pending, failed = verdict(pull_request_event(), runs, [])

        self.assertEqual(["slo.yml"], pending)
        self.assertEqual(["examples.yml (failure)", "tests.yml (cancelled)"], failed)

    def test_relevant_label_workflows_need_a_result_from_the_current_event(self):
        event = pull_request_event("labeled", "SLO")
        title = f"PR #123 / labeled / SLO / {UPDATED_AT}"
        runs = [workflow_run(name) for name in WORKFLOWS]
        runs.extend(
            [
                workflow_run("benchmarks.yml", title=title, run_id=2, conclusion="skipped"),
                workflow_run("changelog.yml", title=title, run_id=2),
                workflow_run("check-slo-label.yml", title=title, run_id=2),
                workflow_run("slo.yml", title=title, run_id=2, head="b" * 40),
                workflow_run("slo.yml", title=title.replace("#123", "#456"), run_id=3),
            ]
        )

        pending, failed = verdict(event, runs, [])

        self.assertEqual(["slo.yml"], pending)
        self.assertEqual([], failed)

    def test_an_in_progress_run_supersedes_its_previous_success(self):
        runs = [workflow_run(name) for name in WORKFLOWS]
        runs.append(workflow_run("tests.yml", run_id=2, conclusion=None))

        pending, failed = verdict(pull_request_event(), runs, [])

        self.assertEqual(["tests.yml"], pending)
        self.assertEqual([], failed)

    def test_waits_for_expected_external_checks_from_the_right_app_and_head(self):
        runs = [workflow_run(name) for name in WORKFLOWS]
        checks = [
            check_run("CodeQL", "github-advanced-security"),
            check_run("codecov/patch", "github-actions"),
            check_run("codecov/project", "codecov", head="b" * 40),
        ]

        pending, failed = verdict(pull_request_event(), runs, checks)

        self.assertEqual(["codecov/patch", "codecov/project"], pending)
        self.assertEqual([], failed)

    def test_failed_external_check_blocks_the_gate(self):
        runs = [workflow_run(name) for name in WORKFLOWS]
        checks = [
            check_run("CodeQL", "github-advanced-security"),
            check_run("codecov/patch", "codecov", conclusion="skipped"),
            check_run("codecov/project", "codecov", conclusion="failure"),
        ]

        pending, failed = verdict(pull_request_event(), runs, checks)

        self.assertEqual([], pending)
        self.assertEqual(["codecov/project (failure)"], failed)

    def test_skipped_test_workflow_does_not_expect_codecov_uploads(self):
        runs = [
            workflow_run(name, conclusion="skipped" if name == "tests.yml" else "success")
            for name in WORKFLOWS
        ]

        pending, failed = verdict(
            pull_request_event(), runs, [check_run("CodeQL", "github-advanced-security")]
        )

        self.assertEqual([], pending)
        self.assertEqual([], failed)


    def test_partial_coverage_does_not_pass_until_the_notifier_finishes(self):
        runs = [workflow_run(name) for name in WORKFLOWS]
        checks = [
            check_run("CodeQL", "github-advanced-security"),
            check_run("codecov/patch", "codecov", completed_at="2026-12-17T10:09:00Z"),
            check_run("codecov/project", "codecov", completed_at="2026-12-17T10:09:00Z"),
        ]

        pending, failed = verdict(pull_request_event(), runs, checks, notifications=[])

        self.assertEqual(["Codecov notification"], pending)
        self.assertEqual([], failed)
        self.assertEqual(([], []), verdict(pull_request_event(), runs, checks))

    def test_notification_failure_blocks_even_if_old_coverage_was_green(self):
        runs = [workflow_run(name) for name in WORKFLOWS]
        checks = [
            check_run("CodeQL", "github-advanced-security"),
            check_run("codecov/patch", "codecov"),
            check_run("codecov/project", "codecov"),
        ]

        pending, failed = verdict(
            pull_request_event(), runs, checks, notifications=[notification("failure")]
        )

        self.assertEqual([], pending)
        self.assertEqual(["Codecov notification (failure)"], failed)

    def test_published_codecov_commit_statuses_can_satisfy_the_gate(self):
        runs = [workflow_run(name) for name in WORKFLOWS]
        checks = [check_run("CodeQL", "github-advanced-security")]
        statuses = [
            coverage_status("codecov/patch"),
            coverage_status("codecov/project", creator_id=42),
        ]

        pending, failed = verdict(pull_request_event(), runs, checks, statuses=statuses)

        self.assertEqual(["codecov/project"], pending)
        self.assertEqual([], failed)


def check_run(
    name, app, *, head=HEAD, conclusion="success", completed_at="2026-12-17T10:11:00Z"
):
    return {
        "name": name,
        "app": {"slug": app},
        "head_sha": head,
        "id": 123,
        "completed_at": completed_at,
        "status": "in_progress" if conclusion is None else "completed",
        "conclusion": conclusion,
    }


def coverage_status(name, *, creator_id=22429695, state="success"):
    return {
        "context": name,
        "creator": {"id": creator_id},
        "updated_at": "2026-12-17T10:11:00Z",
        "state": state,
    }
