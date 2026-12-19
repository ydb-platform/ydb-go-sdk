import io
import json
import os
import subprocess
import unittest
from contextlib import redirect_stdout
from math import prod
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from ci_required import main


RUNNER_FAILURE = {
    "path": ".github", "annotation_level": "failure",
    "message": "The job was not acquired by Runner of type hosted even after multiple attempts",
}


class RequiredCheckTest(unittest.TestCase):
    def test_running_verdict_can_summarize_completed_dependencies(self):
        result, output = run_verdict([job("tests"), job("ci-tests / result", id=2, status="in_progress", conclusion=None)])
        self.assertEqual(0, result, output)

    def test_only_the_current_workflow_jobs_are_used(self):
        result, output = run_verdict([job("tests", conclusion="failure")])
        self.assertEqual(1, result)
        self.assertIn("tests: failure", output)

    def test_confirmed_runner_failure_can_be_excluded_when_the_matrix_is_complete(self):
        linux = job("tests (linux)")
        for conclusion in ("failure", "cancelled"):
            with self.subTest(conclusion=conclusion):
                mac = job("tests (macOS)", id=2, conclusion=conclusion, runner_id=0)
                result, output = run_verdict([linux, mac], {"tests": 2}, {2: [RUNNER_FAILURE]})
                self.assertEqual(0, result, output)
                self.assertIn("Runner unavailable, excluding tests (macOS)", output)

    def test_ordinary_failure_or_cancellation_blocks_merging(self):
        for fields, annotations in (
            ({"runner_id": 0, "conclusion": "cancelled"}, []),
            ({"runner_id": 9, "conclusion": "failure"}, [RUNNER_FAILURE]),
            ({"runner_id": 0, "conclusion": "failure"}, [RUNNER_FAILURE | {"annotation_level": "warning"}]),
            ({"runner_id": 0, "conclusion": "failure"}, [RUNNER_FAILURE | {"path": "test.go"}]),
            ({"runner_id": 0, "conclusion": "failure"}, [RUNNER_FAILURE | {"message": "Tests failed"}]),
        ):
            with self.subTest(fields=fields, annotations=annotations):
                result, output = run_verdict([job("tests", **fields)], annotations={1: annotations})
                self.assertEqual(1, result, output)

    def test_a_runner_exception_does_not_hide_failure_in_another_group(self):
        unit = job("unit", runner_id=0, conclusion="cancelled")
        integration = job("integration", id=2, conclusion="failure")
        result, output = run_verdict([unit, integration], {"unit": 1, "integration": 1}, {1: [RUNNER_FAILURE]})
        self.assertEqual(1, result)
        self.assertIn("Runner unavailable, excluding unit", output)
        self.assertIn("integration: failure", output)

    def test_partial_rerun_uses_carried_jobs_from_the_current_attempt(self):
        prior_linux = job("tests (linux)")
        carried_linux = job("tests (linux)", id=2, run_attempt=3)
        mac_passed = job("tests (macOS)", id=3, run_attempt=3)
        linux_failed = job("tests (linux)", id=4, run_attempt=3, conclusion="failure")
        for records, expected in (([carried_linux], 0), ([], 1), ([linux_failed], 1)):
            with self.subTest(records=records):
                result, output = run_verdict([mac_passed, prior_linux, *records], {"tests": 2}, attempt=3)
                self.assertEqual(expected, result, output)

    def test_partial_rerun_recovers_the_runner_annotation_for_a_carried_job(self):
        original = job("tests (macOS)", id=2, conclusion="cancelled", runner_id=0, completed_at="2026-12-01T15:17:03Z")
        carried = original | {"id": 3, "runner_id": None, "check_run_url": "/check-runs/3", "run_attempt": 2}
        linux = job("tests (linux)", run_attempt=2)
        cases = (
            ("2026-12-01T15:20:59Z", [RUNNER_FAILURE], 0),
            ("2026-12-01T15:20:59Z", [], 1),
            ("2026-12-01T15:16:00Z", [RUNNER_FAILURE], 1),
        )
        for created, annotations, expected in cases:
            with self.subTest(created=created, annotations=bool(annotations)):
                result, output = run_verdict(
                    [linux, carried | {"created_at": created}], {"tests": 2}, {2: annotations},
                    attempt=2, history=[original],
                )
                self.assertEqual(expected, result, output)

    def test_a_runner_exception_cannot_cover_a_missing_matrix_cell(self):
        mac = job("tests (macOS)", runner_id=0, conclusion="cancelled")
        result, output = run_verdict([mac], {"tests": 2}, {1: [RUNNER_FAILURE]})
        self.assertEqual(1, result, output)
        self.assertIn("tests: expected 2 jobs, found 1", output)

    def test_a_job_skipped_before_matrix_expansion_satisfies_the_check(self):
        result, output = run_verdict([job("tests", conclusion="skipped")], {"tests": 2})
        self.assertEqual(0, result, output)

    def test_a_duplicate_matrix_cell_cannot_cover_a_missing_cell(self):
        for conclusion in ("success", "failure"):
            with self.subTest(conclusion=conclusion):
                jobs = [job("tests (linux)", conclusion=conclusion), job("tests (linux)", id=2, conclusion="skipped")]
                result, output = run_verdict(jobs, {"tests": 2})
                self.assertEqual(1, result, output)

    def test_verdict_cannot_pass_with_an_unfinished_or_newer_job(self):
        for records in ([job("tests", status="queued", conclusion=None)], [job("tests", run_attempt=2)]):
            with self.subTest(records=records):
                result, output = run_verdict(records)
                self.assertEqual(1, result, output)


class WorkflowConfigurationTest(unittest.TestCase):
    def test_direct_checks_have_names_reserved_for_master_pull_requests(self):
        contexts = {
            "lint": {
                "golangci": "'ci-lint' || 'golangci-lint'", "autoformatter": "'ci-autoformat' || 'autoformat check'",
                "golangci-examples": "'ci-lint-examples' || 'golangci-lint-examples'",
                "golangci-slo": "'ci-lint-slo' || 'golangci-lint-slo'",
            },
            "codeql-analysis": {"analyze": "format('ci-codeql-{0}', matrix.language) || format('CodeQL ({0})', matrix.language)"},
            "check-codegen": {"test": "'ci-codegen' || format('test ({0}, {1})', matrix.os, matrix.go-version)"},
            "breaking": {"broken-changes": "'ci-breaking' || 'broken-changes'"},
        }
        master_pr = "github.event_name == 'pull_request' && github.base_ref == 'master'"
        skip_conditions = {"broken-changes": "(!contains(github.event.pull_request.labels.*.name, 'broken changes'))"}
        for workflow, names in contexts.items():
            with self.subTest(workflow=workflow):
                config = workflow_config(workflow)
                pr = config["on"]["pull_request"]
                self.assertEqual({"opened", "reopened", "synchronize", "edited"}, set(pr["types"]))
                self.assertEqual(["master", "release-*"] if workflow == "codeql-analysis" else None, pr.get("branches"))
                self.assertEqual(names.keys(), config["jobs"].keys())
                for job_id, name in names.items():
                    job = config["jobs"][job_id]
                    self.assertEqual(f"${{{{ {master_pr} && {name} }}}}".split(), job["name"].split())
                    self.assertEqual(skip_conditions.get(job_id), job.get("if"))
                    self.assertNotIn("needs", job)
                    matrix = job.get("strategy", {}).get("matrix", {})
                    if workflow == "codeql-analysis":
                        self.assertEqual({"include"}, set(matrix))
                        self.assertCountEqual(["go", "actions"], [lane["language"] for lane in matrix["include"]])
                    else:
                        self.assertTrue(matrix.keys().isdisjoint({"include", "exclude"}))
                        self.assertEqual(1, prod(map(len, matrix.values())))

    def test_verdict_dependencies_and_inventory_match_the_workflows(self):
        contexts = {"tests": "ci-tests", "examples": "ci-examples"}
        master_pr = "github.event_name == 'pull_request' && github.base_ref == 'master'"
        for workflow, context in contexts.items():
            with self.subTest(workflow=workflow):
                config = workflow_config(workflow)
                self.assertEqual({"opened", "reopened", "synchronize", "edited"}, set(config["on"]["pull_request"]["types"]))
                jobs = config["jobs"]
                required = jobs.pop("required")
                self.assertEqual(set(jobs), set(required["needs"]))
                self.assertEqual("./.github/workflows/ci-required.yml", required["uses"])
                self.assertEqual("${{ always() && " + master_pr + " }}", required["if"])
                self.assertIn(f"{master_pr} && '{context}' ||", required["name"])
                self.assertEqual(workflow == "tests", required["with"].get("verify", False))

                inventory = {}
                for job_id, definition in jobs.items():
                    name = definition.get("name", job_id)
                    matrix = definition.get("strategy", {}).get("matrix", {})
                    self.assertTrue(matrix.keys().isdisjoint({"include", "exclude"}))
                    self.assertNotIn(name, inventory)
                    inventory[name] = prod(len(values) for values in matrix.values())
                self.assertEqual(inventory, json.loads(required["with"]["jobs"]))

    def test_cancelled_workflow_is_rejected_by_the_verdict(self):
        verdict = workflow_config("ci-required")["jobs"]["result"]
        self.assertEqual("${{ always() }}", verdict["if"])
        self.assertIn("exit 1", [step.get("run") for step in verdict["steps"] if step.get("if") == "${{ cancelled() }}"])
        evaluate = next(step for step in verdict["steps"] if "EXPECTED_JOBS" in step.get("env", {}))
        self.assertEqual("${{ inputs.jobs }}", evaluate["env"]["EXPECTED_JOBS"])
        self.assertEqual("${{ success() && !cancelled() }}", evaluate["if"])
        self.assertEqual("python3 .github/scripts/ci_required.py", evaluate["run"])

    def test_lint_has_no_skip_label_and_changelog_uses_current_labels(self):
        lint = Path(__file__).resolve().parents[1] / "workflows" / "lint.yml"
        self.assertNotIn("no lint", lint.read_text().casefold())
        config = workflow_config("changelog")
        self.assertEqual(
            {"opened", "reopened", "synchronize", "edited", "labeled", "unlabeled"},
            set(config["on"]["pull_request"]["types"]),
        )
        self.assertEqual({"changelog"}, set(config["jobs"]))
        changelog = config["jobs"]["changelog"]
        self.assertEqual("${{ github.base_ref == 'master' && 'ci-changelog' || 'changelog' }}", changelog["name"])
        self.assertNotIn("needs", changelog)
        self.assertNotIn("if", changelog)
        check = changelog["steps"][0]["run"]
        mock_gh = '''gh() {
            case "$2" in
                "repos/example/sdk/pulls/42") jq -r "$4" <<< "$PR" ;;
                "repos/example/sdk/pulls/42/files?per_page=100") [[ "$3" == --paginate ]] && jq -r "$5" <<< "$FILES" ;;
                *) return 2 ;;
            esac
        }
        '''
        with TemporaryDirectory() as directory:
            event = Path(directory) / "event.json"
            for skip, files, status in ((True, [], 0), (False, [], 1), (False, [{"filename": "CHANGELOG.md"}], 0)):
                with self.subTest(skip=skip, files=files):
                    labels = [{"name": "NO Changelog"}] if skip else []
                    stale = [] if skip else [{"name": "no changelog"}]
                    event.write_text(json.dumps({"pull_request": {"labels": stale}}))
                    env = os.environ | {
                        "PR": json.dumps({"labels": labels}), "FILES": json.dumps(files), "PR_NUMBER": "42",
                        "GITHUB_REPOSITORY": "example/sdk", "GITHUB_EVENT_PATH": str(event),
                    }
                    result = subprocess.run(["bash", "-ec", mock_gh + check], env=env, capture_output=True, text=True)
                    self.assertEqual(status, result.returncode, result.stdout + result.stderr)


def workflow_config(name):
    path = Path(__file__).resolve().parents[1] / "workflows" / f"{name}.yml"
    return json.loads(subprocess.check_output(["yq", "-o=json", ".", str(path)], text=True))


def job(name, *, id=1, **fields):
    return {
        "id": id, "name": name, "status": "completed", "conclusion": "success", "run_attempt": 1,
        "runner_id": 9, "runner_name": "", "steps": [], "labels": ["macos-latest"],
        "check_run_url": f"https://api.github.com/repos/example/sdk/check-runs/{id}",
    } | fields


def run_verdict(jobs, expected=None, annotations=None, *, attempt=1, history=()):
    def rows(endpoint, key):
        if (endpoint, key) == (f"actions/runs/42/attempts/{attempt}/jobs?per_page=100", "jobs"):
            return jobs
        if (endpoint, key) == ("actions/runs/42/jobs?filter=all&per_page=100", "jobs"):
            return history
        for check, entries in (annotations or {}).items():
            if (endpoint, key) == (f"check-runs/{check}/annotations?per_page=100", None):
                return entries
        raise AssertionError(f"Unexpected API request: {endpoint}, {key}")

    output = io.StringIO()
    with (
        patch.dict("os.environ", {
            "GITHUB_RUN_ID": "42", "GITHUB_RUN_ATTEMPT": str(attempt),
            "EXPECTED_JOBS": json.dumps(expected if expected is not None else {"tests": 1}),
        }),
        patch("ci_required.github_rows", new=rows),
        redirect_stdout(output),
    ):
        status = main()
    return status, output.getvalue()
