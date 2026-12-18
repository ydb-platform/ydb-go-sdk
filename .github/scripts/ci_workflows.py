import json
import re
import subprocess
from dataclasses import dataclass
from itertools import product
from math import prod


DEFAULT_EVENTS = frozenset({"opened", "reopened", "synchronize"})
OPTIONAL_WORKFLOWS = frozenset({"benchmarks.yml", "check-slo-label.yml", "slo.yml"})
WORKFLOW_SKIP_LABELS = {"changelog.yml": "no changelog"}


@dataclass(frozen=True)
class Workflow:
    events: frozenset[str]
    jobs: dict[str, int] | None
    marks_activity: bool = False
    applicable: bool = True
    skip_label: str | None = None


def matches(patterns, value):
    if isinstance(patterns, str):
        patterns = [patterns]
    matched = False
    for pattern in patterns:
        glob = pattern.removeprefix("!")
        parts = re.findall(r"\\.|\*\*/|\*\*|\*|\[[^]]+\]|.", glob)
        regex = "".join(
            {
                "**/": "(?:[^/]+/)*",
                "**": ".*",
                "*": "[^/]*",
                "?": "?",
                "+": "+",
            }.get(part, part if part.startswith("[") else re.escape(part.removeprefix("\\")))
            for part in parts
        )
        if re.fullmatch(regex, value):
            matched = not pattern.startswith("!")
    return matched


def pr_trigger(definition):
    events = definition.get("on", {})
    if isinstance(events, str):
        events = [events]
    if isinstance(events, list):
        return {} if "pull_request" in events else None
    if isinstance(events, dict) and "pull_request" in events:
        return events["pull_request"] or {}
    return None


def matrix_size(matrix):
    if matrix is None:
        return 1
    if not isinstance(matrix, dict) or "${{" in json.dumps(matrix):
        return None

    include = matrix.get("include", [])
    exclude = matrix.get("exclude", [])
    axes = {name: choices for name, choices in matrix.items() if name not in {"include", "exclude"}}
    if not all(isinstance(choices, list) for choices in axes.values()):
        return None
    if prod(map(len, axes.values())) > 256:
        return None
    combinations = [dict(zip(axes, values)) for values in product(*axes.values())] if axes else []
    combinations = [
        values for values in combinations
        if not any(all(key in values and values[key] == value for key, value in rule.items()) for rule in exclude)
    ]
    extra = sum(
        not any(all(key not in values or values[key] == value for key, value in rule.items()) for values in combinations)
        for rule in include
    )
    return len(combinations) + extra


def workflow_jobs(definition):
    groups = {}
    for job_id, job in definition["jobs"].items():
        name = job.get("name", job_id)
        if "${{" in name:
            match = re.fullmatch(r"([^$]+) \(\$\{\{\s*matrix\.[\w-]+\s*\}\}\)", name)
            if match is None:
                return None
            name = match[1]
        size = matrix_size(job.get("strategy", {}).get("matrix"))
        if "uses" in job or not size or name in groups:
            return None
        if any(name.startswith(f"{group} (") or group.startswith(f"{name} (") for group in groups):
            return None
        groups[name] = size
    return groups


def matches_pr(trigger, base, changed_paths):
    if "branches" in trigger and not matches(trigger["branches"], base):
        return False
    if matches(trigger.get("branches-ignore", []), base):
        return False
    if "paths" in trigger or "paths-ignore" in trigger:
        paths = changed_paths()
        if paths is None:
            return True
        if "paths" in trigger:
            return any(matches(trigger["paths"], path) for path in paths)
        return any(not matches(trigger["paths-ignore"], path) for path in paths)
    return True


def discover_workflows(directory, gate, base, changed_paths):
    workflows = {}
    excluded = OPTIONAL_WORKFLOWS | {gate}
    for path in sorted(directory.iterdir()):
        if path.name in excluded or path.suffix not in {".yaml", ".yml"} or not path.is_file():
            continue
        definition = json.loads(subprocess.check_output(
            ["yq", "-o=json", "-I=0", ".", str(path)], text=True,
        ))
        trigger = pr_trigger(definition)
        if trigger is not None:
            events = trigger.get("types", DEFAULT_EVENTS)
            workflows[path.name] = Workflow(
                events=frozenset([events] if isinstance(events, str) else events),
                jobs=workflow_jobs(definition),
                marks_activity="PR #{0} / {1} / {2} / {3} @ {4}" in (definition.get("run-name") or ""),
                applicable=matches_pr(trigger, base, changed_paths),
                skip_label=WORKFLOW_SKIP_LABELS.get(path.name),
            )
    return workflows
