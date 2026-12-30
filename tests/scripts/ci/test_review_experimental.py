"""Automatic OpenCode review for pull requests into ``experimental`` (#982).

Tests all six cases of issue #982 using synthetic PR payloads and fake GitHub
responses only (no calls to GitHub or the private hp-laptop worker):

1. A pull request into ``experimental``: the private worker's ``model.yml``
   accepts it, the worker publishes the review, and the gate accepts it.
2. Green checks, clean review, no protected files on ``experimental``:
   ``merge-gate`` turns green without ``ready``.
3. Protected files on ``experimental``: ``ready`` is still required.
4. A run that ends without a review: ``model_worker.publish_review`` posts a
   statement with the reason and ``never=<0|1>``, the gate surfaces the reason
   in ``merge-gate`` and ``3 · Review Findings``, ``never=1`` neither re-runs
   nor turns ``1 · Automation Limits`` red, while ``never=0`` still re-runs and
   counts toward the rerun limit.
5. A pull request into ``main``: unchanged.
6. Another target branch: ``model.yml`` produces ``no-review``, the worker
   records ``never=1`` with the base-branch reason, and the gate reports it
   without re-running or tripping ``1 · Automation Limits``.
"""

from __future__ import annotations

import json
import re
import shutil
import subprocess
import time
from pathlib import Path
from typing import Any

import pytest

from scripts.ci import gate as ci_gate
from scripts.ci import model_worker
from scripts.ci.gate import (
    AUTO_PENDING,
    AUTO_SUCCESS,
    FINDINGS_STATUS,
    LABEL,
    LIMITS_STATUS,
    NO_REVIEW,
    OVERRIDE_SUCCESS,
    PROTECTED_STATUS,
    REVIEW_AUTHOR,
    REVIEW_CLEAN,
    REVIEW_HEADING,
    REVIEW_JOB,
    REVIEW_RERUNS,
    GitHub,
    auto,
    findings_verdict,
    layer1_verdicts,
    request_review,
    review_problems,
)

ROOT = Path(__file__).resolve().parents[3]
MODEL_WORKFLOW = ROOT / "scripts/ci/hp-laptop/model.yml"

SHA = "a" * 40
OTHER_SHA = "c" * 40
BASE_SHA = "b" * 40
RUN_URL = "https://github.com/o/r/actions/runs/99"
REQUIRED = ["check", "hygiene"]
GREEN_CHECKS = [
    {
        "name": "check",
        "status": "completed",
        "conclusion": "success",
        "started_at": "2026-10-20T03:55:00Z",
    },
    {
        "name": "hygiene",
        "status": "completed",
        "conclusion": "success",
        "started_at": "2026-10-20T03:55:00Z",
    },
]
MARK = f"<!-- opencode-review:sha={SHA} -->"
CLEAN_BODY = f"{REVIEW_HEADING}\n\n{REVIEW_CLEAN}\n\n{MARK}"
REVIEWED_AT = "2026-10-20T04:05:00Z"
CLEAN_REVIEW = {
    "user": {"login": REVIEW_AUTHOR},
    "body": CLEAN_BODY,
    "submitted_at": REVIEWED_AT,
}
REVIEW_RUN = {
    "id": 11,
    "display_title": f"OpenCode review of #7 at {SHA}",
    "status": "completed",
    "conclusion": "success",
    "run_attempt": 1,
    "created_at": "2026-10-20T03:59:50Z",
    "run_started_at": "2026-10-20T04:00:00Z",
    "updated_at": "2026-10-20T04:06:00Z",
}
REVIEW_JOB_RECORD = {
    "name": REVIEW_JOB,
    "status": "completed",
    "conclusion": "success",
    "started_at": "2026-10-20T04:01:00Z",
    "completed_at": "2026-10-20T04:05:30Z",
}
SWEEP_NOW = 1792470000.0  # 2026-10-20T04:20:00Z (> 600 s after REVIEW_RUN updated_at)


@pytest.fixture(autouse=True)
def _no_sleep(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(time, "sleep", lambda _seconds: None)


# --- Evaluator for the jq predicate in scripts/ci/hp-laptop/model.yml ----------


_JQ_TOKENS = re.compile(
    r"""
    \s*(?:
        (?P<str>"(?:\\.|[^"\\])*")
        | (?P<op>==|!=|\(|\)|\|,|,)
        | (?P<pipe>\|)
        | (?P<var>\$[A-Za-z_][A-Za-z0-9_]*)
        | (?P<path>(?:\.[A-Za-z_][A-Za-z0-9_]*)+)
        | (?P<word>[A-Za-z_][A-Za-z0-9_]*)
    )
    """,
    re.VERBOSE,
)


def _extract_model_review_jq() -> str:
    text = MODEL_WORKFLOW.read_text(encoding="utf-8")
    match = re.search(
        r"""if\s+jq\s+-e\s+--arg\s+sha\s+"\$HEAD_SHA"\s+'([^']+)'""",
        text,
        re.DOTALL,
    )
    assert match, f"could not locate the review jq guard in {MODEL_WORKFLOW}"
    return match.group(1)


def _tokenize_jq(expr: str) -> list[tuple[str, str]]:
    tokens: list[tuple[str, str]] = []
    pos = 0
    while pos < len(expr):
        if expr[pos].isspace():
            pos += 1
            continue
        match = _JQ_TOKENS.match(expr, pos)
        assert match, f"unsupported jq syntax near: {expr[pos : pos + 30]!r}"
        kind = match.lastgroup
        assert kind is not None
        tokens.append((kind, match.group(kind)))
        pos = match.end()
    return tokens


def _eval_jq_subset(expr: str, data: dict[str, Any], variables: dict[str, Any]) -> bool:
    """Evaluate the small boolean jq filter used in ``model.yml`` on all platforms."""
    tokens = _tokenize_jq(expr)
    index = 0

    def peek() -> tuple[str, str] | None:
        return tokens[index] if index < len(tokens) else None

    def take(expected: str | None = None) -> tuple[str, str]:
        nonlocal index
        assert index < len(tokens), f"unexpected end of jq expression: {expr!r}"
        tok = tokens[index]
        if expected is not None:
            assert tok[1] == expected, f"expected {expected!r}, got {tok!r}"
        index += 1
        return tok

    def parse_or() -> Any:
        left = parse_and()
        while peek() == ("word", "or"):
            take("or")
            right = parse_and()
            left = bool(left) or bool(right)
        return left

    def parse_and() -> Any:
        left = parse_pipe()
        while peek() == ("word", "and"):
            take("and")
            right = parse_pipe()
            left = bool(left) and bool(right)
        return left

    def parse_pipe() -> Any:
        val = parse_cmp()
        while peek() == ("pipe", "|"):
            take("|")
            kind, word = take()
            assert kind == "word"
            if word == "not":
                val = not bool(val)
            elif word == "IN":
                take("(")
                choices = [parse_or()]
                while peek() == ("op", ","):
                    take(",")
                    choices.append(parse_or())
                take(")")
                val = val in choices
            else:
                raise AssertionError(f"unsupported jq pipe filter: {word!r}")
        return val

    def parse_cmp() -> Any:
        left = parse_atom()
        if peek() in (("op", "=="), ("op", "!=")):
            _, op = take()
            right = parse_atom()
            return (left == right) if op == "==" else (left != right)
        return left

    def parse_atom() -> Any:
        kind, val = take()
        if val == "(":
            inner = parse_or()
            take(")")
            return inner
        if kind == "str":
            return json.loads(val)
        if kind == "var":
            return variables[val[1:]]
        if kind == "path":
            cur: Any = data
            for part in val.split(".")[1:]:
                cur = cur.get(part) if isinstance(cur, dict) else None
            return cur
        if kind == "word" and val in ("true", "false", "null"):
            return {"true": True, "false": False, "null": None}[val]
        raise AssertionError(f"unsupported jq atom: {(kind, val)!r}")

    result = bool(parse_or())
    assert index == len(tokens), f"unparsed trailing jq tokens: {tokens[index:]!r}"
    return result


def model_review_runs_for(pull: dict[str, Any], sha: str = SHA) -> bool:
    """Whether ``scripts/ci/hp-laptop/model.yml`` invokes ``review-pr`` for ``pull``."""
    expr = _extract_model_review_jq()
    subset_result = _eval_jq_subset(expr, pull, {"sha": sha})
    jq_bin = shutil.which("jq")
    if jq_bin:
        proc = subprocess.run(
            [jq_bin, "-e", "--arg", "sha", sha, expr],
            input=json.dumps(pull),
            text=True,
            capture_output=True,
            check=False,
        )
        assert proc.returncode in (0, 1), proc.stderr
        assert subset_result is (proc.returncode == 0)
    return subset_result


# --- Helpers and fakes ---------------------------------------------------------


def no_review_body(sha: str, reason: str, *, never: bool) -> str:
    flag = 1 if never else 0
    return (
        f"<!-- opencode-review:none sha={sha} never={flag} -->\n"
        f"No OpenCode review ran for this commit: {reason}"
    )


def no_review_comment(
    sha: str,
    reason: str,
    *,
    never: bool,
    author: str = REVIEW_AUTHOR,
    submitted_at: str = REVIEWED_AT,
) -> dict[str, Any]:
    return {
        "user": {"login": author},
        "body": no_review_body(sha, reason, never=never),
        "submitted_at": submitted_at,
    }


def make_pull(
    *,
    base_ref: str = "experimental",
    sha: str = SHA,
    draft: bool = False,
    state: str = "open",
    author_association: str = "OWNER",
    labels: list[dict[str, str]] | None = None,
) -> dict[str, Any]:
    return {
        "number": 7,
        "created_at": "2026-10-15T00:00:00Z",
        "state": state,
        "draft": draft,
        "mergeable": True,
        "labels": list(labels or []),
        "head": {"sha": sha},
        "base": {"sha": BASE_SHA, "ref": base_ref},
        "user": {"login": "dev"},
        "author_association": author_association,
        "title": "A change",
        "body": "Refs #3",
    }


class FakeWorkerGitHub(GitHub):
    """Minimal fake GitHub API for ``model_worker.publish_review``."""

    def __init__(self, pulls: list[dict[str, Any]]) -> None:
        super().__init__("o/r", "t")
        self._pulls = list(pulls)
        self.calls: list[tuple[str, str, Any]] = []

    def call(self, method: str, path: str, body: Any = None) -> Any:
        self.calls.append((method, path, body))
        if method == "GET":
            return self._pulls.pop(0) if len(self._pulls) > 1 else self._pulls[0]
        return {"id": 1}

    @property
    def posted_reviews(self) -> list[dict[str, Any]]:
        return [
            body
            for method, path, body in self.calls
            if method == "POST" and path.endswith("/reviews")
        ]


class FakeGateGitHub(GitHub):
    """Canned PR state for ``scripts.ci.gate`` without touching GitHub."""

    def __init__(self, pull: dict[str, Any] | None = None) -> None:
        super().__init__("o/r", "t")
        self.pr = pull if pull is not None else make_pull()
        self.issue_list: dict[int, dict[str, Any]] = {3: {"number": 3}}
        self.paths = ["server/src/teamup_server/health.py"]
        self.review_list: list[dict[str, Any]] = [dict(CLEAN_REVIEW)]
        self.review_run_list: list[dict[str, Any]] = [dict(REVIEW_RUN)]
        self.review_job_of: dict[int, list[dict[str, Any]]] = {
            11: [dict(REVIEW_JOB_RECORD)]
        }
        self.runs: list[dict[str, Any]] = list(GREEN_CHECKS)
        self.roles: dict[str, str] = {"maintainer": "admin", "dev": "write"}
        self.labeler = "maintainer"
        self.dispatched: list[tuple[int, str, bool]] = []
        self.reran: list[str] = []
        self.posted: list[tuple[str, str, str]] = []
        self.layer1: dict[str, tuple[str, str]] = {}

    def call(self, method: str, path: str, body: Any = None) -> Any:
        if path.startswith("/statuses/"):
            if body["context"] == "merge-gate":
                self.posted.append(
                    (path.removeprefix("/statuses/"), body["state"], body["description"])
                )
            else:
                self.layer1[body["context"]] = (body["state"], body["description"])
            return None
        if path.endswith("/rerun"):
            self.reran.append(path)
        return None

    def pull(self, number: int, wait: bool = True) -> dict[str, Any]:
        return self.pr

    def open_pulls(self) -> list[dict[str, Any]]:
        return [self.pr]

    def open_pulls_with_head(self, sha: str) -> list[int]:
        return [int(self.pr["number"])] if self.pr["head"]["sha"] == sha else []

    def check_runs(self, sha: str) -> list[dict[str, Any]]:
        return self.runs

    def file_entries(self, number: int) -> list[dict[str, Any]]:
        return [{"filename": p, "status": "modified", "patch": ""} for p in self.paths]

    def files(self, number: int) -> list[str]:
        return self.paths

    def reviews(self, number: int) -> list[dict[str, Any]]:
        return self.review_list

    def review_runs(self, sha: str) -> list[dict[str, Any]]:
        return self.review_run_list

    def review_jobs(self, run_id: int) -> list[dict[str, Any]]:
        return self.review_job_of.get(run_id, [])

    def dispatch_review(self, number: int, sha: str, force: bool = False) -> None:
        self.dispatched.append((number, sha, force))

    def threads(self, number: int) -> list[dict[str, Any]]:
        return []

    def issue_comments(self, number: int, since: str) -> list[dict[str, Any]]:
        return []

    def role(self, user: str) -> str:
        return self.roles.get(user, "read")

    def labeled_by(self, number: int) -> str:
        return self.labeler

    def base_changed_at(self, number: int) -> str:
        return ""

    def gate_description(self, sha: str) -> str:
        return self.posted[-1][2] if self.posted else ""

    def status_of(self, sha: str, context: str) -> tuple[str, str]:
        return self.layer1.get(context, ("", ""))

    def issue(self, number: int) -> dict[str, Any] | None:
        return self.issue_list.get(number)


# --- Case 1 & Case 2: PR into experimental -------------------------------------


def test_experimental_pr_runs_review_and_gate_passes_without_ready(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Case 1 & 2: experimental PR is accepted by model.yml, published, and passes
    merge-gate without ``ready`` when checks are green and no protected file changed."""
    pull = make_pull(base_ref="experimental")
    assert model_review_runs_for(pull, SHA), (
        "scripts/ci/hp-laptop/model.yml must run the OpenCode review for base `experimental`"
    )

    worker_gh = FakeWorkerGitHub([pull, pull])
    monkeypatch.setattr(
        model_worker,
        "result",
        lambda kind, **inputs: {
            "commit_id": SHA,
            "event": "COMMENT",
            "body": CLEAN_BODY,
            "comments": [],
        },
    )
    returned = model_worker.publish_review(worker_gh, 7, SHA, "0")
    assert returned is None
    assert len(worker_gh.posted_reviews) == 1
    assert worker_gh.posted_reviews[0]["body"] == CLEAN_BODY

    gate_gh = FakeGateGitHub(pull)
    gate_gh.review_list = [
        {
            "user": {"login": REVIEW_AUTHOR},
            "body": worker_gh.posted_reviews[0]["body"],
            "submitted_at": REVIEWED_AT,
        }
    ]
    auto(gate_gh, 7, REQUIRED, RUN_URL)
    assert gate_gh.posted == [(SHA, "success", AUTO_SUCCESS)]
    assert gate_gh.layer1[PROTECTED_STATUS][0] == "success"
    assert gate_gh.layer1[FINDINGS_STATUS] == ("success", "every finding is handled")
    assert gate_gh.layer1[LIMITS_STATUS] == ("success", "within the automation limits")


# --- Case 3: Protected files on experimental still need ready ------------------


def test_experimental_pr_touching_protected_file_still_requires_ready() -> None:
    """Case 3: protected paths on ``experimental`` stay blocked until a maintainer adds ``ready``."""
    pull = make_pull(base_ref="experimental")
    gh = FakeGateGitHub(pull)
    gh.paths = ["scripts/ci/gate.py"]

    auto(gh, 7, REQUIRED, RUN_URL)
    assert gh.posted[-1][1] == "pending"
    assert "protected path" in gh.posted[-1][2]
    assert gh.layer1[PROTECTED_STATUS][0] == "failure"

    gh.pr = make_pull(base_ref="experimental", labels=[{"name": LABEL}])
    auto(gh, 7, REQUIRED, RUN_URL)
    assert gh.posted[-1] == (SHA, "success", OVERRIDE_SUCCESS)
    assert gh.layer1[PROTECTED_STATUS][0] == "success"


# --- Case 4: A run that ends without a review ----------------------------------


@pytest.mark.parametrize(
    ("pulls", "expected_reason", "expected_never"),
    [
        (
            [make_pull(base_ref="release/1.0"), make_pull(base_ref="release/1.0")],
            "the base branch is `release/1.0`; the robot reviews `main` and `experimental`",
            True,
        ),
        (
            [make_pull(base_ref="experimental", draft=False), make_pull(base_ref="experimental", draft=True)],
            "the pull request is a draft",
            False,
        ),
        (
            [
                make_pull(base_ref="experimental", author_association="CONTRIBUTOR"),
                make_pull(base_ref="experimental", author_association="CONTRIBUTOR"),
            ],
            "the author is not a collaborator",
            True,
        ),
        (
            [make_pull(base_ref="experimental"), make_pull(base_ref="experimental")],
            "the private review run ended without a review",
            False,
        ),
    ],
)
def test_publish_review_posts_statement_and_returns_reason_on_no_review(
    monkeypatch: pytest.MonkeyPatch,
    pulls: list[dict[str, Any]],
    expected_reason: str,
    expected_never: bool,
) -> None:
    """Case 4 (worker): ``{"status": "no-review"}`` posts one comment review on ``sha``
    carrying ``<!-- opencode-review:none sha=<sha> never=<0|1> -->`` and returns the reason."""
    gh = FakeWorkerGitHub(pulls)
    monkeypatch.setattr(
        model_worker, "result", lambda kind, **inputs: {"status": "no-review"}
    )
    returned = model_worker.publish_review(gh, 7, SHA, "0")
    assert returned == expected_reason
    assert len(gh.posted_reviews) == 1
    posted = gh.posted_reviews[0]
    assert posted["commit_id"] == SHA
    assert posted["event"] == "COMMENT"
    assert posted["body"] == no_review_body(SHA, expected_reason, never=expected_never)
    assert not posted.get("comments")


def test_no_review_statement_picks_newest_trusted_statement_for_exact_sha() -> None:
    """Case 4 (gate parser): ignores other SHAs and non-bot authors, picks newest for ``sha``."""
    fn = getattr(ci_gate, "no_review_statement", None)
    assert callable(fn), "scripts.ci.gate.no_review_statement must exist"

    older_reason = "the private review run ended without a review"
    newer_reason = "the base branch is `release/1.0`; the robot reviews `main` and `experimental`"
    reviews = [
        no_review_comment(OTHER_SHA, "wrong sha", never=True, submitted_at="2026-10-20T04:10:00Z"),
        no_review_comment(SHA, older_reason, never=False, submitted_at="2026-10-20T04:01:00Z"),
        no_review_comment(SHA, newer_reason, never=True, submitted_at="2026-10-20T04:05:00Z"),
        no_review_comment(SHA, "spoofed by user", never=True, author="random-user", submitted_at="2026-10-20T04:09:00Z"),
    ]
    parsed = fn(SHA, reviews)
    assert parsed is not None
    reason, never = parsed
    assert reason == newer_reason
    assert never is True
    assert fn(OTHER_SHA, [no_review_comment(SHA, newer_reason, never=True)]) is None


def test_never_1_no_review_reports_reason_does_not_rerun_and_keeps_automation_limits_green(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Case 4 (gate, never=1): gate reports the reason, does not dispatch or re-run,
    and ``1 · Automation Limits`` stays green even after ``REVIEW_RERUNS`` attempts."""
    monkeypatch.setattr(time, "time", lambda: SWEEP_NOW)
    reason = "the base branch is `release/1.0`; the robot reviews `main` and `experimental`"
    pull = make_pull(base_ref="release/1.0")
    gh = FakeGateGitHub(pull)
    gh.review_list = [no_review_comment(SHA, reason, never=True)]
    gh.review_run_list = [{**REVIEW_RUN, "run_attempt": REVIEW_RERUNS}]

    assert review_problems(SHA, gh.review_list, gh.review_run_list, gh.review_jobs) == [
        f"no OpenCode review of this commit: {reason}"
    ]
    assert findings_verdict(gh, pull, ready=False, exempt=False) == (
        "pending",
        f"no OpenCode review ran for this commit: {reason}",
    )
    verdicts = layer1_verdicts(gh, pull, ready=False)
    assert verdicts[LIMITS_STATUS] == ("success", "within the automation limits")
    assert verdicts[FINDINGS_STATUS] == (
        "pending",
        f"no OpenCode review ran for this commit: {reason}",
    )

    # No rerun on a completed run, and no new dispatch when no runs exist.
    gh.review_run_list = [{**REVIEW_RUN, "run_attempt": 1}]
    assert request_review(gh, pull, sweeping=True, now=SWEEP_NOW) == ""
    assert gh.reran == []

    auto(gh, 7, REQUIRED, RUN_URL, wait=False)
    assert gh.reran == []
    assert gh.dispatched == []
    assert gh.posted == [
        (SHA, "pending", f"{AUTO_PENDING}no OpenCode review of this commit: {reason}"[:140])
    ]
    assert gh.layer1[LIMITS_STATUS] == ("success", "within the automation limits")

    gh.review_run_list = []
    assert request_review(gh, pull, sweeping=False, now=SWEEP_NOW) == ""
    assert gh.dispatched == []


def test_never_0_no_review_reports_reason_still_reruns_and_can_trip_limits_or_recover(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Case 4 (gate, never=0): transient no-review shows the reason, still re-runs on sweep,
    trips ``1 · Automation Limits`` at ``REVIEW_RERUNS``, and clears once a real review lands."""
    monkeypatch.setattr(time, "time", lambda: SWEEP_NOW)
    reason = "the private review run ended without a review"
    pull = make_pull(base_ref="experimental")
    gh = FakeGateGitHub(pull)
    gh.review_list = [no_review_comment(SHA, reason, never=False)]
    gh.review_run_list = [{**REVIEW_RUN, "run_attempt": 1}]

    auto(gh, 7, REQUIRED, RUN_URL, wait=False)
    assert gh.reran == ["/actions/runs/11/rerun"]
    assert gh.posted[-1][1] == "pending"
    assert reason in gh.posted[-1][2]
    assert gh.layer1[FINDINGS_STATUS] == (
        "pending",
        f"no OpenCode review ran for this commit: {reason}",
    )

    gh.review_run_list = [{**REVIEW_RUN, "run_attempt": REVIEW_RERUNS}]
    verdicts = layer1_verdicts(gh, pull, ready=False)
    assert verdicts[LIMITS_STATUS] == (
        "failure",
        f"the review re-ran {REVIEW_RERUNS} times without a verdict",
    )

    # A later real OpenCode review on the same commit supersedes the no-review statement.
    gh.review_list.append({**CLEAN_REVIEW, "submitted_at": "2026-10-20T04:05:10Z"})
    auto(gh, 7, REQUIRED, RUN_URL)
    assert gh.posted[-1] == (SHA, "success", AUTO_SUCCESS)
    assert gh.layer1[FINDINGS_STATUS] == ("success", "every finding is handled")
    assert gh.layer1[LIMITS_STATUS] == ("success", "within the automation limits")


# --- Case 5: PR into main stays exactly as today -------------------------------


def test_main_pr_behavior_is_unchanged(monkeypatch: pytest.MonkeyPatch) -> None:
    """Case 5: PR into ``main`` runs the review, waits with unchanged text, and merges cleanly."""
    pull = make_pull(base_ref="main")
    assert model_review_runs_for(pull, SHA)

    # Before any review or statement: exact existing texts and dispatch.
    gh_waiting = FakeGateGitHub(pull)
    gh_waiting.review_list = []
    gh_waiting.review_run_list = []
    auto(gh_waiting, 7, REQUIRED, RUN_URL)
    assert gh_waiting.dispatched == [(7, SHA, False)]
    assert gh_waiting.posted == [(SHA, "pending", f"{AUTO_PENDING}{NO_REVIEW}; review requested")]
    assert gh_waiting.layer1[FINDINGS_STATUS] == (
        "pending",
        "waiting for the OpenCode review of this commit",
    )

    # After a clean review on main (no protected files): merge-gate turns green without ready.
    worker_gh = FakeWorkerGitHub([pull, pull])
    monkeypatch.setattr(
        model_worker,
        "result",
        lambda kind, **inputs: {
            "commit_id": SHA,
            "event": "COMMENT",
            "body": CLEAN_BODY,
            "comments": [],
        },
    )
    assert model_worker.publish_review(worker_gh, 7, SHA, "0") is None

    gh_clean = FakeGateGitHub(pull)
    auto(gh_clean, 7, REQUIRED, RUN_URL)
    assert gh_clean.posted == [(SHA, "success", AUTO_SUCCESS)]


# --- Case 6: Another target branch gets no review ------------------------------


def test_other_target_branch_skips_review_in_model_workflow() -> None:
    """Case 6: a target branch other than ``main`` or ``experimental`` still runs no review."""
    for branch in ("release/1.0", "feature/other", "candidate/2026-12-30-2"):
        pull = make_pull(base_ref=branch)
        assert not model_review_runs_for(pull, SHA), (
            f"model.yml must not run review-pr for target branch {branch!r}"
        )


# --- Follow-up cases from PR #985 review (773fcb53) ----------------------------


@pytest.mark.parametrize("new_base", ["experimental", "main"])
def test_retarget_to_reviewed_base_reenables_review_and_limits_for_same_sha(
    monkeypatch: pytest.MonkeyPatch,
    new_base: str,
) -> None:
    """Same commit after a base change: an earlier ``never=1`` base-branch statement
    stops suppressing review dispatch/reruns and ``1 · Automation Limits`` once the PR
    targets ``experimental`` or ``main``; the gate stays pending until a qualifying
    review or authorized ``ready``."""
    monkeypatch.setattr(time, "time", lambda: SWEEP_NOW)
    old_reason = "the base branch is `release/1.0`; the robot reviews `main` and `experimental`"
    pull = make_pull(base_ref=new_base, sha=SHA, author_association="OWNER")
    gh = FakeGateGitHub(pull)
    gh.review_list = [no_review_comment(SHA, old_reason, never=True)]
    gh.review_run_list = [{**REVIEW_RUN, "run_attempt": 1}]

    # Sweep re-runs the old completed run instead of staying suppressed.
    auto(gh, 7, REQUIRED, RUN_URL, wait=False)
    assert gh.reran == ["/actions/runs/11/rerun"]
    assert gh.posted[-1][1] == "pending"

    # With no prior run on this SHA, request_review dispatches a fresh review.
    gh.review_run_list = []
    note = request_review(gh, pull, sweeping=False, now=SWEEP_NOW)
    assert note == "review requested"
    assert gh.dispatched == [(7, SHA, False)]

    # Exhausting reruns on the now-eligible PR trips 1 · Automation Limits.
    gh.review_run_list = [{**REVIEW_RUN, "run_attempt": REVIEW_RERUNS}]
    verdicts = layer1_verdicts(gh, pull, ready=False)
    assert verdicts[LIMITS_STATUS] == (
        "failure",
        f"the review re-ran {REVIEW_RERUNS} times without a verdict",
    )

    # Gate stays pending until a qualifying review (or authorized ready) arrives.
    gh.review_list.append({**CLEAN_REVIEW, "submitted_at": "2026-10-20T04:05:10Z"})
    auto(gh, 7, REQUIRED, RUN_URL)
    assert gh.posted[-1] == (SHA, "success", AUTO_SUCCESS)


def test_author_becoming_eligible_reenables_review_and_limits_for_same_sha(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Same commit after author eligibility changes: an earlier ``never=1`` outside-author
    statement stops suppressing review dispatch/reruns and ``1 · Automation Limits`` once
    the author is a collaborator; the gate stays pending until a qualifying review or
    authorized ``ready``."""
    monkeypatch.setattr(time, "time", lambda: SWEEP_NOW)
    old_reason = "the author is not a collaborator"
    pull = make_pull(base_ref="experimental", sha=SHA, author_association="COLLABORATOR")
    gh = FakeGateGitHub(pull)
    gh.review_list = [no_review_comment(SHA, old_reason, never=True)]
    gh.review_run_list = [{**REVIEW_RUN, "run_attempt": 1}]

    # Sweep re-runs instead of treating never=1 as permanent for this SHA.
    auto(gh, 7, REQUIRED, RUN_URL, wait=False)
    assert gh.reran == ["/actions/runs/11/rerun"]
    assert gh.posted[-1][1] == "pending"

    # With no prior run on this SHA, request_review dispatches a fresh review.
    gh.review_run_list = []
    note = request_review(gh, pull, sweeping=False, now=SWEEP_NOW)
    assert note == "review requested"
    assert gh.dispatched == [(7, SHA, False)]

    # Exhausting reruns on the now-eligible PR trips 1 · Automation Limits.
    gh.review_run_list = [{**REVIEW_RUN, "run_attempt": REVIEW_RERUNS}]
    verdicts = layer1_verdicts(gh, pull, ready=False)
    assert verdicts[LIMITS_STATUS] == (
        "failure",
        f"the review re-ran {REVIEW_RERUNS} times without a verdict",
    )

    # Authorized `ready` still unblocks the gate.
    gh.pr = make_pull(
        base_ref="experimental",
        sha=SHA,
        author_association="COLLABORATOR",
        labels=[{"name": LABEL}],
    )
    auto(gh, 7, REQUIRED, RUN_URL)
    assert gh.posted[-1] == (SHA, "success", OVERRIDE_SUCCESS)


def test_publish_review_reports_transient_draft_reason_when_draft_at_entry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Draft at the start: ``publish_review`` reports the draft reason as transient
    (``never=0``) for the same open head instead of returning silently."""
    draft_pull = make_pull(base_ref="experimental", sha=SHA, draft=True, state="open")
    gh = FakeWorkerGitHub([draft_pull, draft_pull])
    monkeypatch.setattr(
        model_worker, "result", lambda kind, **inputs: {"status": "no-review"}
    )

    returned = model_worker.publish_review(gh, 7, SHA, "0")
    assert returned == "the pull request is a draft"
    assert len(gh.posted_reviews) == 1
    posted = gh.posted_reviews[0]
    assert posted["commit_id"] == SHA
    assert posted["event"] == "COMMENT"
    assert posted["body"] == no_review_body(
        SHA, "the pull request is a draft", never=False
    )


def test_publish_review_draft_to_ready_during_run_stays_transient_and_gate_reruns(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Draft to ready during the run: ``publish_review`` does not return silently on
    a draft entry; it records a transient (``never=0``) no-review statement on the
    open head so the gate re-runs the review once the PR is ready."""
    monkeypatch.setattr(time, "time", lambda: SWEEP_NOW)
    draft_pull = make_pull(base_ref="experimental", sha=SHA, draft=True, state="open")
    ready_pull = make_pull(base_ref="experimental", sha=SHA, draft=False, state="open")
    worker_gh = FakeWorkerGitHub([draft_pull, ready_pull])
    monkeypatch.setattr(
        model_worker, "result", lambda kind, **inputs: {"status": "no-review"}
    )

    returned = model_worker.publish_review(worker_gh, 7, SHA, "0")
    assert returned in (
        "the pull request is a draft",
        "the private review run ended without a review",
    )
    assert len(worker_gh.posted_reviews) == 1
    posted = worker_gh.posted_reviews[0]
    assert posted["commit_id"] == SHA
    assert posted["event"] == "COMMENT"
    assert posted["body"] == no_review_body(SHA, returned, never=False)

    # Once ready, the gate sees never=0 and re-runs the review for the same head.
    gate_gh = FakeGateGitHub(ready_pull)
    gate_gh.review_list = [
        {
            "user": {"login": REVIEW_AUTHOR},
            "body": posted["body"],
            "submitted_at": REVIEWED_AT,
        }
    ]
    gate_gh.review_run_list = [{**REVIEW_RUN, "run_attempt": 1}]
    auto(gate_gh, 7, REQUIRED, RUN_URL, wait=False)
    assert gate_gh.reran == ["/actions/runs/11/rerun"]
    assert gate_gh.posted[-1][1] == "pending"


@pytest.mark.parametrize(
    "after_pull",
    [
        pytest.param(
            make_pull(base_ref="experimental", sha=OTHER_SHA, state="open"),
            id="new-commit-during-run",
        ),
        pytest.param(
            make_pull(base_ref="experimental", sha=SHA, state="closed"),
            id="closed-during-run",
        ),
    ],
)
def test_publish_review_skips_no_review_publication_when_head_replaced_or_pr_closed(
    monkeypatch: pytest.MonkeyPatch,
    after_pull: dict[str, Any],
) -> None:
    """New commit (or close) during the run: after ``{"status": "no-review"}``,
    ``publish_review`` rechecks open state and head SHA and posts nothing if the
    head was replaced or the PR was closed."""
    before_pull = make_pull(base_ref="experimental", sha=SHA, state="open", draft=False)
    gh = FakeWorkerGitHub([before_pull, after_pull])
    monkeypatch.setattr(
        model_worker, "result", lambda kind, **inputs: {"status": "no-review"}
    )

    returned = model_worker.publish_review(gh, 7, SHA, "0")
    assert returned is None
    assert gh.posted_reviews == []
