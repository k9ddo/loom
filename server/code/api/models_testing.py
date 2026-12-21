"""The test plane: code.test_gate (tests to run, and the touched definitions measured
unexecuted or linked to no test), code.test_home, code.tests_for and code.coverage_claim.
"""

from __future__ import annotations

from typing import Annotated, Any

from pydantic import BaseModel, Field, SerializerFunctionWrapHandler, model_serializer

from server.code.api.models_common import _CodeIdentity, _drop_unset_resolved_by
from server.core.content_tag import CONTENT
from server.operations.arguments import PerItemInput
from server.operations.reply_shape import ReplyChars

# ============================================================
# code.test_gate (pre-PR obligations: tests to run + what no test is shown to run)
# ============================================================


class CodeTestGateInput(_CodeIdentity, ReplyChars, PerItemInput):
    """The pre-PR question in one call: for THIS change, which tests must run, and
    which touched definitions no test is shown to run. Diff-shaped like code.impact
    (files and/or a unified diff); the answer is the tests, two lists of touched
    definitions and one boolean, `obligations`, that a Stop hook or CI step can gate on.
    Tests come back in EVIDENCE order — a changed test file, then tests a coverage run
    measured executing a touched definition, then the test file named after an edited
    Python module, then tests a call chain links to a touched definition, then the stem
    partner of a changed source file, then the mined test map, then (while the list is
    shorter than four) tests that call other definitions of the edited files — each row
    saying why it is there and how to run it (or `run_unknown` when the harness is not
    derivable from the path; never a guessed command). At most four leads (a call-chain row
    whose test uses a touched definition only through another definition, a test-map row, a
    neighbour) are named beside the other rows, with a lower bound on the rest in
    `tests_unnamed`. Each row says `must_run`: the rows tied to the change itself come
    first, and `must_run_total` counts them."""

    # Changed file paths; a test file here is itself a test to run. Unioned with the
    # diff's paths; files and/or `diff` must be given.
    files: list[str] = Field(default_factory=list, max_length=50)
    # A unified diff against the revision the index holds (the working tree against HEAD, a
    # pull request against its merge base). Each changed line touches the innermost
    # function or class it sits in; a line in neither touches nothing. Added lines that
    # replace nothing touch the definition that holds the lines on both sides of them;
    # decorators touch the definition below, and Python lines indented as deep as the line
    # above touch the definition that line ends (both need the diff's lines, not only its
    # hunk headers). A file with no hunks, as from `files` alone, touches every function
    # in it.
    diff: str = Field(default="", max_length=200_000)
    # Reverse-edge hops to look for tests through. Two is code.impact's
    # ceiling; three reaches integration tests that sit behind a fixture.
    depth: int = Field(default=2, ge=1, le=3)
    # At most this many rows in each of `tests`, `untested` and `unlinked` (at most 200).
    limit: int = Field(default=30, ge=1, le=200)
    # A commit (4 to 40 hex chars) to answer as of, such as the merge commit of the reviewed
    # PR: the head's links less the test files it does not hold and the coverage runs it
    # does not contain; '' = the indexed head. A test it held that the head no longer links
    # (deleted, renamed, its call removed) is not listed, and a call added after it to a
    # test file it holds still links. `files` and `diff` are read as sent, the hunks against
    # the head's definitions. A commit the mirror cannot place inside the indexed head is
    # refused (422), and a mirror not ready yet answers 503 (the code index's operations
    # page lists each case).
    at_commit: str = Field(default="", max_length=40, pattern=r"^([0-9a-fA-F]{4,40})?$")


class CodeTestHomeInput(_CodeIdentity, ReplyChars, PerItemInput):
    """Where does a new test case belong? A dedup fingerprint —
    the affected file stems, the settings the test uses, the engine class,
    the symbols it exercises — against the indexed tests tree. Answers
    `add_case_to` with the existing stateless or integration file that
    already covers the area (the maintainers' most repeated ask), or
    `new_file_justified`, or `unknown` when the positive control failed.
    Also the next free stateless test number."""

    # Source file stems the change affects (a path or extension is stripped); matched in
    # test content and against indexed source paths. Malformed entries are dropped.
    file_stems: list[str] = Field(default_factory=list, max_length=10)
    # Setting names the test uses (lower snake_case); others are dropped.
    settings: list[str] = Field(default_factory=list, max_length=10)
    # The engine class (`MergeTree`; parameters stripped), matched as `ENGINE = <name>`.
    engine: str = Field(default="", max_length=60)
    # Symbols the test exercises; the part after the last `::` is what is matched.
    symbols: list[str] = Field(default_factory=list, max_length=10)
    # At most this many `candidates` (at most 50).
    limit: int = Field(default=10, ge=1, le=50)


class CodeTestHomeOutput(BaseModel):
    # add_case_to | new_file_justified | unknown
    verdict: str = "unknown"
    # The top candidate's path when the verdict is add_case_to; '' otherwise.
    home: Annotated[str, CONTENT] = ""
    # {path, matched: ["setting:x", "engine:MergeTree", …], map_confidence, score,
    #  reference: the candidate's indexed expectation file or null}
    candidates: Annotated[list[dict[str, Any]], CONTENT] = Field(default_factory=list)
    # The fingerprint as normalized, `kind:value` per part (stem, setting, engine, symbol).
    parts: Annotated[list[str], CONTENT] = Field(default_factory=list)
    # Indexed source files whose stem is one of `file_stems` (first 20).
    src_paths: Annotated[list[str], CONTENT] = Field(default_factory=list)
    # The highest stateless test number in the index plus one; 0 when none was found.
    next_free_stateless_number: int = 0
    # {symbol, ok}: the positive control this call ran; ok=False ⇒ unknown
    control: Annotated[dict[str, Any], CONTENT] = Field(default_factory=dict)
    # Id of this call's row in `loom.code_search_trace`.
    trace_run_id: str = ""


class CodeCoverageClaimInput(_CodeIdentity, ReplyChars, PerItemInput):
    """Is this already tested? One subject — a symbol name (a C++ symbol or a SQL-level
    function name such as `sumMap`), a source path or a setting name — and the tests
    that reach it, each row with its evidence `tier`: `exact_scoped` (a test names the
    qualified symbol or the SQL name the class registers), `pr_cooccurrence` (the test
    file changed with the source in a PR), `short_name_grep` (a test contains the bare
    method name), `file_reference` (a test names another function the same file
    registers), `path_convention`, and `executed` above them all (an imported per-test
    coverage run measured the test executing the subject's lines). `strongest_tier`
    summarises; `search_terms` says which literal was grepped at which tier; `measured`
    says whether the run executed the subject at all. Verdict `covered_by` needs an
    executed, exact_scoped or pr_cooccurrence row; `weak_evidence` when only weaker tiers
    were found (`uncovered` when the run measured the subject unexecuted);
    `uncovered` when nothing was — the last two only when the call's positive control
    found the corpus measurable, otherwise `unknown`. Both test trees (0_stateless,
    1_stateful) and tests/integration are searched."""

    # The subject as a symbol name (qualified or bare) or a SQL-level function name.
    symbol: str = Field(default="", max_length=300)
    # The subject as a repository-relative source path.
    path: str = Field(default="", max_length=1000)
    # The subject as a setting name.
    setting: str = Field(default="", max_length=120)
    # At most this many `tests` rows (at most 100).
    limit: int = Field(default=20, ge=1, le=100)
    # "give exactly one of symbol, path, setting" is the handler's check,
    # raised after the namespace gate


class CodeCoverageClaimOutput(BaseModel):
    @model_serializer(mode="wrap")
    def _drop_unset(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        return _drop_unset_resolved_by(handler(self))

    # The subject as given (the one of symbol, path, setting that was set).
    subject: str = ""
    # symbol | path | setting
    subject_kind: str = ""
    # covered_by | weak_evidence | uncovered | unknown
    verdict: str = "unknown"
    # {test_path, methods: [...], tier, confidence, evidence}
    tests: Annotated[list[dict[str, Any]], CONTENT] = Field(default_factory=list)
    # Tests found before `limit` (the larger of the rows and the grep's match count).
    tests_total: int = 0
    # The source files the subject lives in: the path itself, the files defining the
    # resolved symbol (first 20), or [] for a setting.
    src_paths: Annotated[list[str], CONTENT] = Field(default_factory=list)
    # exact when a test names the subject or the include graph reaches it;
    # lower_bound when only mined co-occurrence or a path convention says so
    epistemic: str = "lower_bound"
    # The strongest evidence tier among the rows (executed | exact_scoped |
    # pr_cooccurrence | short_name_grep | file_reference | path_convention), '' when no
    # test was found.
    strongest_tier: str = ""
    # The literals the grep ran, each with the tier a hit counts as — the SQL names the
    # class registers and the qualified form are `exact_scoped`, the bare method name
    # `short_name_grep`.
    search_terms: Annotated[dict[str, str], CONTENT] = Field(default_factory=dict)
    # `registration` when the subject was a SQL-level name bound to its implementing
    # class through the registration statement; '' and off the wire otherwise.
    resolved_by: str = ""
    # {symbol, ok[, via]}: the positive control this call ran; ok=False ⇒ unknown.
    # `via: unit_tests` when a test unit reaching the subject stood in for it.
    control: Annotated[dict[str, Any], CONTENT] = Field(default_factory=dict)
    # Imported execution evidence, {} when none exists: measured, executed, paths,
    # hits, commit (empty for mixed commits), commits, index_commit, run_current,
    # files (per-path commit, indexed_commit, symbol_commits, freshness), freshness,
    # unverified_paths, unmeasured_paths. Only verified source and symbol-span identities
    # contribute hits; nonexecution also requires a run at the current index watermark.
    # Freshness is verified | partial | unverified.
    measured: Annotated[dict[str, Any], CONTENT] = Field(default_factory=dict)
    # Id of this call's row in `loom.code_search_trace`.
    trace_run_id: str = ""


class CodeTestGateOutput(BaseModel):
    # {test_path, why, evidence, run, run_unknown, must_run} per test file, strongest
    # evidence first. `why` is the kind of evidence: `changed_test` (the file is in the
    # diff), `coverage` (a coverage run measured it executing a touched definition:
    # `links_to`, `confidence` the specificity of the test-map row that says so; when a call
    # chain links the file too, `evidence` names the chain's test and the row carries its
    # `hop`, `callers` and `via`), `static_call` (a call chain links its tests to a touched
    # definition: `hop` of its surest test (one that uses a touched definition itself, then
    # one that uses it through a test helper, else the nearest), `callers` how many of its
    # definitions the walk reaches, `links_to` naming up to ten of the definitions, `via`
    # `constructor` when the test calls the class of a touched constructor or a subclass
    # that inherits it, `enclosing` when it calls the function a touched nested function is
    # defined in or `fixture` when it reaches through a fixture), `stem_partner` (its name
    # holds the stem of a changed source file: `src_path`), `test_map` (mined history about
    # the file: `src_path`, `confidence`, the methods that mined it in `evidence`; a
    # co-change first, then a name, then a coverage run alone), `file_neighbor` (it calls
    # `callees` other definitions of the edited files and says nothing about the touched
    # ones; listed only while the other kinds leave fewer than four rows, and never more
    # than fill the list to four). A row carries `named_for` when the file is the one test
    # file named after an edited Python module (`test_foo.py` for `foo.py`, the path of the
    # module): it comes right after the `changed_test` and `coverage` rows, as a
    # `stem_partner` row unless a call chain links the file too. Within a kind a row that is
    # no lead is first, then a lead whose test uses the change through a test helper, then a
    # file a call chain names a test in, the nearest hop before the others, then the file
    # linked to more of the touched definitions, then the one with more `callers` or
    # callees, then the surer test-map class, then the higher `confidence`. Each row says
    # `must_run`: true for a test tied to the change itself (a `changed_test` or `coverage`
    # row, a `static_call` row whose test file uses a touched definition itself, at one hop:
    # calls it or the class of a touched constructor, reads or writes it, or takes it as a
    # fixture; the file named after an edited module, where the repository keeps its tests),
    # which come first and are never cut as leads; false for a `static_call` row whose test
    # reaches the change only through another definition (a test helper, a longer chain, a
    # call of an enclosing function, which need not run the nested one, an override or a
    # subclass, as a test double is), for the other `stem_partner` rows, and for `test_map`
    # and `file_neighbor` rows: those may not run the changed code. With `at_commit` older
    # than the head, a row the index derives whose file differs between that commit and the
    # head carries `changed_since_at: true`; a `changed_test` row is the caller's own and
    # carries none.
    tests: Annotated[list[dict[str, Any]], CONTENT] = Field(default_factory=list)
    # Touched source definitions a coverage run measured unexecuted, at a commit the index
    # verified: {qualified_name, path, start_line, commit}. Empty without such a run. The
    # run is read against the lines after a definition's first: the declaration line runs
    # when the module is imported, under whichever test imports it first. Empty with
    # `at_commit` older than the head: only a run at the indexed head counts a definition
    # unexecuted, and the commit does not contain the head.
    untested: Annotated[list[dict[str, Any]], CONTENT] = Field(default_factory=list)
    # Touched source definitions no coverage run measured and no call chain links a test
    # to: {qualified_name, path, start_line}. Not proof that no test runs them: tests reach
    # code through fixtures, string dispatch and entry points the graph has no edge for. A
    # `stem_partner`, `test_map` or `file_neighbor` row never takes a definition off this
    # list.
    unlinked: Annotated[list[dict[str, Any]], CONTENT] = Field(default_factory=list)
    # The change as the gate saw it.
    changed_files: Annotated[list[str], CONTENT] = Field(default_factory=list)
    # The source definitions the change touches, {qualified_name, path, start_line, tier},
    # by path and line (first 200). With `at_commit` older than the head, a row whose file
    # differs between that commit and the head carries `changed_since_at: true`, as do the
    # file's `unlinked` rows: the change's hunks land on the head's definitions, and
    # `files` alone touches every function the head holds in the file.
    touched_symbols: Annotated[list[dict[str, Any]], CONTENT] = Field(default_factory=list)
    # True while `tests` or `untested` is non-empty: run the tests, whose green says as much
    # as each row's `why` (a `coverage` test was measured executing a touched definition; a
    # `static_call` test is linked to one by a call chain and usually, not always, runs it;
    # a `stem_partner`, `test_map` or `file_neighbor` test is about the file and may not run
    # the changed code), and write a test for (or explain) the untested rows. `unlinked`
    # alone asks for nothing.
    obligations: bool = False
    # Rows of `tests` before `limit`.
    tests_total: int = 0
    # Rows of `tests` before `limit` that say `must_run: true`: the tests to run first.
    must_run_total: int = 0
    # At least this many test files are left out of `tests` as leads: a `static_call` row
    # whose test uses a touched definition only through another definition, a `test_map` row
    # or a `file_neighbor` row, as for a base class every test reaches through its
    # subclasses or a suite that runs every function of a directory; the file named after an
    # edited module is never one. At most four leads are named, the strongest first, beside
    # every row of another kind. Of `file_neighbor` rows the order cannot tell apart at the
    # cut none is named (seven files that each call one definition of the edited file name
    # none); `static_call` and `test_map` rows of one strength are cut by path. A lower
    # bound: at most 200 test-map rows and 200 neighbour files are read, and no neighbour is
    # counted beside four or more other rows. 0 when four or fewer rows are leads.
    tests_unnamed: int = 0
    # Rows of `untested` before `limit`.
    untested_total: int = 0
    # Rows of `unlinked` before `limit`.
    unlinked_total: int = 0
    # True when `limit` cut `tests` short of `tests_total`, or at an older `at_commit` when
    # more rows match than the test map's read (200 rows) or the file-neighbour read
    # (`LOOM_CODE_TEST_NEIGHBOR_ROWS`) takes and `at_commit` left some of those read out
    # (`truncated` too).
    tests_capped: bool = False
    # True when `limit` cut `untested` short of `untested_total`.
    untested_capped: bool = False
    # True when `limit` cut `unlinked` short of `unlinked_total`.
    unlinked_capped: bool = False
    # Same epistemic contract as code.callers: the graph is a floor, so a test missing
    # from `tests` is one the index cannot see.
    counts_floor: bool = True
    # `measured` when a verified coverage run settled every touched definition, every
    # changed line sat in one and every changed source file touched one; otherwise
    # `lower_bound`. The gate never answers `exact`: a static graph cannot show that no
    # test runs a definition. A change that touches no source definition is never
    # `measured`, nor is one with a changed source file at `at_commit` older than the head
    # (`head_links`).
    epistemic: str = "lower_bound"
    # What limits the answer, from code.callers' causes (unresolved_calls, ambiguous_calls,
    # treesitter_only_files, external_calls, truncated: a hop read or the read of the
    # coverage rows hit its limit, or `tests_capped` says a test-map or neighbour read did
    # at an older `at_commit`), which limit `tests` under either `epistemic`, and three of
    # its own that make it `lower_bound`: `unmapped_changes` (a changed line sits in no
    # definition the index holds: module-level code, text added above a definition, a file
    # with no definition or one the index does not hold), `no_coverage` (no verified
    # coverage run measured a touched definition) and, with `at_commit` older than the head
    # and a changed source file, `head_links` (the head's links filtered to the commit: a
    # test the commit held that the head no longer links is missing, and a test or call
    # added after it still links). Empty under `lower_bound` for a change of test files
    # only: the gate lists the changed tests and does not look for the tests that use a
    # changed test helper.
    causes: list[str] = Field(default_factory=list)
    # Distinct symbols reached per hop BEFORE any slicing: {1: n, 2: m}; with `at_commit`,
    # the nodes kept at that commit. The true size of the radius when `truncated` says the
    # rows are a page.
    by_hop_counts: dict[int, int] = Field(default_factory=dict)
    # With `at_commit`: {sha, head, dropped}, the commit answered as of, the indexed head
    # the links were read at and how many test files the index rows name that the commit
    # does not hold (left out; the change's own files are never left out or counted); {}
    # without `at_commit`.
    at_commit: dict[str, Any] = Field(default_factory=dict)
    # Id of this call's row in `loom.code_search_trace`.
    trace_run_id: str = ""


# ============================================================
# code.tests_for
# ============================================================


class CodeTestsForInput(_CodeIdentity, ReplyChars, PerItemInput):
    """Which stateless tests carry EVERY named facet: the tests that `SET` a setting,
    call a function, create an `ENGINE`, read a `system.*` table, use a `FORMAT`, carry
    a `-- Tags:` tag, or expect an error name in a `{ serverError X }` hint — from the
    statement records of `.sql` tests (`loom.code_test_facets`), one keyed read, no
    chunk scan. Facets AND together; `same_statement` on a row says they co-occur on one
    statement ("expects NUMBER_OF_ARGUMENTS_DOESNT_MATCH from a call to arrayJoin" wants
    that). Kinds: `setting`, `function`, `engine`, `type`, `system_table`, `format`,
    `error_code`, `tag`, `statement_kind`. Names are as written in the test
    (`quantileExactWeightedInterpolated`, `ReplicatedMergeTree`, `BAD_ARGUMENTS`); a
    hint's numeric code is its own name (`62`). SQL inside TypeScript, Python, Go and
    shell files adds `dialect`, `table_read`, `table_write`; the file facts `http_route`
    (`GET /users/:id`, at the handler) cover TypeScript / JavaScript / Python, C# (ASP.NET
    Core, `GET /api/invoices/{id}`), PHP (Laravel, Symfony) and Java (Spring, JAX-RS,
    Micronaut), and `env_var` (`DATABASE_URL`, at the read) TypeScript / JavaScript /
    Python."""

    # {kind, name} per facet (kinds above; an unknown kind or an empty name is refused);
    # duplicates are dropped.
    facets: list[Annotated[dict[str, str], Field(fail_fast=True)]] = Field(
        min_length=1, max_length=24
    )
    # At most this many `tests` rows (at most 500).
    limit: int = Field(default=50, ge=1, le=500)
    # `closest: true` answers "the existing test most like this one" instead of "the
    # tests carrying every facet": candidates share at least one facet and rank by a
    # weighted per-kind Jaccard over their whole facet sets; each row carries
    # `similarity`, `shared` (what the candidate has of the ask) and `missing` (what the
    # ask has that it lacks — the diff a new case would add). Up to 24 facets may be
    # named.
    closest: bool = False
    # A commit (4 to 40 hex chars) to answer as of, such as the merge commit of the reviewed
    # PR: the head's tests less the files it does not hold; '' = the indexed head. A test it
    # held that the head no longer matches (deleted, renamed, the statement removed) is not
    # listed, and a statement added after it to a file it holds still matches. A commit the
    # mirror cannot place inside the indexed head is refused (422), and a mirror not ready
    # yet answers 503 (the code index's operations page lists each case).
    at_commit: str = Field(default="", max_length=40, pattern=r"^([0-9a-fA-F]{4,40})?$")


class CodeTestsForOutput(BaseModel):
    # {path, ordinals, lines, confidence, same_statement}, keyword-bound
    # matches (confidence 1.0) before call-shaped ones (0.8), then by path;
    # with `closest`: {path, similarity, shared, missing, extra_facets} by
    # similarity descending. With `at_commit` older than the head, a row whose file differs
    # between that commit and the head carries `changed_since_at: true`: its facets are
    # the head's, and a statement added after the commit still matches.
    tests: Annotated[list[dict[str, Any]], CONTENT] = Field(default_factory=list)
    # Matching tests before `limit` (with `closest`, the candidates read). With `at_commit`
    # older than the head, less the files the commit does not hold among the rows read: the
    # first 500 matches (an upper bound when more match), or with `closest` the candidates
    # read (at most 400, or `limit` when larger).
    total: int = 0
    # True when `total` exceeds the rows returned, or with `closest` at an older commit
    # when more candidates share a facet than were read.
    truncated: bool = False
    facets: Annotated[list[dict[str, str]], CONTENT] = Field(default_factory=list)  # as resolved
    # '' when rows were returned, when `at_commit` left out every row read while more match
    # (`truncated`), or when nothing matched at `at_commit` older than the head (the head's
    # facets cannot show that no test the commit held carried them); `no_match` when the
    # namespace holds facet rows of every asked kind but none carry these names (an answer);
    # `not_covered` when some asked kind has no row in the namespace at all (its lanes never
    # wrote that kind — a TypeScript tree asked for a `setting`, or a tree indexed before
    # the kind existed; grep is the fallback).
    verdict: str = ""
    # True only for `not_covered` (the index cannot answer; grep instead).
    abstain: bool = False
    uncovered_kinds: list[str] = Field(default_factory=list)  # the kinds behind not_covered
    # Provenance + freshness: branch, commit, indexed_at, lag_commits (int, -1
    # unknown), stale (bool: lag > LOOM_CODE_STALE_AFTER_COMMITS), status.
    as_of: dict[str, Any] = Field(default_factory=dict)
    # With `at_commit`: {sha, head, dropped}, the commit answered as of, the indexed head
    # the facets were read at and how many of the files read the commit does not hold (left
    # out): of the first 500 matches, or with `closest` of every candidate that shares a
    # facet (at most 400, or `limit` when larger), and of the CMake lists whose globs cover
    # an asked `builds` path; {} without `at_commit`.
    at_commit: dict[str, Any] = Field(default_factory=dict)
    # Estimated tokens of the returned paths (about 4 characters per token).
    tokens_returned: int = 0
    # Server time spent on the call, in milliseconds.
    took_ms: int = 0
    # Id of this call's row in `loom.code_search_trace`.
    trace_run_id: str = ""
