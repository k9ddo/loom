"""Wire models of `namespace.findings_history`: a namespace's stored finding counts by
day.

The curator's scheduled pass stores, once a day, how many findings each rule of the
usage report, the integrity report and the worklist counted, each at its report's
default inputs. A day with no stored row is absent from the answer, never zero.
"""

from __future__ import annotations

from datetime import date, datetime

from pydantic import BaseModel, Field

from server.operations.reply_shape import ReplyResume


class NamespaceFindingsHistoryInput(ReplyResume):
    """Read a namespace's stored finding counts by day, newest first: how many findings
    each rule of the usage report, the integrity report and the worklist counted, with
    the codes that rose against the previous stored day. Each count was computed by the
    curator's scheduled pass at its report's default inputs. A day with no stored row is
    absent, never zero."""

    org: str = Field(description="The organization that holds the namespace.")
    namespace: str = Field(description="The namespace whose stored finding counts are read.")
    days: int = Field(
        default=30,
        ge=1,
        le=90,
        description=(
            "How many UTC days, ending today, to answer; 1 to 90, default 30. A day with "
            "no stored row is absent from the answer."
        ),
    )


class StoredFindingCode(BaseModel):
    """One code the answered days counted."""

    key: str = Field(
        description="`<source>.<code>`: the key every list and map of the answer names it by."
    )
    source: str = Field(
        description="The report that counted it: `audit`, `validate` or `worklist`."
    )
    code: str = Field(description="The finding code, check name or worklist kind.")
    severity: str = Field(
        description=(
            "The severity stored on the newest answered day that counted the code; empty "
            "for a worklist kind, which has none."
        )
    )
    meaning: str = Field(
        description=(
            "What this server says the code means; empty for a code this server does not know."
        )
    )
    rule_version: int = Field(
        description="The rule's version on the newest answered day that counted the code."
    )


class StoredFindingDay(BaseModel):
    """One stored day: the counts of the newest pass that started on it."""

    day: date = Field(description="The UTC date the pass started.")
    computed_at: datetime = Field(description="When the pass started its reports.")
    complete: bool = Field(
        description=(
            "False when the pass skipped a rule or a report. A skipped key of `not_shown` "
            "does not count: a day that skipped only such keys is complete."
        )
    )
    counts: dict[str, int] = Field(
        description=(
            "Each key counted above zero, to its count at the report's default inputs. A "
            "key of `codes` that is neither here nor in `not_run` counted zero on this day."
        )
    )
    not_run: list[str] = Field(
        description="The keys of `codes` whose rule did not run on this day: not counted."
    )
    rules_skipped: list[str] = Field(
        description=(
            "The rules the pass skipped, as stored: a key, or the bare source name of a "
            "report that did not answer."
        )
    )
    rose: list[str] = Field(
        description=(
            "The keys counted higher than on the previous stored day, whatever the gap "
            "between the two, under the same rule version. The oldest answered day is "
            "compared only with a row stored on the day before the window."
        )
    )
    rule_changed: list[str] = Field(
        description=(
            "The keys counted on this day and the previous stored day under different "
            "rule versions: the two counts do not compare, and the key is never in `rose`."
        )
    )


class NamespaceFindingsHistoryOutput(BaseModel):
    """A namespace's stored finding counts, newest day first. Each count was computed by
    the curator's scheduled pass at its report's default inputs. A day with no stored
    row is absent, never zero."""

    org: str = Field(description="The organization that holds the namespace.")
    namespace: str = Field(description="The namespace the counts are of.")
    window_days: int = Field(description="The `days` the call asked for.")
    scheduled: bool = Field(
        description=(
            "Whether a count is stored from now on: the curator worker runs and the "
            "namespace's curator mode is not `off`. It says nothing about the days "
            "already stored."
        )
    )
    cadence_seconds: int = Field(
        description="The seconds between two scheduled passes of a namespace."
    )
    codes: list[StoredFindingCode] = Field(
        description=(
            "Every code an answered day counted, zero included, once: by source (`audit`, "
            "`validate`, `worklist`), then by code."
        )
    )
    days: list[StoredFindingDay] = Field(
        description="The stored days of the window, newest first; a day with no row is absent."
    )
    not_shown: list[str] = Field(
        description=(
            "The stored keys of worklist kinds whose count the caller is not shown: named, "
            "and in no other list or map of the answer."
        )
    )
