"""The `skill` operations the registry serves; wire models are in models_skills.py."""

from __future__ import annotations

from server.identity.api.models_skills import (
    SkillCheckInput,
    SkillCheckOutput,
    SkillDecideInput,
    SkillDecideOutput,
    SkillDeleteInput,
    SkillDeleteOutput,
    SkillForkInput,
    SkillForkOutput,
    SkillGetInput,
    SkillGetOutput,
    SkillListInput,
    SkillListOutput,
    SkillSaveInput,
    SkillSaveOutput,
    SkillUsageInput,
    SkillUsageOutput,
)
from server.identity.app.skill_decide import handle_skill_decide
from server.identity.app.skill_delete import handle_skill_delete
from server.identity.app.skill_fork import fork_audit_subject, handle_skill_fork
from server.identity.app.skill_save import handle_skill_save, save_audit_subject
from server.identity.app.skill_usage import handle_skill_usage
from server.identity.app.skills import handle_skill_check, handle_skill_get, handle_skill_list
from server.operations.base import Operation, Role
from server.operations.reply_shape import OFFSET, ReplyShape

skill_check = Operation(
    name="skill.check",
    maturity="experimental",
    input_model=SkillCheckInput,
    output_model=SkillCheckOutput,
    handler=handle_skill_check,
    idempotent=True,
    required_role=Role.VIEWER,
    audit=False,
)

skill_list = Operation(
    name="skill.list",
    maturity="experimental",
    input_model=SkillListInput,
    output_model=SkillListOutput,
    handler=handle_skill_list,
    idempotent=True,
    required_role=Role.VIEWER,
    audit=False,
)

skill_get = Operation(
    name="skill.get",
    maturity="experimental",
    input_model=SkillGetInput,
    output_model=SkillGetOutput,
    handler=handle_skill_get,
    idempotent=True,
    required_role=Role.VIEWER,
    audit=False,
    # `SKILL.md` is served first, then the files; a cut continues by replay.
    reply_shape=ReplyShape(
        kind="items",
        paths=("files",),
        lead="content",
        narrow=("include_files", "path", "history", "include_evidence"),
        resume=OFFSET,
    ),
)

skill_save = Operation(
    name="skill.save",
    maturity="experimental",
    input_model=SkillSaveInput,
    output_model=SkillSaveOutput,
    handler=handle_skill_save,
    # A retry of a save that landed finds its own files as the latest revision and
    # writes nothing.
    idempotent=True,
    required_role=Role.WRITER,
    audit=True,
    audit_subject=save_audit_subject,
)

skill_fork = Operation(
    name="skill.fork",
    maturity="experimental",
    input_model=SkillForkInput,
    output_model=SkillForkOutput,
    handler=handle_skill_fork,
    # A retry of a fork that landed finds the files and the original recorded on the
    # latest revision and writes nothing.
    idempotent=True,
    required_role=Role.WRITER,
    audit=True,
    audit_subject=fork_audit_subject,
)

skill_delete = Operation(
    name="skill.delete",
    maturity="experimental",
    input_model=SkillDeleteInput,
    output_model=SkillDeleteOutput,
    handler=handle_skill_delete,
    # A repeat of a delete that landed deletes nothing more: it checks the removal.
    idempotent=True,
    required_role=Role.ADMIN,
    # The handler writes the op's one audit row, strictly and before the delete. The
    # transport's row is written after the handler and is fail-open.
    audit=False,
)

skill_decide = Operation(
    name="skill.decide",
    maturity="experimental",
    input_model=SkillDecideInput,
    output_model=SkillDecideOutput,
    handler=handle_skill_decide,
    # A repeat of a decision that landed finds the skill in the state asked and writes
    # nothing.
    idempotent=True,
    required_role=Role.ADMIN,
    # The handler writes the op's one audit row, strictly and before the decision. The
    # transport's row is written after the handler and is fail-open.
    audit=False,
)

skill_usage = Operation(
    name="skill.usage",
    maturity="experimental",
    input_model=SkillUsageInput,
    output_model=SkillUsageOutput,
    handler=handle_skill_usage,
    idempotent=True,
    required_role=Role.VIEWER,
    audit=False,
)

OPERATIONS: list[Operation] = [
    skill_check,
    skill_list,
    skill_get,
    skill_save,
    skill_fork,
    skill_delete,
    skill_decide,
    skill_usage,
]
