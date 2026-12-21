/**
 * Settings → Structure → an entity type's entity kind editor: a stored spec fills the form,
 * a save registers the type with `entity` and nothing else changed, a 422 shows each
 * refusal at its field, and a refusal while the servers finish an upgrade shows one line
 * and keeps the form's values.
 */
import { cleanup, render, screen, waitFor } from "../test/rtl";
import userEvent from "@testing-library/user-event";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { EntitySpec, OntologyEntry } from "../api/structure";
import { ApiError } from "../lib/errors";
import { ROLLOUT_LINE } from "../lib/errorWords";
import { axeViolations } from "../test/axe";
import { EntityKindEditor, entitySummary } from "./EntityKindEditor";

const post = vi.hoisted(() => vi.fn());
vi.mock("../api", async (importOriginal) => ({ ...(await importOriginal<typeof import("../api")>()), post }));
vi.mock("../components/Toast", () => ({ toast: vi.fn(), toastError: vi.fn(), ToastViewport: () => null }));

const scope = { org: "acme", namespace: "team" };
const SPEC: EntitySpec = {
  key_pattern: "[a-z][a-z0-9-]{1,62}",
  names: ["title"],
  match_keys: [
    { name: "repo_url", contact: false },
    { name: "owner_email", contact: true },
  ],
  context: ["team"],
  identity_attributes: ["tier"],
  tie_rule: { context: "team", window_s: 0 },
  suggest_min_score: 0.8,
  person: true,
};

function term(entity: EntitySpec | null = null): OntologyEntry {
  return {
    kind: "entity_type",
    name: "service",
    status: "accepted",
    description: "A deployable service.",
    cardinality: "",
    created_by: "ana@acme.com",
    updated_at: "2026-11-02T10:00:00Z",
    usage_notes: "",
    code_refs: [],
    code_refs_declared: [],
    code_refs_hidden: 0,
    code_refs_unread: false,
    transitive: false,
    rejected: false,
    entity,
  };
}

afterEach(() => {
  cleanup();
  vi.clearAllMocks();
});

describe("EntityKindEditor", () => {
  it("fills the form from the stored spec and saves only the spec", async () => {
    post.mockResolvedValue({ registered: true });
    const onClose = vi.fn();
    const { container } = render(<EntityKindEditor scope={scope} term={term(SPEC)} onClose={onClose} />);
    expect(screen.getByRole("dialog", { name: "Edit entity kind: service" })).toBeInTheDocument();
    expect(screen.getByLabelText("Key pattern (RE2, matched in full)")).toHaveValue(SPEC.key_pattern);
    expect(screen.getByLabelText("Match key 2")).toHaveValue("owner_email");
    expect(screen.getByLabelText("Context attributes (comma-separated)")).toHaveValue("team");
    expect(await axeViolations(container)).toEqual([]);
    await userEvent.type(screen.getByLabelText("Identity attributes (comma-separated)"), ", region");
    await userEvent.click(screen.getByRole("button", { name: "Save" }));
    await waitFor(() => expect(onClose).toHaveBeenCalledWith(true));
    const [path, body] = post.mock.calls[0];
    expect(path).toBe("/v1/namespace.register_ontology");
    expect(body).toMatchObject({
      org: "acme",
      namespace: "team",
      kind: "entity_type",
      name: "service",
      description: "A deployable service.",
      status: "accepted",
      entity: { ...SPEC, identity_attributes: ["tier", "region"] },
    });
    expect(Object.keys(body)).not.toContain("usage_notes");
  });

  it("opens empty on a type without a spec and saves once a key pattern is written", async () => {
    post.mockResolvedValue({ registered: true });
    render(<EntityKindEditor scope={scope} term={term()} onClose={vi.fn()} />);
    expect(screen.getByRole("dialog", { name: "Add entity kind: service" })).toBeInTheDocument();
    const save = screen.getByRole("button", { name: "Save" });
    expect(save).toBeDisabled();
    await userEvent.type(screen.getByLabelText("Key pattern (RE2, matched in full)"), ".+");
    await userEvent.click(screen.getByRole("button", { name: "Add a match key" }));
    await userEvent.type(screen.getByLabelText("Match key 1"), "ticket");
    await userEvent.click(save);
    await waitFor(() => expect(post).toHaveBeenCalled());
    expect(post.mock.calls[0][1].entity).toMatchObject({
      key_pattern: ".+",
      match_keys: [{ name: "ticket", contact: false }],
      tie_rule: { context: null, window_s: 0 },
    });
  });

  it("shows each refusal of a 422 at its field", async () => {
    post.mockRejectedValue(
      new ApiError({
        status: 422,
        code: "VALIDATION_FAILED",
        message: "key_pattern is not a valid RE2 pattern",
        detail: {
          reason: "key_pattern_invalid",
          field: "entity.key_pattern",
          refusals: [
            {
              field: "entity.key_pattern",
              reason: "key_pattern_invalid",
              message: "key_pattern is not a valid RE2 pattern",
            },
            {
              field: "entity.match_keys[1]",
              reason: "contact_needs_person_kind",
              message: "a contact key is allowed only on a person kind",
            },
          ],
        },
      }),
    );
    const onClose = vi.fn();
    render(<EntityKindEditor scope={scope} term={term(SPEC)} onClose={onClose} />);
    await userEvent.click(screen.getByRole("button", { name: "Save" }));
    expect(await screen.findByText("key_pattern is not a valid RE2 pattern")).toBeInTheDocument();
    expect(screen.getByLabelText("Key pattern (RE2, matched in full)")).toHaveAttribute("aria-invalid", "true");
    expect(screen.getByRole("alert")).toHaveTextContent("a contact key is allowed only on a person kind");
    expect(onClose).not.toHaveBeenCalled();
  });

  it("keeps the form's values and sends nothing again when the servers are mid-upgrade", async () => {
    post.mockRejectedValue(
      new ApiError({
        status: 503,
        code: "OVERLOADED",
        message: "every live replica must run this release first",
        detail: { reason: "rollout_incomplete", retry_after_s: 30 },
      }),
    );
    render(<EntityKindEditor scope={scope} term={term()} onClose={vi.fn()} />);
    const pattern = screen.getByLabelText("Key pattern (RE2, matched in full)");
    await userEvent.type(pattern, "[[a-z]+");
    await userEvent.click(screen.getByRole("button", { name: "Save" }));
    expect(await screen.findByRole("alert")).toHaveTextContent(ROLLOUT_LINE);
    expect(pattern).toHaveValue("[a-z]+");
    expect(post).toHaveBeenCalledTimes(1);
  });

  it("summarises a spec by key pattern, match keys and context", () => {
    expect(entitySummary(SPEC)).toBe(
      "Key [a-z][a-z0-9-]{1,62} · match keys repo_url, owner_email (contact) · context team",
    );
    expect(entitySummary({ ...SPEC, match_keys: [], context: [] })).toBe("Key [a-z][a-z0-9-]{1,62}");
  });
});
