/**
 * A source's archive fields as the Edit card dialog holds them: the date's label is
 * "Archived on", the CLI's `--archived-on` in words; a sibling source not yet listed is
 * offered as a replacement, never the source itself; the values are the dialog's, and
 * each edit is handed back to it.
 */
import { useState } from "react";
import { cleanup, render, screen } from "../test/rtl";
import userEvent from "@testing-library/user-event";
import { afterEach, describe, expect, it, vi } from "vitest";
import { axeViolations } from "../test/axe";
import { SourceArchiveFields } from "./SourceArchiveFields";

function Held({
  date = "",
  typed = "",
  onTyped = vi.fn(),
}: {
  date?: string;
  typed?: string;
  onTyped?: (t: string) => void;
}) {
  const [held, setHeld] = useState({ date, typed });
  return (
    <SourceArchiveFields
      namespace="docs"
      name="old-wiki"
      siblings={["old-wiki", "new-wiki", "handbook"]}
      date={held.date}
      typed={held.typed}
      onDate={(d) => setHeld((h) => ({ ...h, date: d }))}
      onTyped={(t) => {
        setHeld((h) => ({ ...h, typed: t }));
        onTyped(t);
      }}
    />
  );
}

describe("SourceArchiveFields", () => {
  afterEach(() => cleanup());

  // Fails when the label changes from the words the search tooltip and the CLI use, or
  // when the held values are not what the fields show.
  it("shows the held archive under the label Archived on", async () => {
    const { container } = render(<Held date="2026-01-31" typed="docs/new-wiki" />);
    expect(screen.getByLabelText("Archived on")).toHaveValue("2026-01-31");
    expect(screen.getByLabelText("Preferred sources")).toHaveValue("docs/new-wiki");
    expect(await axeViolations(container)).toEqual([]);
  });

  // Fails when the source is offered as its own replacement, a listed sibling (served as
  // namespace/name) is offered again, or an added sibling is not handed to the dialog.
  it("offers the siblings not yet listed and hands each addition back", async () => {
    const onTyped = vi.fn();
    const user = userEvent.setup();
    render(<Held typed="docs/new-wiki" onTyped={onTyped} />);
    expect(screen.queryByRole("button", { name: "Add old-wiki" })).toBeNull();
    expect(screen.queryByRole("button", { name: "Add new-wiki" })).toBeNull();
    await user.click(screen.getByRole("button", { name: "Add handbook" }));
    expect(onTyped).toHaveBeenLastCalledWith("docs/new-wiki, handbook");
    expect(screen.queryByRole("button", { name: "Add handbook" })).toBeNull();
  });

  // Fails when a typed date is not handed to the dialog.
  it("hands a typed date back", async () => {
    const user = userEvent.setup();
    render(<Held />);
    await user.type(screen.getByLabelText("Archived on"), "2026-02-28");
    expect(screen.getByLabelText("Archived on")).toHaveValue("2026-02-28");
  });
});
