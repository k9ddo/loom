import type { SourceColumn } from "../lib/sourceColumns";
import { ListTime } from "./ui/ListTime";
import { TipTarget } from "./ui/TipTarget";

/** A source column's value in words, as `sourceColumns` and `rateWords` give it: `lead`,
 *  then the time it names as a list time, so one instant reads alike on every page, else
 *  `text`; underlined with its tooltip where `tip` is set. */
export function ColumnValue({ value }: { value: Pick<SourceColumn, "text" | "lead" | "time" | "tip"> }) {
  const { text, lead, time, tip } = value;
  const shown = time ? (
    <>
      {lead && `${lead} `}
      <ListTime time={time} quiet />
    </>
  ) : (
    text
  );
  return tip ? (
    <TipTarget tip={tip} underline>
      {shown}
    </TipTarget>
  ) : (
    <>{shown}</>
  );
}
