import type { ClocksView } from "../api/catalog";
import { clockLines, type Worded } from "../lib/catalogCard";
import { ListTime, TipTarget } from "./ui";

/** A code's words: the word, with what it means in a tip when this build has words for it. */
export function Word({ worded }: { worded: Worded }) {
  return worded.title ? <TipTarget tip={worded.title}>{worded.word}</TipTarget> : <span>{worded.word}</span>;
}

/** A card's clocks, one line each in their fixed order: the state, when its evidence was
 *  last seen and the lag the state is judged against. A clock the answer leaves out has
 *  no line. The Catalogue's cards and a source's Overview show the same lines. */
export function CardClocks({ clocks }: { clocks: ClocksView | null }) {
  return (
    <>
      {clockLines(clocks).map((line) => (
        <div key={line.label}>
          {`${line.label}: `}
          <Word worded={line} />
          {line.applies && (
            <>
              {" · at "}
              {line.at ? <ListTime time={line.at} quiet /> : "—"}
            </>
          )}
          {line.within && ` · ${line.within}`}
        </div>
      ))}
    </>
  );
}
