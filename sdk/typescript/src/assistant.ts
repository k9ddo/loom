/**
 * The Loom assistant, asked as the client's token: `stream` yields an answer as it is
 * written (`loom.assistant.ask`, the op, returns one whole). It sends
 * `POST /v1/assistant/chat/completions`;
 * the server checks each citation the answer writes against Loom, as the caller, when
 * the answer ends. An answer that began is never resent: asking again is a new answer,
 * with its own spend.
 *
 *     for await (const event of loom.assistant.stream({ namespace, question })) {
 *       if (event.type === "text") process.stdout.write(event.text);
 *       else console.log(event.answer.citations.filter((c) => c.verified));
 *     }
 */

import {
  BackendUnavailable,
  classed,
  errorFromResponse,
  LoomError,
  NETWORK_ERROR_CODE,
  TimeoutError,
} from "./errors.js";
import { type SessionCapture, SessionProtectionUnavailable } from "./session-protection.js";
import type { Transport } from "./transport.js";

export const ASSISTANT_ROUTE = "/v1/assistant/chat/completions";
/** How long one read of an answer waits by default: the answer is silent while one tool
 * call runs, and Node's fetch cuts a body read that waits longer than this anyway. */
export const DEFAULT_READ_TIMEOUT_MS = 300_000;

/** One citation the answer wrote, whether Loom verified it, and why not. A verified
 *  citation also carries what the item of the read it matched holds; each such field is
 *  empty where the read carried none, and from an older server. */
export interface AssistantCitation {
  kind: "memory" | "doc" | "help" | "code" | "sql" | string;
  text: string;
  verified: boolean;
  reason: string;
  /** The memory key, document source, documentation page or code path it names ('' for sql). */
  ref: string;
  /** A verified help citation's section anchor on its page; '' otherwise. */
  anchor: string;
  /** The cited item's title. */
  title: string;
  /** The item's https link at its source. */
  link: string;
  /** The date to show, ISO UTC: the modified date, else the created one. */
  date: string;
  /** Which date `date` is: `created`, `modified`, or '' for none. */
  dateKind: "created" | "modified" | "";
  /** When the item last changed at its source, ISO UTC. */
  modifiedAt: string;
  /** When the item was created at its source, ISO UTC. */
  createdAt: string;
  /** When its source last confirmed the copy current, ISO UTC. */
  syncedAt: string;
  /** The item's lifecycle status, such as `current` or `archived`. */
  status: string;
  /** How far readers may rely on the item's source, as graded. */
  authority: string;
  /** True when the read covered the cited item completely. */
  complete: boolean;
  /** Where the cited passage sits in its item (its locator); null for none. */
  origin: Record<string, unknown> | null;
  /** The namespace the read found the item in. */
  namespace: string;
  /** The name of the source that wrote the item, and its kind. */
  source: string;
  sourceKind: string;
  /** The item's tags, at most 20. */
  tags: string[];
  /** The passage of the cited item that a provider citation points at, else the start of its text, at most 200 characters. */
  snippet: string;
  /** For sql: the digest of the statement the read ran. */
  sqlDigest: string;
}

/** How far an answer rests on what Loom holds: `supported`, `unsupported`, `unchecked` or
 *  `none`, as docs/architecture/assistant.md#support defines them; a value this SDK does
 *  not know, or none from an older server, reads as `unchecked`. */
export type AssistantSupport = "supported" | "unsupported" | "unchecked" | "none";

/** One tool call the answer made, as its ledger row shows it: the op, a line saying what it
 *  did (such as "Couldn't search memories" when the call failed or was refused), and whether
 *  it succeeded. */
export interface AssistantStep {
  op: string;
  text: string;
  ok: boolean;
}

/** The whole answer; `runId` is the `run_id` of its ledger rows. */
export interface AssistantAnswer {
  text: string;
  runId: string;
  model: string;
  citations: AssistantCitation[];
  support: AssistantSupport;
  promptTokens: number;
  completionTokens: number;
  /** Op and LOOM_* names the answer wrote that the server neither serves nor documents. */
  unknownNames: string[];
  /** What it read, oldest first: sent on a streamed answer by a server that has them; [] too
   *  when the server could not read the run (a run that made no call has none either). */
  steps: AssistantStep[];
  /** The run held more ledger rows than one read takes (200), so `steps` is a part of it. */
  stepsCut: boolean;
  /** What its searches covered, one entry per distinct set of filters, such as "all sources"
   *  or "team-wiki (kind wiki; created since 2026-01-01)"; [] from an older server. */
  searched: string[];
  /** The union of its searches' coverage blocks (`complete`, `legs`, `sources`, `summary` and
   *  the rest); null when it made no search that reports one, and from an older server. */
  coverage: Record<string, unknown> | null;
}

export type AssistantEvent = { type: "text"; text: string } | { type: "answer"; answer: AssistantAnswer };

export interface AssistantTurn {
  role: "user" | "assistant";
  content: string;
}

export interface AskInput {
  /** The namespace the answer reads; the token's default namespace when absent. */
  namespace?: string;
  question: string;
  /** The earlier turns, oldest first. */
  history?: AssistantTurn[];
  signal?: AbortSignal;
  /** How long the request, and then each read, waits for data (`DEFAULT_READ_TIMEOUT_MS`). */
  readTimeoutMs?: number;
  /** Contributing conversations retained for an automatic invocation. */
  capture?: SessionCapture;
}

/** The methods bound to a transport; `LoomClient` merges them into `loom.assistant`. */
export interface AssistantChat {
  /** Each piece of the answer's text as it is written, then the answer. A refusal, or a failure after the answer began, throws its typed error. */
  stream(input: AskInput): AsyncGenerator<AssistantEvent, void, undefined>;
}

export function assistantChat(transport: Transport): AssistantChat {
  async function* stream(input: AskInput): AsyncGenerator<AssistantEvent, void, undefined> {
    const body = { stream: true, messages: [...(input.history ?? []), { role: "user", content: input.question }] };
    const headers: Record<string, string> = input.namespace ? { "X-Loom-Namespace": input.namespace } : {};
    // One signal for the request: the caller's abort, or no data for `ms`.
    const ms = input.readTimeoutMs ?? DEFAULT_READ_TIMEOUT_MS;
    const cut = new AbortController();
    let idle = false;
    let timer: ReturnType<typeof setTimeout> | undefined;
    // Armed while the request or a read waits; held while the caller handles an event.
    const pause = () => clearTimeout(timer);
    const touch = () => {
      pause();
      timer = setTimeout(() => {
        idle = true;
        cut.abort();
      }, ms);
    };
    const onAbort = () => cut.abort();
    input.signal?.addEventListener("abort", onAbort, { once: true });
    if (input.signal?.aborted) cut.abort();
    let requestId = "";
    // An abort the idle timer made is a timeout, not the caller's.
    const timedOut = (e: unknown) =>
      idle
        ? classed(
            new TimeoutError(`${ASSISTANT_ROUTE}: no data within ${ms} ms`, {
              op: ASSISTANT_ROUTE,
              cause: e,
              requestId,
            }),
            "dependency",
            false,
          )
        : e;
    try {
      touch();
      let res: Response;
      try {
        res = await transport.stream(ASSISTANT_ROUTE, body, { headers, signal: cut.signal, capture: input.capture });
      } catch (e) {
        throw timedOut(e);
      }
      requestId = res.headers.get("X-Request-Id") ?? "";
      const answer: AssistantAnswer = {
        text: "",
        runId: "",
        model: "",
        citations: [],
        support: "unchecked",
        promptTokens: 0,
        completionTokens: 0,
        unknownNames: [],
        steps: [],
        stepsCut: false,
        searched: [],
        coverage: null,
      };
      let complete = false;
      try {
        for await (const data of events(res, transport.baseUrl, requestId, cut.signal, touch)) {
          if (data === "[DONE]") {
            complete = true;
            continue;
          }
          if (complete) continue;
          const event = parse(data);
          if (!event) continue;
          if (isObject(event.error)) {
            const error = event.error;
            // A build that sent no status: the answer failed upstream, as a 503.
            throw errorFromResponse(ASSISTANT_ROUTE, count(error.status) || 503, { detail: error }, requestId);
          }
          const text = fold(event, answer);
          if (text) {
            pause();
            yield { type: "text", text };
            touch();
          }
        }
      } catch (e) {
        throw timedOut(e);
      }
      if (!answer.runId)
        throw new LoomError(`${ASSISTANT_ROUTE}: the stream ended before the answer began`, { requestId });
      if (!complete) throw new LoomError(`${ASSISTANT_ROUTE}: the stream ended before completion`, { requestId });
      pause();
      yield { type: "answer", answer };
    } finally {
      clearTimeout(timer);
      input.signal?.removeEventListener("abort", onAbort);
    }
  }

  return { stream };
}

/** Each server-sent event's `data`, as the body arrives. */
async function* events(
  res: Response,
  baseUrl: string,
  requestId: string,
  signal: AbortSignal | undefined,
  touch: () => void,
): AsyncGenerator<string> {
  const reader = res.body?.getReader();
  if (!reader) return;
  const decoder = new TextDecoder();
  let buffered = "";
  let skipLF = false;
  let fields: string[] = [];
  try {
    for (;;) {
      let chunk: ReadableStreamReadResult<Uint8Array>;
      try {
        chunk = await reader.read();
        touch();
      } catch (e) {
        if (e instanceof SessionProtectionUnavailable) throw e;
        if (signal?.aborted) {
          const aborted = new LoomError(`${ASSISTANT_ROUTE}: aborted by caller`, {
            op: ASSISTANT_ROUTE,
            cause: e,
            requestId,
          });
          throw classed(aborted, "input", false);
        }
        const cut = new BackendUnavailable(`${ASSISTANT_ROUTE}: response from ${baseUrl} cut off`, {
          op: ASSISTANT_ROUTE,
          cause: e,
          requestId,
          code: NETWORK_ERROR_CODE,
        });
        throw classed(cut, "dependency", false);
      }
      for (const character of decoder.decode(chunk.value, { stream: !chunk.done })) {
        if (skipLF) {
          skipLF = false;
          if (character === "\n") continue;
        }
        if (character !== "\r" && character !== "\n") {
          buffered += character;
          continue;
        }
        skipLF = character === "\r";
        const line = buffered;
        buffered = "";
        if (!line) {
          if (fields.length) yield fields.join("\n");
          fields = [];
        } else if (line === "data") fields.push("");
        else if (line.startsWith("data:")) {
          const value = line.slice(5);
          fields.push(value.startsWith(" ") ? value.slice(1) : value);
        }
      }
      if (chunk.done) return;
    }
  } finally {
    // A caller that stops reading closes the answer: the server stops it too.
    await reader.cancel().catch(() => undefined);
    reader.releaseLock();
  }
}

function parse(data: string): Record<string, unknown> | undefined {
  try {
    const value: unknown = JSON.parse(data);
    return isObject(value) ? value : undefined;
  } catch {
    return undefined;
  }
}

/** A count the server sent, or 0 when it is not one. */
function count(v: unknown): number {
  const n = Math.trunc(Number(v ?? 0));
  return Number.isFinite(n) ? n : 0;
}

function isObject(v: unknown): v is Record<string, unknown> {
  return typeof v === "object" && v !== null && !Array.isArray(v);
}

const SUPPORTS: readonly string[] = ["supported", "unsupported", "unchecked", "none"];

/** The support the server sent; a value this SDK does not know, or none, reads as unchecked. */
function supportOf(v: unknown): AssistantSupport {
  return typeof v === "string" && SUPPORTS.includes(v) ? (v as AssistantSupport) : "unchecked";
}

/** One citation as the server sent it; a field an older server leaves out reads as empty. */
function citationOf(c: Record<string, unknown>): AssistantCitation {
  const text = (v: unknown) => String(v ?? "");
  return {
    kind: text(c.kind),
    text: text(c.text),
    verified: c.verified === true,
    reason: text(c.reason),
    ref: text(c.ref),
    anchor: text(c.anchor),
    title: text(c.title),
    link: text(c.link),
    date: text(c.date),
    dateKind: c.date_kind === "created" || c.date_kind === "modified" ? c.date_kind : "",
    modifiedAt: text(c.modified_at),
    createdAt: text(c.created_at),
    syncedAt: text(c.synced_at),
    status: text(c.status),
    authority: text(c.authority),
    complete: c.complete === true,
    origin: isObject(c.origin) ? c.origin : null,
    namespace: text(c.namespace),
    source: text(c.source),
    sourceKind: text(c.source_kind),
    tags: Array.isArray(c.tags) ? c.tags.map(String) : [],
    snippet: text(c.snippet),
    sqlDigest: text(c.sql_digest),
  };
}

/** Fold one chunk into `answer`; the text it adds. Any other `loom.*` event, such as one a
 *  newer server sends, adds nothing and changes nothing. */
function fold(event: Record<string, unknown>, answer: AssistantAnswer): string {
  if (event.object === "loom.citations") {
    answer.citations = (Array.isArray(event.citations) ? event.citations : []).filter(isObject).map(citationOf);
    answer.support = supportOf(event.support);
    answer.unknownNames = (Array.isArray(event.unknown_names) ? event.unknown_names : []).map(String);
    answer.steps = (Array.isArray(event.steps) ? event.steps : []).filter(isObject).map((s) => ({
      op: String(s.op ?? ""),
      text: String(s.text ?? ""),
      ok: s.ok === true,
    }));
    answer.stepsCut = event.steps_cut === true;
    answer.searched = (Array.isArray(event.searched) ? event.searched : []).filter(
      (s): s is string => typeof s === "string",
    );
    answer.coverage = isObject(event.coverage) ? event.coverage : null;
    return "";
  }
  // The steps so far while the answer streams, which the answer carries; the end of its
  // text; or an event this SDK does not know.
  if (typeof event.object === "string" && event.object.startsWith("loom.")) return "";
  answer.runId ||= String(event.id ?? "");
  answer.model ||= String(event.model ?? "");
  if (isObject(event.usage)) {
    answer.promptTokens = count(event.usage.prompt_tokens);
    answer.completionTokens = count(event.usage.completion_tokens);
  }
  let text = "";
  for (const choice of Array.isArray(event.choices) ? event.choices : []) {
    const delta = isObject(choice) ? choice.delta : undefined;
    if (isObject(delta) && typeof delta.content === "string") text += delta.content;
  }
  answer.text += text;
  return text;
}
