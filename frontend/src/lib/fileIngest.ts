/**
 * A file into the knowledge plane from the dashboard: its bytes are uploaded as they are
 * and `knowledge.ingest` has the server's extractor parse them (the server converts a
 * transcript itself); the browser reads nothing of the file. Shared by the Library's add
 * dialog and a repository's.
 */

import {
  type IngestCancelResult,
  ingestKnowledge,
  type Identity,
  type KnowledgeFormat,
  type KnowledgeFormats,
  type KnowledgeIngestFields,
  type KnowledgeIngestStatus,
  knowledgeIngestStatus,
  uploadKnowledgeFile,
} from "../api";
import { absoluteTime } from "./format";
import { wait } from "./wait";

/** The states an ingest job ends in. */
const INGEST_DONE = new Set(["ready", "partial", "failed", "cancelled"]);

/** What the deployment will do with a picked file, before it is sent. */
export interface FileVerdict {
  /** The format it is read as; "" when it is refused or the server did not list its formats. */
  format: string;
  /** False when no configured extractor reads that format; null when the server did not say. */
  available: boolean | null;
  /** Why it will not be sent, in words a person can act on; "" when it can be. */
  refusal: string;
  /** Whether its name or media type names a listed format (false when the formats are not
   *  known, or a refusal came before the formats were looked at). */
  listed: boolean;
}

// The one extension of two parts, as the server reads it: a transcript's JSON.
const TRANSCRIPT_JSON = "transcript.json";

/** A file name's extension as the server reads it, lower case: `transcript.json` for a
 *  `.transcript.json` name, else its last part; "" for none. */
function extensionOf(name: string): string {
  if (name.toLowerCase().endsWith(`.${TRANSCRIPT_JSON}`)) return TRANSCRIPT_JSON;
  return name.includes(".") ? (name.split(".").pop() ?? "").toLowerCase() : "";
}

/** A document's title from its file's name: the name without its extension; "" for a
 *  `.transcript.json` file, which the server titles by the file's own `title`, else by its
 *  name. */
export function titleFromName(name: string): string {
  return extensionOf(name) === TRANSCRIPT_JSON ? "" : name.replace(/\.[^.]+$/, "");
}

// The formats a person's documents come in, as the Library names them, in the order it
// names them. A transcript is a recording's text, which the server reads itself.
const FILE_WORDS: ReadonlyArray<readonly [string, string]> = [
  ["pdf", "PDF"],
  ["docx", "Word"],
  ["pptx", "slide deck"],
  ["xlsx", "spreadsheet"],
  ["markdown", "Markdown"],
  ["text", "text"],
  ["html", "HTML"],
  ["csv", "CSV"],
  ["parquet", "Parquet"],
  ["sql", "SQL"],
  ["toml", "TOML"],
];
// The most formats a sentence names.
const FILE_WORDS_SAID = 6;

/** The kinds of document file this deployment reads, as a sentence names them ("PDF, Word,
 *  slide deck, spreadsheet, Markdown or text"), at most six; "" when it reads none of them,
 *  so only pasted text is added; null while that is not known (unread, a server that
 *  predates `knowledge.formats`, or a service that could not be asked and none that reads). */
export function fileKinds(formats: KnowledgeFormats | null): string | null {
  if (!formats) return null;
  const listed = FILE_WORDS.flatMap(([format, word]) => {
    const f = formats.formats.find((x) => x.format === format);
    return f ? [{ word, available: f.available }] : [];
  });
  const words = listed.filter((f) => f.available).map((f) => f.word);
  if (words.length === 0) return listed.some((f) => f.available === null) ? null : "";
  const said = words.slice(0, FILE_WORDS_SAID);
  return said.length > 1 ? `${said.slice(0, -1).join(", ")} or ${said.at(-1)}` : said[0];
}

/** The tags typed in a document form's tags field: comma-separated, blanks dropped. */
export function tagsFrom(text: string): string[] {
  return text
    .split(",")
    .map((t) => t.trim())
    .filter(Boolean);
}

/** The format the server reads `file` as (its extension, else its media type, else the
 *  default), as `knowledge.upload` names it, and whether it can be sent at all. */
export function fileVerdict(
  file: { name: string; type: string; size: number },
  formats: KnowledgeFormats | null,
): FileVerdict {
  const ext = extensionOf(file.name);
  if (!formats) return { format: "", available: null, refusal: "", listed: false };
  if (formats.refused_extensions.includes(ext))
    return {
      format: "",
      available: false,
      refusal: `.${ext} files are not read; save it as .${ext}x and pick that.`,
      listed: false,
    };
  // The upload refuses an empty body too.
  if (file.size === 0) return { format: "", available: false, refusal: `${file.name} is empty.`, listed: false };
  const media = file.type.split(";")[0].trim().toLowerCase();
  const named =
    formats.formats.find((f) => ext !== "" && f.extensions.includes(ext)) ??
    formats.formats.find((f) => media !== "" && f.media_types.includes(media));
  const entry: KnowledgeFormat | undefined = named ?? formats.formats.find((f) => f.format === formats.default_format);
  if (file.size > formats.max_upload_bytes)
    return {
      format: "",
      available: false,
      refusal:
        `${file.name} is ${mb(file.size)}; this deployment takes files up to ${mb(formats.max_upload_bytes)}.` +
        tooLargeAdvice(entry),
      listed: false,
    };
  if (!entry) return { format: "", available: null, refusal: "", listed: false }; // a listing without its default format
  // Unknown (null) is no refusal: the extractor could not be asked just now, and an
  // ingest sent waits for it.
  return {
    format: entry.format,
    available: entry.available,
    refusal: entry.available === false ? `This deployment cannot read ${entry.format} files.` : "",
    listed: !!named,
  };
}

// The formats the server transcribes rather than extracts.
const MEDIA_FORMATS: ReadonlySet<string> = new Set(["audio", "video"]);

/** What a person can do with a file of `entry`'s format over the upload cap: a video's
 *  audio alone is a fraction of its size, and a recording source reads a long recording of
 *  either kind; "" for a document. */
function tooLargeAdvice(entry: KnowledgeFormat | undefined): string {
  if (!entry || !isMediaJob(entry)) return "";
  return entry.format === "video"
    ? " Export the audio only (an audio file is a fraction of the video's size), or read long recordings from a recording source."
    : " Read long recordings from a recording source.";
}

function mb(bytes: number): string {
  return `${(bytes / 1024 / 1024).toFixed(1)} MB`;
}

/** Whether a job ended because a required regression suite holds its text. Nothing is
 *  wrong with the file: once results are recorded for the hash, the same file is stored. */
export function heldBySuite(status: Pick<KnowledgeIngestStatus, "state" | "error_code">): boolean {
  return status.state === "failed" && status.error_code === "checks_required";
}

/** Whether a Stop (`knowledge.ingest_cancel`) found the job published: ended ready or
 *  partial, or pending and not cancelled, which the server answers only for a published
 *  transcript whose job waits to write its turns. */
export function stopFoundPublished(r: IngestCancelResult): boolean {
  return r.found && !r.cancelled && (r.state === "ready" || r.state === "partial" || r.state === "pending");
}

/** What a machine transcript does not carry (the server's `coverage.lost` of an audio or
 *  video job), in words: one entry for each of the server's `MEDIA_LOST`
 *  (tests/unit/test_dashboard_media_codes.py). */
export const LOST_LABEL: Readonly<Record<string, string>> = {
  visual: "the video's picture (audio only)",
  speakers: "speakers",
  word_times: "word times",
  word_confidence: "word confidence",
};

/** `lost` in words, joined by ", "; a value with no words reads as sent. */
export function lostLabels(lost: readonly string[]): string {
  return lost.map((l) => LOST_LABEL[l] ?? l).join(", ");
}

/** The codes of an audio or video job that waits: pending until `next_attempt_at`, none an
 *  end, so a dialog goes on following the job. The server's `media.Waits`
 *  (tests/unit/test_dashboard_media_codes.py). */
export const WAIT_CODES: ReadonlySet<string> = new Set([
  "over_quota",
  "over_budget",
  "quota_unread",
  "extractor_unavailable",
  "extractor_busy",
  "optout_unreadable",
]);

/** Whether a job's file, or a picked file's verdict, is audio or video, which the server
 *  transcribes. */
export function isMediaJob(status: Pick<KnowledgeIngestStatus, "format">): boolean {
  return MEDIA_FORMATS.has(status.format);
}

/** A transcribed job's end in words: "transcribed", and what the transcript does not carry.
 *  A transcript is partial for that alone, such as a video's picture: the recording was
 *  read whole. */
export function transcribedLine(status: Pick<KnowledgeIngestStatus, "coverage">): string {
  const lost = status.coverage?.lost ?? [];
  return lost.length > 0 ? `transcribed; not in the transcript: ${lostLabels(lost)}` : "transcribed";
}

/** One line on where a job is, for a person watching it. */
export function ingestStep(
  status: Pick<
    KnowledgeIngestStatus,
    | "state"
    | "stage"
    | "revision"
    | "chunks"
    | "error_code"
    | "error_message"
    | "format"
    | "coverage"
    | "next_attempt_at"
  >,
): string {
  // The server's sentence names the address, the suite and the hash to record results for.
  if (heldBySuite(status)) return `Held by a required regression suite: ${status.error_message}`;
  switch (status.state) {
    case "pending":
      if (status.error_code === "turn_map_retrying") return "Published; writing its turns again soon…";
      if (status.error_code === "retrying") return "Waiting to try again…";
      // The server's message says what the job waits for.
      if (WAIT_CODES.has(status.error_code)) {
        const until = status.next_attempt_at ? ` until ${absoluteTime(status.next_attempt_at)}` : "";
        return `Waiting (${status.error_code}): ${status.error_message}${until}`;
      }
      return status.stage === "transcribe" ? "Queued for transcription…" : "Queued…";
    case "processing":
      if (status.stage === "transcribe") return "Transcribing…";
      return status.stage === "embed" ? "Embedding…" : status.stage === "publish" ? "Publishing…" : "Extracting…";
    case "ready":
    case "partial": {
      if (isMediaJob(status))
        return `Ready: revision ${status.revision}, ${chunks(status.chunks)}, ${transcribedLine(status)}`;
      if (status.state === "ready") return `Ready: revision ${status.revision}, ${chunks(status.chunks)}`;
      return `Published part of it: revision ${status.revision}, ${chunks(status.chunks)}`;
    }
    case "cancelled":
      return "Cancelled";
    case "failed":
      return `Failed${status.error_code ? ` (${status.error_code})` : ""}: ${status.error_message || "the extraction did not publish"}`;
    default:
      return "No such job";
  }
}

function chunks(n: number): string {
  return `${n} chunk${n === 1 ? "" : "s"}`;
}

// Between two polls of a job.
const POLL_MS = 1000;
// Between two polls of a job in its transcribe stage: one call can take hours.
const TRANSCRIBE_POLL_MS = 5000;
// Polls in a row that may fail before the page stops following a queued job.
const POLL_MISSES = 3;

/** A queued job the page could no longer follow: it goes on on the server, so a dialog
 *  says so rather than offering to send the file again. */
export class FollowLost extends Error {
  constructor(
    readonly ingestionId: string,
    cause: unknown,
  ) {
    super(`lost track of ingestion ${ingestionId}`, { cause });
    this.name = "FollowLost";
  }
}

/** The pause between polls; tests replace it to follow a job without waiting. */
export const ingestClock = {
  sleep: wait,
};

/** Where a file is: its bytes on their way (cancellable: nothing is queued yet), the
 *  ingest call (held: it may queue the job), or its job being followed. */
export type IngestPhase = "upload" | "queue" | "follow";

/**
 * Upload `file`, ingest it and follow the job until it ends, calling `onStep` with each
 * line to show and the phase it is in, and `onQueued` with the job's id and the fields
 * the server ignored once it is queued. Answers the job's last status. `signal` stops the upload (which it alone
 * bounds, so a large file is not cut off) and the following; each poll keeps the default
 * request bound. The job itself goes on on the server.
 */
export async function ingestFile(
  id: Pick<Identity, "org" | "namespace">,
  file: File,
  fields: KnowledgeIngestFields,
  onStep: (line: string, phase: IngestPhase) => void,
  opts: {
    signal?: AbortSignal;
    /** `ignored` names the fields the ingest call's answer says the server did not read.
     *  A throw ends the call with that error, before the job is polled. */
    onQueued?: (ingestionId: string, ignored: string[]) => void;
    /** Wraps the upload and the ingest call, to send each again when the server allows. */
    retry?: <T>(step: () => Promise<T>) => Promise<T>;
    /** Wraps each poll of the job, to wait out a refusal the server lets pass soon. */
    poll?: <T>(step: () => Promise<T>) => Promise<T>;
  } = {},
): Promise<KnowledgeIngestStatus> {
  const { signal } = opts;
  const retry = opts.retry ?? ((step) => step());
  onStep("Uploading…", "upload");
  const up = await retry(() => uploadKnowledgeFile(id, file, signal));
  signal?.throwIfAborted(); // cancelled while the bytes went: nothing is queued
  onStep("Queuing…", "queue");
  const job = await retry(() => ingestKnowledge(id, { ...fields, upload_id: up.upload_id }));
  opts.onQueued?.(job.ingestion_id, job.ignored_args ?? []);
  return followIngestion(id, job.ingestion_id, onStep, { signal, poll: opts.poll });
}

/** Follow a queued job until it ends, as `ingestFile` does once its job is queued: a job
 *  queued again (`knowledge.ingest_retry`) is followed the same way. */
export async function followIngestion(
  id: Pick<Identity, "org" | "namespace">,
  ingestionId: string,
  onStep: (line: string, phase: IngestPhase) => void,
  opts: { signal?: AbortSignal; poll?: <T>(step: () => Promise<T>) => Promise<T> } = {},
): Promise<KnowledgeIngestStatus> {
  const { signal } = opts;
  const poll = opts.poll ?? ((step) => step());
  let missed = 0;
  for (;;) {
    signal?.throwIfAborted();
    let status: KnowledgeIngestStatus;
    try {
      status = await poll(() => knowledgeIngestStatus(id, ingestionId));
      missed = 0;
    } catch (e) {
      // A poll that fails (a replica restarting, a rate limit, a dropped connection) is
      // tried again; the job is queued and goes on whatever the page hears of it.
      if (++missed >= POLL_MISSES) throw new FollowLost(ingestionId, e);
      await ingestClock.sleep(POLL_MS, signal);
      continue;
    }
    signal?.throwIfAborted();
    onStep(ingestStep(status), "follow");
    if (!status.found || INGEST_DONE.has(status.state)) return status;
    await ingestClock.sleep(status.stage === "transcribe" ? TRANSCRIBE_POLL_MS : POLL_MS, signal);
  }
}
