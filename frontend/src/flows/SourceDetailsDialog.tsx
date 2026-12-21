import { lazy, Suspense, useEffect, useId, useRef, useState, type ReactNode } from "react";
import { Button } from "@clickhouse/click-ui/Button";
import { inspectKnowledgeSource, listKnowledgeSources, updateKnowledgeSource } from "../api/knowledgeSources";
import type { LegalHold } from "../api/legalHolds";
import {
  EXCLUDE,
  excludeConfirm,
  excludeLabel,
  exclusionRefusal,
  hasExclusionList,
  LET_BACK_IN,
  letInConfirm,
  letInLabel,
  SIGN_IN_TO_EXCLUDE,
  waitingChannels,
  type KnowledgeSourceChannel,
  type KnowledgeSourceDetail,
  type PlaceNoun,
  type SourceCaller,
} from "../lib/knowledgeSources";
import { humanizeError } from "../lib/errorWords";
import { useAbortableEffect } from "../lib/hooks";
import { sendExclusion, type ExclusionAction } from "../lib/sourceExclusion";
import { useStore } from "../lib/state";
import { confirmAction } from "../components/ConfirmDialog";
import { BusyButton } from "../components/ui/BusyButton";
import { Modal, ModalFooter } from "../components/ui/Modal";
import { Alert, Loading, SectionHeading, Unavailable } from "../components/ui";
import { Access } from "./sourceDetail/Access";
import { Content } from "./sourceDetail/Content";
import { Contract } from "./sourceDetail/Contract";
import { Coverage } from "./sourceDetail/Coverage";
import { Jobs } from "./sourceDetail/Jobs";
import { Overview } from "./sourceDetail/Overview";
import { SECTION_ORDER, SECTION_TITLE, sectionShown, type SourceSection } from "./sourceDetail/sections";
import { detailView } from "./sourceDetail/view";

const ReadAgainDialog = lazy(() => import("./ReadAgainDialog").then((m) => ({ default: m.ReadAgainDialog })));
const SourcePrivacyDialog = lazy(() =>
  import("./SourcePrivacyDialog").then((m) => ({ default: m.SourcePrivacyDialog })),
);
const SourceCardDialog = lazy(() => import("./SourceCardDialog").then((m) => ({ default: m.SourceCardDialog })));

/** A button's key among the dialog's exclusion buttons: what it does and to which address. */
function buttonKey(action: ExclusionAction, uri: string): string {
  return `${action}:${uri}`;
}

/** One of the details' fixed sections, under its heading. */
function DetailSection({ section, children }: { section: SourceSection; children: ReactNode }) {
  const id = useId();
  return (
    <section aria-labelledby={id} className="space-y-2">
      <SectionHeading label={SECTION_TITLE[section]} level={3} id={id} />
      {children}
    </section>
  );
}

/** One document source as knowledge.source.inspect answers it, in fixed sections by role.
 *  Every reader of its place sees Overview (its settings, last sync and the documents it
 *  wrote) and Coverage (how much of it Loom has read); the place's administrator also sees
 *  Contract, Access (who reads its copies, its retention, and what it excludes), Content
 *  (the files a required regression suite holds, with the cases of their text) and Jobs.
 *  Access also shows to a caller who may change an assigned source's exclusion list (the
 *  subject that assigned it, a platform administrator). A section a caller does not see is
 *  not drawn. A source assigned to a worker subject shows who syncs it, what it reads and
 *  where its copies are stored. Where the source keeps an exclusion list, the
 *  administrator excludes a listed document, and whoever may change the list lets an
 *  excluded one back in: each change is confirmed, sent once, and moves the row in place
 *  without a second read. */
export function SourceDetailsDialog({
  org,
  namespace,
  name,
  noun,
  caller,
  holdFacts,
  onChanged,
  onShowDocuments,
  onClose,
  focusChannels = false,
  siblings = [],
}: {
  org: string;
  namespace: string;
  name: string;
  /** The names of the place's other sources, offered as the source's replacements. */
  siblings?: readonly string[];
  /** Opened from a row's "Read a channel again…": the Channels heading takes the focus. */
  focusChannels?: boolean;
  /** What the copy calls the place the source lives on. */
  noun: PlaceNoun;
  /** Who looks at the source: decides which sections show and which exclusion buttons
   *  carry a reason. */
  caller: SourceCaller;
  /** The list's read of the namespace's holds, for the badge's tooltip. */
  holdFacts?: ReadonlyMap<string, LegalHold>;
  /** The server took a change of the source: its exclusion list, its channels, its
   *  retention, its recording links or its card. */
  onChanged: () => void;
  /** Lists an assigned source's documents where the dialog was opened; absent where no
   *  list of them is on the page. */
  onShowDocuments?: (source: string) => void;
  onClose: () => void;
}) {
  const [detail, setDetail] = useState<KnowledgeSourceDetail | null>(null);
  const [error, setError] = useState<unknown>(null);
  // Bumped when Privacy and retention… changed the source, or channels were confirmed: the
  // details are read again.
  const [nonce, setNonce] = useState(0);
  const [privacyOpen, setPrivacyOpen] = useState(false);
  const [cardOpen, setCardOpen] = useState(false);
  // Open the rule: Privacy and retention… opens at that rule's Remove…; Open the setting
  // at a Slack source's opt-out reaction.
  const [privacyAt, setPrivacyAt] = useState<{ rule: string } | { setting: "optout_reaction" } | undefined>(undefined);
  useAbortableEffect(
    (signal, live) => {
      inspectKnowledgeSource({ org, namespace }, name, { signal })
        .then((d) => live() && setDetail(d))
        .catch((e) => live() && setError(e));
    },
    [org, namespace, name, nonce],
  );
  const expired = useStore((s) => s.sessionExpired);
  // The exclusion button whose call is in flight; every other one waits for it.
  const [pending, setPending] = useState<string | null>(null);
  // Whether the server took a change of the list since the details opened.
  const [written, setWritten] = useState(false);
  // Where the focus goes once the lists are drawn again after a change: an exclusion
  // button by its key, or the Excluded heading for null.
  const [focusTo, setFocusTo] = useState<{ key: string | null } | null>(null);
  const buttons = useRef(new Map<string, HTMLButtonElement>());
  const excludedId = useId();
  useEffect(() => {
    if (!focusTo) return;
    const button = focusTo.key ? buttons.current.get(focusTo.key) : undefined;
    (button ?? document.getElementById(excludedId))?.focus();
  }, [focusTo, excludedId]);
  // A Slack source's channels: the one Read again opened for, the one whose removal is
  // in flight, and where the focus goes once the reloaded list renders (a channel's row,
  // else the Channels heading).
  const [readAgain, setReadAgain] = useState<KnowledgeSourceChannel | null>(null);
  const [removing, setRemoving] = useState<string | null>(null);
  const [channelFocus, setChannelFocus] = useState<{ row: string | null } | null>(focusChannels ? { row: null } : null);
  const channelsId = useId();
  const channelRows = useRef(new Map<string, HTMLLIElement>());
  const channelRow = (id: string, el: HTMLLIElement | null) => {
    if (el) channelRows.current.set(id, el);
    else channelRows.current.delete(id);
  };
  useEffect(() => {
    if (!channelFocus || !detail) return;
    const row = channelFocus.row ? channelRows.current.get(channelFocus.row) : undefined;
    const target = row ?? document.getElementById(channelsId);
    if (!target) return;
    target.focus();
    setChannelFocus(null);
  }, [channelFocus, channelsId, detail]);
  // The channels as the list answers them now: one list call, in place. The list leaves out
  // the channels waiting for their notice, which neither change touches: the details keep
  // theirs.
  const reloadChannels = async (focus: string | null) => {
    try {
      const listed = await listKnowledgeSources({ org, namespace });
      const fresh = listed.sources.find((src) => src.name === name);
      if (fresh)
        setDetail((d) =>
          d ? { ...d, channels: [...(fresh.channels ?? []), ...waitingChannels(d)], items: fresh.items ?? d.items } : d,
        );
    } catch (e) {
      setError(e);
      return;
    }
    setChannelFocus({ row: focus });
    onChanged();
  };
  const removeChannel = async (c: KnowledgeSourceChannel) => {
    if (removing) return;
    setRemoving(c.id);
    try {
      await updateKnowledgeSource({ org, namespace }, name, { remove_items: [{ type: "channel", id: c.id }] });
    } catch (e) {
      setRemoving(null);
      setError(e);
      return;
    }
    await reloadChannels(null);
    setRemoving(null);
  };
  // "Show its documents" closed the dialog: the page that lists them takes the focus.
  const toLibrary = useRef(false);
  // Who reads the source and what the server shows this caller of it.
  const view = detail ? detailView(detail, noun) : null;
  // A mirrored source and a source worker's registration keep no exclusion list, and an
  // older server answers none: no exclusion control is drawn for any of them.
  const exclusions = detail && hasExclusionList(detail) ? detail.exclusions : undefined;
  // Whether this caller may change the exclusion list, and why its buttons send nothing;
  // null when they do. The subject that assigned a source and a platform admin change an
  // assigned source's list without administering the place.
  const refusal = detail ? exclusionRefusal(detail, caller, noun) : null;
  const changesExclusions = !!exclusions && refusal === null;
  const reason = detail ? (refusal ?? (expired ? SIGN_IN_TO_EXCLUDE : null)) : null;
  const openPrivacy = (at: typeof privacyAt) => {
    setPrivacyAt(at);
    setPrivacyOpen(true);
  };

  const change = async (action: ExclusionAction, uri: string, title: string) => {
    if (!detail || pending) return;
    const asked = action === "exclude" ? excludeConfirm(name, title) : letInConfirm(name, title);
    if (!(await confirmAction(asked))) return;
    setPending(buttonKey(action, uri));
    const done = await sendExclusion({ org, namespace }, name, { source_uri: uri, title }, action);
    setPending(null);
    if (!done) return;
    setWritten(true);
    // The lists are changed in place, as the server changed them: the dialog reads
    // nothing again. The focus goes to the row that followed, else to the heading.
    const rows = action === "exclude" ? detail.documents : (detail.exclusions ?? []);
    const next = rows[rows.findIndex((row) => row.source_uri === uri) + 1];
    setDetail((d) => {
      if (!d) return d;
      const listed = d.exclusions ?? [];
      if (action === "let-in") return { ...d, exclusions: listed.filter((e) => e.source_uri !== uri) };
      const doc = d.documents.find((x) => x.source_uri === uri);
      // The server keeps an entry it already holds for the address.
      const entry = { source_uri: uri, document_id: doc?.document_id || uri, title: doc?.title ?? "" };
      return {
        ...d,
        documents: d.documents.filter((x) => x.source_uri !== uri),
        exclusions: listed.some((e) => e.source_uri === uri) ? listed : [...listed, entry],
      };
    });
    setFocusTo({ key: next ? buttonKey(action, next.source_uri) : null });
    onChanged();
  };
  const changeButton = (action: ExclusionAction, uri: string, title: string) => {
    const key = buttonKey(action, uri);
    return (
      <Unavailable reason={reason}>
        <BusyButton
          ref={(el) => {
            if (el) buttons.current.set(key, el);
            else buttons.current.delete(key);
          }}
          type="secondary"
          htmlType="button"
          className="shrink-0"
          aria-label={action === "exclude" ? excludeLabel(title) : letInLabel(title)}
          busy={pending === key}
          disabled={pending !== null && pending !== key}
          onClick={() => void change(action, uri, title)}
        >
          {action === "exclude" ? EXCLUDE : LET_BACK_IN}
        </BusyButton>
      </Unavailable>
    );
  };

  return (
    <Modal
      open
      onOpenChange={(v) => !v && onClose()}
      title={name}
      className="w-full max-w-[640px]"
      onCloseAutoFocus={(event) => {
        if (!toLibrary.current) return;
        event.preventDefault();
        onShowDocuments?.(name);
      }}
    >
      {!!error && <Alert role="alert" state="danger" text={humanizeError(error, { read: true })} />}
      {!error && detail === null && <Loading label="Loading the source" />}
      {detail && view && (
        <div className="space-y-6">
          {SECTION_ORDER.filter((section) => sectionShown(section, caller, changesExclusions)).map((section) => (
            <DetailSection key={section} section={section}>
              {section === "overview" && (
                <Overview
                  org={org}
                  namespace={namespace}
                  detail={detail}
                  view={view}
                  excludeButton={
                    exclusions && caller.admin ? (uri, title) => changeButton("exclude", uri, title) : undefined
                  }
                  onEditCard={caller.admin ? () => setCardOpen(true) : undefined}
                  onShowDocuments={
                    onShowDocuments
                      ? () => {
                          toLibrary.current = true;
                          onClose();
                        }
                      : undefined
                  }
                />
              )}
              {section === "coverage" && (
                <Coverage
                  org={org}
                  namespace={namespace}
                  detail={detail}
                  caller={caller}
                  hidden={view.hidden}
                  onWaitingChanged={() => {
                    setNonce((n) => n + 1);
                    onChanged();
                  }}
                  channels={{
                    busy: removing,
                    expired,
                    headingId: channelsId,
                    rowRef: channelRow,
                    onReadAgain: setReadAgain,
                    onRemove: (c) => void removeChannel(c),
                  }}
                />
              )}
              {section === "contract" && <Contract />}
              {section === "access" && (
                <Access
                  org={org}
                  namespace={namespace}
                  caller={caller}
                  detail={detail}
                  exclusions={exclusions}
                  rule={view.rule}
                  holdFacts={holdFacts}
                  written={written}
                  excludedId={excludedId}
                  letInButton={(uri, title) => changeButton("let-in", uri, title)}
                  onEditPrivacy={() => openPrivacy(undefined)}
                  onOpenRule={(rule) => openPrivacy({ rule })}
                  onOpenOptout={() => openPrivacy({ setting: "optout_reaction" })}
                />
              )}
              {section === "content" && <Content org={org} namespace={namespace} detail={detail} />}
              {section === "jobs" && <Jobs />}
            </DetailSection>
          ))}
        </div>
      )}
      <ModalFooter>
        <Button type="secondary" htmlType="button" onClick={onClose}>
          Close
        </Button>
      </ModalFooter>
      {privacyOpen && detail && (
        <Suspense fallback={null}>
          <SourcePrivacyDialog
            org={org}
            namespace={namespace}
            source={detail}
            layer="confirm"
            openAt={privacyAt}
            onChanged={() => {
              setNonce((n) => n + 1);
              onChanged();
            }}
            onClose={() => setPrivacyOpen(false)}
          />
        </Suspense>
      )}
      {cardOpen && (
        <Suspense fallback={null}>
          <SourceCardDialog
            org={org}
            namespace={namespace}
            name={name}
            siblings={siblings}
            layer="confirm"
            onSaved={() => {
              setNonce((n) => n + 1);
              onChanged();
            }}
            onClose={() => setCardOpen(false)}
          />
        </Suspense>
      )}
      {readAgain && detail && (
        <Suspense fallback={null}>
          <ReadAgainDialog
            org={org}
            namespace={namespace}
            source={name}
            channel={readAgain}
            backfillDays={detail.backfill_days ?? 0}
            onDone={() => void reloadChannels(readAgain.id)}
            onClose={() => setReadAgain(null)}
          />
        </Suspense>
      )}
    </Modal>
  );
}
