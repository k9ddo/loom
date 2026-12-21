import { Suspense, forwardRef, lazy, useEffect, useRef, useState, type ComponentPropsWithoutRef } from "react";
import { Badge } from "@clickhouse/click-ui/Badge";
import { Icon } from "@clickhouse/click-ui/Icon";
import { Popover } from "@clickhouse/click-ui/Popover";
import { markNamespaceSeen } from "../api";
import type { PickerDialogOpen } from "./NamespacePickerList";
import { invalidateShared } from "../lib/sharedReads";
import { savePick, useStore } from "../lib/state";
import { WILDCARD_NAMESPACE } from "../lib/namespace";
import { Loading } from "./ui/Loading";
import { PopoverTrigger } from "./ui/Menu";
import { useClamped } from "./ui/useClamped";
import { Tip } from "./ui/Tooltip";
// The open panel (search, list, footer) is drawn only once the picker opens: its code loads
// on idle after first paint, or at that first open.
const loadList = () => import("./NamespacePickerList");
const NamespacePickerList = lazy(() => loadList().then((m) => ({ default: m.NamespacePickerList })));
// The footer's dialogs live in the panel's module, so the shell carries none of their code.
const PickerDialog = lazy(() => loadList().then((m) => ({ default: m.PickerDialog })));

/**
 * Namespace picker — searchable, sectioned, click-to-open. A flat hover-dropdown works for
 * ~3 namespaces and is unusable past ~20: the open panel (`NamespacePickerList`) sections
 * and groups them. With auth off it lists the single user's namespaces the same way, and a
 * pick stays in this browser (`setSavedNamespace`).
 */
export function NamespacePicker() {
  const whoami = useStore((s) => s.whoami);
  const identity = useStore((s) => s.identity);
  const setIdentity = useStore((s) => s.setIdentity);
  const pickerRequested = useStore((s) => s.namespacePickerOpen);
  const openNamespacePicker = useStore((s) => s.openNamespacePicker);
  const stored = useStore((s) => s.myNamespaces);
  const [open, setOpen] = useState(false);
  const [dialog, setDialog] = useState<PickerDialogOpen | null>(null);
  const inputRef = useRef<HTMLInputElement | null>(null);
  const triggerRef = useRef<HTMLButtonElement | null>(null);

  // The panel's code loads on idle after first paint, so the first open draws it at once.
  useEffect(() => {
    const go = () =>
      void loadList().catch(() => {
        /* the open's Suspense boundary surfaces a failed chunk */
      });
    // lib.dom declares it, but Safari and jsdom still lack it.
    if (typeof window.requestIdleCallback === "function") {
      const idle = window.requestIdleCallback(go, { timeout: 1500 });
      return () => window.cancelIdleCallback(idle);
    }
    const timer = setTimeout(go, 400);
    return () => clearTimeout(timer);
  }, []);

  // The no-namespace landing asks for the picker through the store.
  useEffect(() => {
    if (!pickerRequested) return;
    setOpen(true);
    openNamespacePicker(false);
  }, [pickerRequested, openNamespacePicker]);

  const current = identity?.namespace || "—";
  const isCode = stored?.find((r) => r.namespace === current)?.kind === "code";
  // `*` is an access wildcard, never a namespace to switch into.
  const allowed = (whoami?.namespaces || []).filter((ns) => ns !== WILDCARD_NAMESPACE);
  if (!whoami || (allowed.length === 0 && !stored)) return null;

  const onPick = (ns: string) => {
    if (!identity) return;
    // Picking a namespace takes it up: one not in the caller's sessions is badged until it
    // is picked here once. A namespace a token inherits is its creator's to take up, so a
    // pick marks nothing for it. Read the store now, not this render's copy, so a list
    // read that landed since is kept.
    const { myNamespaces, setMyNamespaces } = useStore.getState();
    const picked = myNamespaces?.find((r) => r.namespace === ns);
    const takesUp = picked?.in_sessions === false && !picked.inherited;
    if (myNamespaces && picked && (picked.is_new || takesUp)) {
      const taken = { ...picked, is_new: false, ...(takesUp ? { in_sessions: true } : {}) };
      setMyNamespaces(myNamespaces.map((r) => (r === picked ? taken : r)));
      markNamespaceSeen(identity.org, ns)
        .then(() => invalidateShared("mine:"))
        // A visit that was not recorded took nothing up: the row this pick wrote says what it
        // said before. A row written since holds a newer answer and stays.
        .catch(() => {
          const now = useStore.getState();
          if (now.myNamespaces?.includes(taken)) {
            now.setMyNamespaces(now.myNamespaces.map((r) => (r === taken ? picked : r)));
          }
        });
    }
    // An org namespace no row of the person's names opens as a link through the reach does.
    const { orgNamespaces, addReachedNamespace } = useStore.getState();
    const orgRow = orgNamespaces.find((r) => r.namespace === ns);
    if (orgRow && !picked) addReachedNamespace(orgRow);
    setIdentity({ ...identity, namespace: ns });
    savePick(ns);
    setOpen(false);
  };

  return (
    <Popover open={open} onOpenChange={setOpen}>
      <PopoverTrigger>
        <NamespaceTrigger ref={triggerRef} name={current} isCode={isCode} panelOpen={open} />
      </PopoverTrigger>
      <Popover.Content
        align="start"
        aria-label="Namespaces"
        // The search field takes the focus on open, at once: a timer would pull it back from
        // a row someone already arrowed to.
        onOpenAutoFocus={(e) => {
          e.preventDefault();
          inputRef.current?.focus();
        }}
        onCloseAutoFocus={(e) => {
          e.preventDefault();
          triggerRef.current?.focus();
        }}
        // 512 px: the list keeps its room beside the footer's five rows.
        className="w-[360px] max-w-[calc(100vw-16px)] max-h-[512px] flex flex-col gap-2"
      >
        <Suspense fallback={<Loading label="Loading namespaces" />}>
          <NamespacePickerList
            inputRef={inputRef}
            triggerRef={triggerRef}
            onPick={onPick}
            onClose={() => setOpen(false)}
            onCreate={() => {
              setOpen(false);
              setDialog({ create: true });
            }}
            onInvite={(ns, kind) => {
              setOpen(false);
              setDialog({ invite: ns, kind });
            }}
          />
        </Suspense>
      </Popover.Content>
      {dialog && (
        <Suspense fallback={null}>
          <PickerDialog dialog={dialog} onClose={() => setDialog(null)} triggerRef={triggerRef} />
        </Suspense>
      )}
    </Popover>
  );
}

// The word is shown from xl: narrower, the header search and the picker share the row and
// the word would leave the name no width. The trigger is named by its aria-label and hides it.
const NS_LABEL = "sr-only xl:not-sr-only text-text-muted";

/** The picker's button. A cut name is whole in a tooltip on hover and focus, shut while the
 *  panel is open. Inside the popover's trigger, so the popover's `data-state` wins. */
const NamespaceTrigger = forwardRef<
  HTMLButtonElement,
  ComponentPropsWithoutRef<"button"> & { name: string; isCode: boolean; panelOpen: boolean }
>(function NamespaceTrigger({ name, isCode, panelOpen, ...rest }, ref) {
  const [nameEl, setNameEl] = useState<HTMLElement | null>(null);
  const cut = useClamped(nameEl, name);
  return (
    // The tooltip only repeats the name the label already says.
    <Tip content={name} disabled={!cut || panelOpen} describes={false}>
      <button
        ref={ref}
        type="button"
        className="workspace-namespace inline-flex items-center gap-1.5 max-w-full min-w-0 h-8 px-2 sm:px-3 rounded-sm hover:bg-surface-2 transition-colors text-sm text-text"
        aria-label={`Namespace: ${name}${isCode ? ", repository" : ""}`}
        {...rest}
      >
        {isCode ? (
          <Icon name="code" size="sm" aria-hidden="true" />
        ) : (
          <>
            <Icon name="cards" size="sm" aria-hidden="true" className="shrink-0 max-[359px]:hidden xl:hidden" />
            <span className={NS_LABEL} aria-hidden="true">
              Namespace
            </span>
          </>
        )}
        <span ref={setNameEl} className="font-medium truncate">
          {name}
        </span>
        {isCode && <Badge text="code" state="neutral" size="sm" aria-hidden="true" />}
        <Icon name="chevron-down" size="xs" aria-hidden="true" className="shrink-0" />
      </button>
    </Tip>
  );
});
