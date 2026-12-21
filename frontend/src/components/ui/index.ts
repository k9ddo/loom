// Loom's primitives, on Click UI: the ones Click UI has no component for (chip, panel,
// section heading, label/value grid) and the wrappers that work around its gaps
// (docs/development/dashboard-design.md). ListToolbar, ListPager, RowMenu and ListState are
// imported by path, not from here: they bring Click UI's Dropdown and Pagination, and
// ListState the error wording, and an export here would put them in the boot scripts for
// every page (scripts/bundle_budget.mjs). The shell's own modules import by path too: one
// import of this file at boot puts every primitive a lazy view takes from it in the entry
// chunk.
export { Chip, type ChipProps } from "./Chip";
export { ExternalLink } from "./ExternalLink";
export { MetaList, MetaRow, type MetaRowProps } from "./Meta";
export { Panel, type PanelProps } from "./Panel";
export { SectionHeading, type SectionHeadingProps } from "./SectionHeading";
export { TextClamp, type TextClampProps } from "./TextClamp";
export { useClamped } from "./useClamped";
export { Tip, type TipProps } from "./Tooltip";
export { ChoiceGroup, type ChoiceGroupProps, type ChoiceOption } from "./ChoiceGroup";
export { Unavailable } from "./Unavailable";
export { TabTrigger } from "./TabTrigger";
export { TipTarget } from "./TipTarget";
export { PageHeader, type PageHeaderProps } from "./PageHeader";
export { described, fieldError } from "./fieldError";
export { Alert, type AlertProps } from "./Alert";
export { Summary } from "./Summary";
export { PathSteps } from "./PathSteps";
export { Stat, type StatProps } from "./Stat";
export { Loading, LoadingSkeleton } from "./Loading";
export { ListRow, type ListRowProps } from "./ListRow";
export { TagList, type TagListProps } from "./TagList";
export { ListTime, type ListTimeProps } from "./ListTime";
export { UndecidedBadge } from "./UndecidedBadge";
