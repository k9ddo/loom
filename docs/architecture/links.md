# Links

A link is an item's statement that it names another item: an issue a change closes, a
commit a page cites, a ticket a thread mentions. This page covers reference rules, the
patterns that find such references in stored text: how a rule is written, how it
compiles, the order a match runs in, what each drop reason means, why a scan is linear
in the text, and the rules Loom ships. It then covers the
[relation registry](#relation-registry): what each relation a link can name means in a
namespace; the [tables](#tables-and-keys) a link, an alias, a facet value and a
derivation record are stored in; the [addresses](#addresses) and address keys they name;
and how [erasure](#erasure) and a privacy purge remove them.

Reference rules are pure code with no I/O and no settings: a caller hands
`server/knowledge/domain/reference_rules.py` a rule and a text and reads the matches.
No sync or op runs them, so no link is stored from them.

## Reference rules

A reference rule is data, a `ReferenceRule`, so a deployment adds the forms its own
text uses without a code change, and the code holds no host, template or organisation
name (`tests/unit/test_extraction_literals.py`).

| Field            | Holds                                                                                                                                                                |
| ---------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `id`, `version`  | The rule's name (lower case, at most 48 characters) and its version                                                                                                  |
| `pattern`        | An RE2 pattern of at most 1,000 characters, with named groups for the values the address needs                                                                       |
| `case_sensitive` | Whether the pattern and its negative patterns match case; default `true`                                                                                             |
| `applies_to`     | The item kinds, fields (`title`, `body`), sections and authors the rule reads; the caller applies it                                                                 |
| `address`        | `template` with `{field}` placeholders (at most 512 characters), `context` (`container` or `none`) and `lower`, the fields lower-cased before the template is filled |
| `validators`     | Up to 8 checks of one capture each: `known_set`, `range` or `checksum` (`luhn`, `mod97`, `mod11`)                                                                    |
| `exclusions`     | `fenced_code`, `html_comments`, `quotes`, `negation_window`, `negative_patterns` and `line_start`                                                                    |
| `output`         | Up to 4 outputs: `link` (a relation), `mention` (an entity kind and a capture) or `key` (a key kind and a capture)                                                   |

Alternatives that capture one field name their groups `name`, `name_1` … `name_9`; the
first non-empty one fills `{name}`. With `context: container`, a placeholder the match
leaves empty takes the item's own container field (its owner and repository, for
example), and the match is bare.

### Compile

`compile(rule, context_fields=...)` builds the rule's RE2 programs and checks its
template. Every refusal is a `ValidationError` (422) whose `detail.reason` says why and
whose `detail.field` names the rule's part:

| `reason`            | When                                                                                                                                                                                                                                                                                                                                                             |
| ------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `pattern_invalid`   | RE2 refuses the pattern (a backreference, lookaround or a syntax error), the pattern holds `\C` or a lone surrogate, a group name opens two groups, the pattern matches empty text, or a negative pattern names a group, which nothing fills. A refusal that names a fragment sets `refused` to it and `position` to where it first stands in the rule's pattern |
| `pattern_too_large` | The pattern, the negation window's terms, a negative pattern or the negative patterns together compile to more than 4,096 RE2 instructions, or past RE2's 8 MiB memory bound. Split the rule in two, use fewer or shorter negation terms, or shorten or drop a negative pattern                                                                                  |
| `template_field`    | The template has surrounding blanks, a control character or an unmatched brace, a placeholder is not a field name or is neither a group nor a container field, a `lower` entry is not a placeholder, or a validator or output capture is neither a group nor a placeholder                                                                                       |

The rule's own pattern compiles first, so a refusal is RE2's over the rule's text. With
`line_start`, the pattern is then wrapped so the reference starts its line, after blanks
or a list bullet. RE2 reads a `\Q` that no `\E` closes as text to the pattern's end, so
such a pattern gets its `\E` before it is wrapped, or joined with the rule's other
negative patterns, and means what it meant alone. A pattern that matches empty text
anywhere, such as `x*` or `\b`, is refused: an empty match names nothing, and one at
every position would spend the item's scan budget. RE2's `\C` matches one byte of a
character's UTF-8, so a match could split a character; it is refused in every pattern a
rule holds, and `.` matches one character.

`compile_pattern` is the one entry for any other RE2 pattern a source profile carries,
and holds it to the same bounds: RE2's memory bound, 4,096 instructions and no `\C`.
`compiled_json` caches compiled rules by their canonical JSON (`canonical_json`), and
the 16-hex `digest` names that JSON. The canonical JSON leaves out every field at its
default, so a field a later build adds with a default changes no stored rule's digest,
and builds N-1 and N digest a rule alike. The cache holds at most 64 rules, and RE2
keeps each of the four programs a rule searches within its 8 MiB memory bound, so the
cache holds at most 2 GiB.

### Match order

`prepare(text)` reads a text once for every rule of its item, and encodes it to UTF-8
once for every rule's search. A lone surrogate, which JSON can carry and UTF-8 cannot
hold, reads as `?`, so every offset stays the text's own.
`match(compiled, prepared, context, budget)` then takes each candidate in text order:

1. The candidate spends one of the item's scan budget. With none left, the scan stops
   and the result is `saturated`.
2. A candidate longer than 2,048 characters is dropped `too_long` before its groups are
   read.
3. Exclusions apply where the reference starts: at the candidate's start, or with
   `line_start` past the blanks and bullet before it, which the candidate's groups give.
   The first that applies wins: past the bound of a scan of a structure the rule
   excludes (`excluded_saturated`), in fenced or inline code (`excluded_code`), in an HTML
   comment (`excluded_comment`), on a line starting with `>` (`excluded_quote`), a
   negation term in the window before the reference (`excluded_negation`), or a negative
   pattern on the reference's line, at most 200 characters each side (`excluded_pattern`).
4. Its groups are read over the candidate alone, with the whole text as context, so
   `^`, `$` and `\b` at its ends hold as they did in the whole text.
5. Each placeholder takes its capture, else the item's container field; one with
   neither drops the match as `unknown_container`. The `lower` fields are lower-cased,
   and the validators and outputs read each template field as the address holds it.
6. Validators run in order and the first failure wins: a value outside the known set or
   failing its checksum is `invalid`; a `range` value that is not a number or below `min`
   is `invalid`, and one above the container's highest known number plus `margin` is
   `out_of_range`. A mention or key whose capture the match left empty names nothing,
   and is `invalid` too.
7. The template is filled. A value holding a blank, a control character or a brace, or
   an address past 2,048 characters, is `template_invalid`.
8. The outputs are built; a mention's or key's value is its capture, casefolded.
9. A match whose address and outputs repeat an earlier one counts `repeated`. Past the
   item's limit of distinct matches, a new one is `capped`.

A `range` check abstains, counted `range_unchecked`, unless the reference names the
item's own container and the caller knows that container's highest number: Loom cannot
know another container's numbers, and refusing them would drop every cross-container
reference.

The negation window ends at the reference and starts at its line or `window_chars`
back (24 by default). A term matches as a whole word, so `cannot` and `notably` hold no
`not`, also where the window starts inside the word, and neither does `notABC-1`, where
the reference starts inside it. A negative pattern is searched as in the whole text:
where its reach cuts a line, `^`, `$` and `\b` see the characters past the cut, and `^`
matches at a line start only under `(?m)`.

### Drop reasons

| Counter              | Meaning                                                                            | Counts as a drop |
| -------------------- | ---------------------------------------------------------------------------------- | ---------------- |
| `matched`            | A distinct accepted match                                                          | no               |
| `repeated`           | A repeat of an accepted match                                                      | no               |
| `range_unchecked`    | An accepted match whose range check abstained                                      | no               |
| `excluded_*`         | Text the rule is set to skip: code, comments, quotes, negations, negative patterns | no               |
| `excluded_saturated` | Text past the point a scan of a structure the rule excludes stopped at its bound   | no               |
| `too_long`           | A candidate longer than 2,048 characters                                           | yes              |
| `invalid`            | A validator refused the value, or a mention's or key's capture is empty            | yes              |
| `out_of_range`       | A number above the container's highest known number plus the margin                | yes              |
| `unknown_container`  | A placeholder with no capture and no container field                               | yes              |
| `template_invalid`   | A value the address cannot hold, or an address past the bound                      | yes              |
| `capped`             | A distinct match past the item's limit                                             | yes              |

`MatchResult.dropped` sums the drops; `sample` keeps the first 20 candidates that were
not accepted, for a preview.

### Structure scans

`prepare` reads each structure on first use and keeps it for every rule of the item.
Code and HTML comments are read in one pass, whichever opens first, as
`server/code/domain/markdown_code.py` reads them: a fence or a backtick inside a comment
hides nothing, and a `<!--` inside code opens no comment. Fences are read as CommonMark
reads them, which `markdown_code` does more loosely: it takes a fence at any indent and
a closing fence with text after it, so in ` ```\nFixes #1\n``` x\nFixes #2 ` it
hides only `#1`, where reference rules hide both. The CommonMark reading is the one reference
rules keep.

- Fenced blocks: a fence of three or more backticks or tildes opens a block, and a line
  of the same character, at least as long, with nothing after it, closes it
  (`server/knowledge/domain/section_split.py`). A backtick fence with a backtick after
  it on its line opens none: ` ```a``` b ` holds a code span. An unclosed fence runs to
  the end of the text.
- Inline code: a backtick span on one line.
- HTML comments: from a `<!--` to what ends it, as HTML ends it
  (`server/core/html_comments.py`). A `<!--` that nothing ends hides nothing, as for
  every Loom reader of such text.
- Quotes: lines starting with `>`.
- Sections (`section_spans`): an ATX heading's body runs to the next heading of the same
  or a higher level, an empty one such as `##` included, though it names no section. A
  heading inside a fenced block is none, and a closing `#` run counts only after a
  blank, so `## Using C#` is the section `Using C#`. The caller
  passes a section's span as the match context's `within`.

The code and comment pass and the quote scan each read at most 10,000 matches. Past
that point the structure is unknown: a candidate there of a rule that excludes that
structure (`fenced_code` or `html_comments` for the pass, `quotes` for the scan) is
`excluded_saturated`, and a rule that excludes neither reads on. Code and comments share
the bound because each decides where the other opens.

### Linear time

RE2 runs in time linear in the input for any pattern, so no rule can backtrack. The
constant depends on the pattern. RE2 searches with a DFA it builds as it reads, within
the pattern's 8 MiB memory bound, at a few steps per character. Where the DFA outgrows
that bound, RE2 falls back to its NFA, which reads up to the whole program at each
character: still linear, but slower by up to the program's size. Counted repetitions
of one class in a row (`[a-z]{1,600}[a-z]{1,600}` over a run of letters) do this and
take seconds on 1 MiB. A pattern whose DFA needs a state for each run of the last 21
characters (`a[ab]{20}X` over random `a` and `b`) does it too, at a cost its short
program keeps under a second. These bounds keep the constant small:

- A rule's pattern, its negation window, each of its negative patterns and their
  alternation compile to at most 4,096 instructions, which bounds the NFA's cost per
  character. The negation window's two word-boundary classes take about 2,700 of them,
  which leaves its terms about 1,400.
- Candidates are found by the pattern with its groups made non-capturing, which RE2
  runs by its DFA alone; a capturing group would make it read the whole match again.
- Groups are read only over a candidate of at most 2,048 characters, at a cost of the
  candidate's length times the program.
- Each item has a scan budget of `max(2 × limit, 2,000)` candidates
  (`Budget.for_item`), shared by its rules; every window search reads a bounded slice,
  so a text of one long line costs no more.

`tests/unit/test_reference_rules_linear.py` runs every shipped rule, every profile
sample's rules, four backtracking-prone patterns, counted repetition near the program
bound, `a[ab]{20}` (which matches random `a` and `b` every 22 characters or so, so the
scan budget stops it) and a rule whose 16 negative patterns and negation window sit at
their bounds over 1 MiB adversarial inputs, and each pair finishes within 100 ms of CPU
time on the machine the bound was set on. A slower or loaded runner scales the bound by
its own time for a fixed scan written without reference rules, so the check judges the
rule, not the runner. That bound is measured for those rules: a rule whose DFA falls
back, as above, takes longer, and the test checks that `a[ab]{20}X` grows linearly with
its input.

`match` bounds the candidates a scan reads, not its time, and each RE2 search is one
native call that Python cannot interrupt: a thread left running past a timeout keeps
spending CPU. A consumer that runs rules it does not ship over many items must bound
each item's scan in one of two ways: run the scans in a separate process it kills at
the bound, or cap the text a scan reads (a rule within every compile bound took about
14 s per MiB, so a bound of 100 ms admits about 7 KiB of such text). It treats a scan
stopped at the bound, or the text past the cap, as `saturated`: the references past
that point are unknown, not absent, so it removes no link the item held.

### Shipped rules

Loom's defaults ship as data in `server/knowledge/domain/reference_rules_defaults.json`,
loaded by `default_rules()` and `default_rule(id)` through the same model:

| Rule                 | Matches                                                                                             | Address                                   | Relation     |
| -------------------- | --------------------------------------------------------------------------------------------------- | ----------------------------------------- | ------------ |
| `closing_references` | `closes`, `fixes` or `resolves` and an issue (`#12`, `owner/repo#12` or its URL), starting its line | `github://{owner}/{repo}/issues/{number}` | `fixes`      |
| `url_references`     | An issue URL                                                                                        | `github://{owner}/{repo}/issues/{number}` | `references` |
| `commit_references`  | A full 40-character commit hash, bare, as `owner/repo@hash` or as its URL                           | `github://{owner}/{repo}/commit/{sha}`    | `references` |

`closing_references` skips code, HTML comments and quotes, and its negation window
holds `not`, `never`, `no longer` and the negative contractions, so `does not close #12`
links nothing even in a copy of the rule without line anchoring. `fixture #12` names no
keyword. A short commit hash names no stored address, so only full hashes match.

## Relation registry

A link names a relation, such as `fixes` or `references`. The registry says what each
relation means in a namespace: its inverse, the direction it is stored in, how much a
link under it is trusted, which items and entities each end may be, the attributes a
link carries and the upstream spellings stored under its name. It lives in the
namespace's `relation_verb` entries in `loom.namespace_ontology`, over a seed vocabulary
Loom ships. The registry is pure code over those rows: `server/identity/domain/relations.py`
checks a registration and turns a stated link into its stored form, and
`server/identity/app/namespace_ontology.py` reads and writes the rows. Memory verbs, the
relation words extraction is offered for a fact's triples, are `relation_verb` entries
too, and ignore every relation field.

### Fields

`namespace.register_ontology` takes seven relation fields on a `relation_verb` entry; any
of them on another kind is refused (`relation_fields_on_kind`), except an entity type's
`aliases`, which are other names of the type
([team vocabulary](../features/team-vocabulary.md)). A field left out keeps its stored
value, so a call that sets the status alone (accepting or retiring an entry) keeps the
rest.

`transitive` is a memory verb's field like `cardinality`, outside the seven: setting it
does not give an entry relation fields (`has_relation_fields`), so an entry of a seed
name that sets only `transitive` still takes the seed's relation fields and keeps its
own flag (`inherited`). The ontology cache reads it, and `load_transitive` answers the
accepted transitive verbs as the triple writer stores them.

| Field             | Holds                                                                                                                           |
| ----------------- | ------------------------------------------------------------------------------------------------------------------------------- |
| `inverse`         | The relation's name read from the other end (`fixed_by` for `fixes`); "" for none                                               |
| `direction`       | `<from type>-><to type>`, the order a link is stored in, each end within `from_types` and `to_types`; "" keeps a link as stated |
| `authority_class` | `strong` (a declared link is strong), `lead` (every link is a lead) or "" (the source's trust policy decides)                   |
| `from_types`      | The endpoint types the link's source may be, up to 16; empty allows any                                                         |
| `to_types`        | The endpoint types its target may be, up to 16; empty allows any                                                                |
| `attributes`      | Typed attributes a link carries: `name`, `type`, `enum` (an enum's values, up to 32 of 1 to 64 characters) and `required`       |
| `aliases`         | Upstream spellings stored under this name, up to 16                                                                             |

A name, an inverse, an alias and an attribute name are lower-case letters, digits and
underscores, starting with a letter, at most 64 characters (`relation_name`,
`relation_attribute`). An endpoint type is `item`, `item:<kind>`, `entity` or
`entity:<kind>` (`relation_endpoint`). An attribute's type is `keyword` (1 to 512
characters), `enum`, `number`, `datetime`, `boolean` or `address` (1 to 2,048
characters); only an enum lists values. A call that sends `attributes` lists at most
`knowledge_relation_attributes_max` (`relation_attributes_max`); one that leaves them out
keeps the stored list, so an entry stored with more before the limit was lowered can
still be retired, accepted or edited.

Spellings are matched case-folded, with spaces and hyphens read as underscores, so an
upstream `Fixed by` is `fixed_by`. Each spelling of a relation (its name, its inverse and
its aliases) belongs to one relation in a namespace: a registration that spells what
another relation of any status spells, a seed relation included, or that lists its own
inverse as an alias, is refused `relation_alias_conflict`, naming the other relation.

The grammar and the spelling checks apply only to an entry with relation fields, its
own or, for a seed name, the seed's it takes, so a memory verb may keep a name outside
that grammar. A memory verb, an entry with no relation fields, claims no spelling: its
name reads as the verb only where no relation with fields spells it, and a registration
never conflicts with it. A memory verb `fixed_by`, whatever its status, leaves `fixed_by`
the inverse of `fixes`, and an override of `fixes` may still name `fixed_by` its inverse.

```bash
loom call namespace.register_ontology --data @relation.json
```

```json
{
  "kind": "relation_verb",
  "name": "fixes",
  "inverse": "fixed_by",
  "from_types": ["item:change"],
  "to_types": ["item:issue"],
  "direction": "item:change->item:issue",
  "aliases": ["resolves", "closes"]
}
```

### Seed vocabulary

Every namespace starts from the relations in `server/identity/domain/relation_seed.py`.
`namespace.list_ontology` lists them with `origin: seed`, and the namespace's own entries
with `origin: namespace`; its `origin` input lists one of the two.

| Relation       | Inverse         | From types | To types       | Notes                                 |
| -------------- | --------------- | ---------- | -------------- | ------------------------------------- |
| `references`   | `referenced_by` | item       | any            | alias `related_to`                    |
| `duplicate_of` | `duplicated_by` | item       | item           |                                       |
| `parent_of`    | `child_of`      | item       | item           |                                       |
| `blocks`       | `blocked_by`    | item       | item           |                                       |
| `fixes`        | `fixed_by`      | item       | item           |                                       |
| `reverts`      | `reverted_by`   | item       | item           |                                       |
| `backport_of`  | `backported_as` | item       | item           | alias `backports`                     |
| `caused_by`    | `causes`        | any        | any            |                                       |
| `mentions`     | `mentioned_by`  | item       | item or entity | authority `lead`: a mention is a lead |
| `member_of`    | `has_member`    | any        | any            |                                       |
| `moved_to`     | `moved_from`    | item       | item           |                                       |

No seed relation states a direction, an attribute or a cardinality.

A namespace entry of a seed name replaces the seed entry, and its spellings shadow the
seed's. An entry of a seed name whose seven relation fields are all at their defaults,
such as a memory verb registered under that name, takes the seed's relation fields and
keeps its own status, description and cardinality, so retiring `references` needs only
its status. The first call that sets a relation field on a seed name starts from the
seed's fields, so setting `aliases` alone keeps the seed's inverse and types. To follow
the seed again, register the seven fields at their defaults.

A spelling two namespace entries with relation fields claim, which two registrations
racing can store, is dropped from the namespace's index with a warning in the server
log: a link under it is refused until an admin changes one of the entries. A row this
build cannot parse, such as one a later build stored, is left out of the index with a
warning, and so is every spelling it may hold: its name and, for a seed name, each of the
seed entry's spellings, so a link under them is refused rather than read with the seed's
fields. The list serves the row with its relation fields empty, and a registration of
its name must send all seven fields (`relation_unreadable`).

### Links under the registry

These are pure functions over the namespace's index (`load_relations`). The link writer
runs every stated link through them before it stores one
([writing links](#writing-links)).

`normalise` turns a stated link into its stored form. A spelling the index does not hold,
or a pending relation, is refused `relation_unknown`; a retired one, `relation_retired`.
An inverse spelling swaps the ends and stores the link under the relation's name, as
does a forward spelling whose ends fit the relation's direction only the other way
round. A link from an address to itself is refused `self_link`, and an end outside the
relation's types `endpoint_type`. An end whose item kind is unknown passes a list that
names any item kind; an entity end never passes an item-only list.

`check_attributes` reads a link's attributes as canonical text by their declared types
(`attribute_unknown`, `attribute_type`, `attribute_missing`): a number without a
fractional part as an integer, a datetime as UTC to the millisecond
(`2026-01-02T03:04:05.000Z`), a boolean as `true` or `false`. `settle_authority` gives a
link's authority: a lead under a `lead` ceiling or a `lead` relation; strong when the
source's trust policy matched, or for a declared link of a `strong` relation; a lead
otherwise.

The tracker reads its `edges` rows through the same index. A reader asks for relation
names and matches each one's name and aliases, a retired relation's included, so its
stored edges stay served; every edge answers its relation's name. It compares the stored
`rel_type` with those spellings exactly, with no case folding, so a view writes them as
registered: lower-case, with underscores. Rows of one relation between the same two items
are one link, and a reader's row limit counts links. Accepted and retired relations are
served, a pending one or a memory verb never; an inverse spelling, or one no served
relation maps, is not served
([record contract](../features/tracker/record-contract.md#required-tables)).

### Limits, audit and upgrades

A namespace holds at most `knowledge_relations_max` live `relation_verb` entries, memory
verbs included; an edit or a retirement of a live entry is always allowed
(`relations_max`). Registering an entry takes the `admin` role on the namespace.

`namespace.register_ontology` answers the entry before and after the call (`previous`
and `entry`; `previous` is the seed entry for a seed name the namespace never
registered). The audit row of the call records both with the description as its SHA-256
and length, and the attributes as their shape and a SHA-256, because `loom.audit_log`
outlives an erasure; it never records the description's text or a writer's name.

The relation fields are columns that migration 283 adds. A call that sends one is
refused `rollout_incomplete` (503, retryable) until every live replica runs that
migration, so a build a release behind never writes the entry without them. Such a build
ignores the fields and names them in `ignored_args`. After a rollback, a registration by
the earlier build writes the entry's relation fields back to their defaults
([rolling upgrades](rolling-upgrades.md)).

## Tables and keys

Every row of these tables is derived from one item, its owner, and carries the identity
tuple of its writer. Migration 317 creates them; the link writer stores rows once every
live replica runs migration 318 ([rolling upgrade](#rolling-upgrade)).

| Table                  | One row per                                                                           | Written by                |
| ---------------------- | ------------------------------------------------------------------------------------- | ------------------------- |
| `item_links`           | link an owner asserts: `(namespace, owner_uri, asserter, relation, to_key, from_key)` | the link writer           |
| `item_link_ends`       | end of a link: an `out` row at its from-key, an `in` row at its to-key                | `item_link_ends_mv`       |
| `address_aliases`      | alias an owner asserts, keyed by the alias's address key                              | the link writer           |
| `address_alias_owners` | the same alias, keyed by its owner                                                    | `address_alias_owners_mv` |
| `document_facets`      | typed field value of an item, keyed by field and value                                | no writer yet             |
| `document_facet_items` | the same value, keyed by item                                                         | `document_facet_items_mv` |
| `item_derivations`     | item: the revision, digests and counts of its last derivation                         | the link writer           |
| `link_audit_labels`    | audit sample of a source's reference extractor, and its label                         | no writer yet             |

`server/knowledge/store/item_links.py` builds the rows of `item_links` (`link_row`),
`address_aliases` (`alias_row`) and `item_derivations` (`derivation_row`), and holds the
link writer's statements.

A link is `(relation, from, to, basis, authority, asserter)`. The asserter names who
states it: a declared field (`field:<name>`), the item's text (`stated:text`), a source's
reference extractor (`extractor:<source key>/<id>@<version>`) or machine block
(`block:<source key>/<id>@<version>`), a board (`board:<id>`), a person
(`person:<folded principal>`) or an agent (`agent:<actor>`). The source key is the
source's name for a namespace source and its id for a mirrored one. A writer owns a
class of asserters: an entry ending in `:`, `/` or `@` owns every asserter it starts, any
other entry exactly one, so `board:o/7` never owns `board:o/70` (`owns`).

A version is nanoseconds and a removal is a tombstone row (`removed = 1`) of the same
key, so every version of a key shares the key's columns. Each table is a
`ReplacingMergeTree(version)` with no partition key, no TTL and no projection: an
erasure deletes their rows with a lightweight delete, which a projection would refuse.
A view carries no delete, so every delete reaches both tables of a pair, the
owner-keyed one (`item_links`, `address_alias_owners`, `document_facet_items`) last,
from one key list read from both. A link's `owner_uri` is the stored address of the
owner, a mirrored copy's `#<source id>` suffix kept, so a copy's links are its own; its
two addresses are canonical, with no suffix. `link_row` refuses an end address that is
not canonical (`address_not_canonical`), and so does `alias_row` for an alias's target,
except an item's own `lookup_form` alias, whose target is the item's stored address.

## Addresses

`server/knowledge/domain/addresses.py` holds the canonical form of an address and its
key. The canonical form changes a stored address only where two spellings name one
thing:

- the address is trimmed, and refused when empty, over 2,048 characters, or holding a
  control character (`address_invalid`);
- a mirrored copy's `#<source id>` suffix goes: a link names the item, never the copy;
  every such suffix at the end goes, with the blanks before it;
- an `http` or `https` address loses its fragment and has its scheme and host
  lower-cased; its user info, path and query are kept byte for byte, with no parse and
  rebuild;
- an entity address is `entity:<kind>/<key>`: the kind lower-case letters, digits and
  underscores; the key's case kept but for a person's, which is case-folded as a
  principal is (`person_address`), and then at most 512 characters, with no leading `/`
  and no mirror suffix, so an entity address is its own canonical form;
- any other address is kept as stored, a `?` or `#` in it too.

Each cut trims what it leaves, so a canonical address is its own canonical form and has
the key of every spelling of it.

An entity key holding a contact, such as an email address, is refused
(`contact_in_clear`): no entity address holds a contact in clear. The contact rule is
`server/core/keyed_hash.py`'s, which the person keep-out list of erasure reads too.

The key of an address is the first 8 bytes of `sha256(org \0 canonical address)`,
big-endian, and never 0 (a 0 becomes 1). It carries no namespace, since an address names
none: a link resolves to whichever namespace holds the item. `strip_mirror` gives the
item a stored address names, by the ownership tag of its copy.

## Writing links

`server/knowledge/app/item_links_write.py` writes the rows. An item owns its links and
aliases, and a write states the whole set that one writer's asserter classes hold for
the item (`plan`, then `diff` and `alias_diff`):

- a row the set holds unchanged is not written;
- a new row, or one whose relation fields, attributes, validity or authority changed, is
  written at a new version;
- a live row of the writer's classes that the set no longer holds is tombstoned, with a
  copy of its columns.

A row of another class is never touched, so a link a person declared outlives a sync of
the item's text. A new version is `max(now, previous version + 1)` in nanoseconds, so a
write lands above the row it replaces whatever the replicas' clocks say.

Each stated link passes the namespace's registry before it is stored: its addresses lose
their signature parameters (`strip_link_signature`), then `normalise`,
`check_attributes`, the validity and `settle_authority` run, and a refused link is
counted, never stored. An item holds at most `LOOM_KNOWLEDGE_LINKS_PER_ITEM_MAX` live
links over all its asserters: a write gets the room the other classes leave, keeps its
strong links first, and counts the rest as capped.

| Writer     | Owns                                                                   | Runs                                                                |
| ---------- | ---------------------------------------------------------------------- | ------------------------------------------------------------------- |
| derive     | the source classes its contributors write, and the item's lookup alias | after each wave of document writes, inside the claim the wave holds |
| unsourced  | every source class (`field:`, `stated:`, `extractor:`, `block:`)       | for a written document no source sync wrote: it loses them all      |
| retraction | every class and every alias                                            | when a document is deleted or retired                               |
| a declarer | its own class (`board:`, `person:`, `agent:`)                          | `assert_links` and `assert_aliases`; no op calls them yet           |

A derive reads each written source item's stored row, never a fetch: its contributors
(`Contributor`) read the stored text, tags and fields, and a text step over 16,384
characters runs off the event loop (`anchoring.off_loop`). No contributor is registered
yet, so a derive writes the item's lookup alias and its derivation record. The lookup
alias maps the canonical form of the item's address to its stored address, so a link that
names the canonical form finds a mirrored copy. A derive never fails the document write
it follows: a failed wave is logged and counted (`loom.links.derive_deferred`), and its
items' records read `pending`. A sync that marks copies behind derives them again at its
next turn (`catch_up`, below), any other sync derives such an item again when it changes
upstream, and a document no source wrote gets its lookup alias and record at its next
write.

A written document that no source sync wrote takes the unsourced route: it owns its
lookup alias and loses every link and alias a derive wrote. When it has a derivation
record, because a person's edit took it from the sync or a failed wave left it
`pending`, the record is written again `current` under no source name, so a later
removal of the source does not select the item and leaves its lookup alias and moved
aliases live. A document with no record gets none.

Each write takes its statements in this order: a `pending` derivation record for every
item whose rows change, the link rows, the alias rows, then the items' final records
(`current`, or `retracted` after a retraction), versioned when they are written, so a
record a source's removal wrote meanwhile never hides them. A statement holds whole
items, new versions before tombstones, and at most 100,000 rows and 64 MiB. A write cut
between two statements leaves its records `pending`, so the next write states the item's
whole set again; a reader in between sees more links than the item states, never fewer.

A source's removal retracts what the source's items own before the removal is recorded
(`retract_source`), in four `INSERT … SELECT` statements over the items whose
derivation record the source wrote and that is `pending` or `current`: the records
marked `pending`, a tombstone for each live link of the source classes, then for each
alias, then the records still `pending`, marked `retracted` last. A failed statement
leaves the records `pending`, so the retry selects the same items, and a removal that
already ran writes no row; while the source stays, its syncs derive those items again as
they do a failed wave's. A record a wave wrote `current` while the statements ran stays
`current`, since the wave's rows may have landed after the tombstones read, so the next
pass selects it. Each statement selects only the rows still live, so it goes with no
deduplication token and its retry writes what a cut attempt left. These statements and a
deletion's reads of the rows it tombstones are decision statements: they run with the
query condition cache off, and each forms its parts at about 100,000 rows rather than the
server's million, which bounds its memory. When a statement fails, the removal is refused
(`BACKEND_UNAVAILABLE`, 503, retryable) and the source stays. The retraction runs before the removal takes the namespace's sources
lease, whose bound on one write a large source's retraction outlasts, so a removal
refused after it, for a busy lease among others, also leaves the items to the source's
next syncs. A second pass, the last step under the lease, tombstones what a write
racing the removal stored, and a wave that derives after the removal reads the source
retired and retracts the source's rows itself, as its last step, once its other
documents are written and its deleted ones retracted. Both read every derivation record
of the namespace, so each is cut within its lease or claim: the second pass at nine
tenths of what is left of the lease's block, a wave's at half of what is left of its
claim's. A cut pass ends as a failed one does and leaves the rest of the block its time:
the removal's is logged, and a wave's fails the wave as any of its failed steps does.
A declarer's links survive the removal; only their item's deletion removes them. A
moved item's live links and aliases are written again under its new address at new
versions with their `asserted_at` kept, before the old address's tombstone retracts
them (`carry_on_move`); a failed carry is logged and the move stands.

A sync turn of a `gdrive`, `notion` or `recording` source, unless the source is mirrored
or a worker source, reads the derivation records of the stored copies it compares
(`behind`). A copy whose record is missing, not `current`, or at another revision is
behind: when it is unchanged upstream, the turn derives it again from its stored text
once its listing ends (`catch_up`), 100 copies at a time under their claims, with no
fetch. The catch-up runs after the turn's revalidation pass, on what the pass's bound
leaves, so it never takes the bound from the source's own freshness, and it derives at
most 2,000 copies a turn, so one source's backlog is bounded per turn. A wave whose
claims are busy, and every copy past the turn's 2,000 or the pass's bound, waits for a
later pass. A `slack` or `linear` source, a mirrored source and a worker
source mark no copy behind: an item of theirs left `pending` is derived again when it
changes upstream.

Every write counts the rows it stored and tombstoned, the links refused as invalid
(an attribute, an address or the validity), refused by the registry by reason, and cut
at the cap. The metrics are `loom.links.written` by relation and authority (a relation
outside the seed vocabulary counts as `other`) and `loom.links.refused` by reason. A
sync turn sums its writes into the source's sync state (`links_written`,
`links_retracted`, `links_invalid`, `links_capped`, `links_refused`), which
`knowledge.source.list`, `knowledge.source.inspect` and `loom knowledge source list`
show, and the dashboard's source page shows to the namespace's administrators. A
mirrored, worker or connected source's answer leaves its counts at their zero defaults
(`sync_shown`), and the dashboard shows no block for it.

## Erasure

The census lists all eight tables, so the residue check reads each one
(`server/erasure/store/census.py`). Their steps are in
`server/erasure/store/steps_item_links.py`:

| Step                     | Tables                                                                    |
| ------------------------ | ------------------------------------------------------------------------- |
| `item_links.delete`      | `item_link_ends`, `item_links`, `address_alias_owners`, `address_aliases` |
| `document_facets.delete` | `document_facet_items`, `document_facets`, `item_derivations`             |
| `link_audits.delete`     | `link_audit_labels`                                                       |

A namespace erasure deletes every row of the namespace, and every audit sample of its
sources and of its items. A user erasure deletes by whole key: every version of each key
holding a row the user wrote, a link end, alias or person facet value at the user's
person entity, a `person:` assertion the user made (whoever owns it), or an audit sample
the user labelled or that ends at the user's person entity. Deleting only the versions the
user wrote would let a read of the newest version serve an older one again. A key list is
read from both tables of a pair, so a run that stopped between two deletes finds what it
left on the retry. Another item's link that names an erased address stays: that item's
own text states it.

A person erasure (a `speaker` scope) binds none of these steps. Its
`speaker.purge_versions` purge reaches the tables as any privacy purge does (below): a
removed document's rows go from all eight, and below each rewritten head the keys its
owner no longer asserts. The person's link ends, aliases, person facet values and
`person:` assertions go in a `user_id` erasure of the person.

A legal hold keeps a held owner's rows. A link or alias row belongs to the item that
asserts it, so its hold kind is `owner_doc`, which names the row by
`cityHash64(namespace, owner_uri)`; the facet and derivation tables use `doc`
([legal holds](legal-holds.md)). The held addresses of a scope are read from the
owner-keyed tables too, so the release runner deletes their rows once the hold ends. The
end, alias and facet tables that hold the same rows in another order are read through
them: their sort keys put an address key or a field before the owner, and every delete
reaches the owner-keyed table last, so a stopped run leaves its rows there.

A privacy purge (`server/knowledge/store/document_purge.py`) deletes every row a whole
address owns in all eight tables. Below a live head's revision it keeps the derivation
record and the keys the live text still asserts, and deletes every version of each link,
alias and facet value whose newest version is a tombstone, the end and alias copies
first, then the owner-keyed table, each key bound by the newest version the read saw.
A link tombstone is therefore no durable change event. Audit samples go below the floor
of the item they sample.

## Rolling upgrade

A build that writes links must know that every live process can retract and alias what
it stores, so link writes wait for migration 318 (`LINK_WRITE_MIGRATION`), which holds no
statement: every live replica reports it before the first row is written
(`item_links_write.links_open`, whose answer each process keeps 30 seconds). Until then a
derive writes nothing, and `assert_links` and `assert_aliases` refuse
`rollout_incomplete` (503, retryable). A deletion, a source's removal and a move touch
only rows that exist, so they run whenever a row may: while the kept answer reads closed
they read the fleet again (`may_hold_rows`), and a replica whose answer lags the gate's
opening never leaves live a row another replica wrote. A build that has only migration
317 reads no row and writes none; the census, the erasure steps and the purge already
cover the tables, so a row a later build writes is erased by this one
([rule 590](rolling-upgrades.md#the-rules)).

A rollback below migration 318 after rows were written leaves a gap. While any live
replica is behind, `may_hold_rows` reads closed, so a deletion, a source's removal or a
move retracts nothing, and the earlier build retracts nothing either. The rows those
owners held stay live after the roll-forward: a removed source's records still read
`current`, and nothing revisits a deleted address. A later write of the address replaces
the set its writer owns, and a privacy purge of the address removes every row it owns.

## Source entry points

- `server/knowledge/domain/reference_rules.py`: `ReferenceRule` and its parts,
  `compile`, `compile_pattern`, `compiled_json`, `canonical_json`, `prepare`,
  `code_spans`, `comment_spans`, `quote_spans`, `section_spans`, `match`,
  `MatchContext`, `Budget`, `MatchResult`, `REASONS`, `DROPS`, `default_rules`,
  `default_rule`.
- `server/knowledge/domain/reference_rules_defaults.json`: the shipped rules.
- `server/core/caller_regex.py` (`compile_caller_regex`): RE2, whose refusal carries
  the fragment RE2 names, and where it first stands in the pattern, when RE2 names one.
- `server/core/digit_checks.py`: the Luhn, MOD 97-10 and MOD 11 checks the `checksum`
  validator runs.
- `server/identity/domain/relations.py`: `RelationDef`, `AttributeDef`, `RelationIndex`,
  `check_definition`, `from_row`, `inherited`, `index`, `normalise`, `check_attributes`,
  `settle_authority`.
- `server/identity/domain/relation_seed.py`: the seed vocabulary.
- `server/identity/app/namespace_ontology.py`: `namespace.register_ontology`,
  `namespace.list_ontology`, `load_relations`.
- `server/identity/store/ontology.py`: the statements over `loom.namespace_ontology`.
- `server/knowledge/domain/addresses.py`: `canonical`, `key`, `entity_address`,
  `parse_entity`, `person_address`, `strip_mirror`.
- `server/knowledge/domain/item_links.py`: `LinkAssertion`, `ItemRef`, `Writer`,
  `DerivationCounts`, the asserter builders, `owns`, `asserter_kind`, the table names and
  keys; `diff`, `alias_diff`, `cap`, `statements`, `WriteCounts`, `LinkTally`,
  `Contributor`.
- `server/knowledge/store/item_links.py`: `link_row`, `alias_row`, `derivation_row`,
  `owned_row`, `live_owned`, `live_aliases`, `derivation_records`,
  `retract_source_rows` and the inserts.
- `server/knowledge/app/item_links_write.py`: `links_open`, `may_hold_rows`, `plan`,
  `assert_links`, `assert_aliases`, `on_wave`, `unsourced`, `retract_source`,
  `retract_late`, `behind`, `catch_up`, `carry_on_move`.
- `server/erasure/store/steps_item_links.py`: the namespace and user erasure steps.
- `schemas/migrations/317_item_links.sql`: the tables and their views.
- `schemas/migrations/318_item_link_writers.sql`: the link writers' marker.

## Invariants

- A rule compiles to RE2 or is refused; no construct is emulated.
- Every candidate the scan reads is accepted, counted as a repeat, or counted under one
  reason.
- A rule that excludes a structure takes no link from text past the bound of that
  structure's scan.
- A rule's code holds no host, template or organisation name; those are data.
- Each spelling of a relation belongs to at most one relation in a namespace's index.
- `normalise` answers a relation's name, never an inverse or an alias.
- A link's addresses are canonical, and its keys are their keys; no entity address
  holds a contact in clear.
- Each pair's owner-keyed table is deleted after its other table, by whole key.
- A held owner keeps its links, aliases and facet values.
- A write replaces only the rows its own asserter classes hold; a source's removal never
  tombstones a declarer's link.
- A link is stored only after the namespace's registry accepts it.

## Related

- [Document sources](document-sources.md)
- [Source contract](source-contract.md)
