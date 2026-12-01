# CV term placement (PSI CvMapping, mzPeak port)

**Source of rules:** the specification's own machine-checkable files — `schema/cv_mapping_rule.json` (the rule
schema), `schema/table_rules.json` (the metadata tables) and `schema/semantic_rules.json` (the JSON metadata of
the index). They are bundled byte for byte under `profiles/mzpeak-0.9/cv_mapping/`; the engine evaluates them.
`prose_rules.json` in the same directory is ours: placement the prose of the specification requires and its
files leave out — not placement they state at a weaker level (where the prose and a file disagree, the weaker
reading binds; see "Not evaluated" below).

## 1. The rule model

A `CvMappingRule` has `id`, `scope_path`, `cv_element_path`, `requirement_level` (MUST / SHOULD / MAY),
`cv_terms_combination_logic` (AND / OR / XOR) and `cv_terms[]`; a `CvTerm` has `term_accession`, `use_term`
(the term itself is allowed), `allow_children` (descendants are allowed) and `is_repeatable` (cardinality).

- **MUST** → a finding at the engine rule's severity (error); **SHOULD** → warning; **MAY** → not enforced.
- **AND**: every term is satisfied. **OR**: at least one. **XOR**: exactly one.
- A term is satisfied by an accession `A` iff (`use_term` and `A` is the term) or (`allow_children` and `A` is
  a proper `is_a` descendant of it). The `is_a` graph is the merged graph of the pinned OBO snapshots.
- **Cardinality**: a non-repeatable term matched by more than one entry of the scope is a violation.
- **Unverifiable**: an unmet rule whose scope carries an obsolete term, or a term of a pinned CV that the snapshot
  lacks while the archive declares a newer release of that CV, none, or one that cannot be compared, is reported
  as info, not at the rule's level: the term's place in the `is_a` graph is unknown. Under the pinned release or
  an older one a CURIE the snapshot lacks is no term at all, and the rule is judged without it.

`_cvmap_eval` in `core.py` implements this once, for both resolvers.

## 2. Metadata tables: `cv_mapping`

The spec's paths describe an element tree (`/spectrum/precursors[]/activation`). mzPeak stores it as flat
tables, one per `data_kind`, so the engine rule's `path_map` maps a `scope_path` to a table and, for a nested
scope, the group inside it:

| `scope_path` | table, group | MUST rule |
|---|---|---|
| `/spectrum` | `spectra_metadata` | `spectrum_must`: spectrum type and spectrum representation |
| `/spectrum/scan_list/scans[]/scan_windows[]` | `spectra_metadata_scans`, `scan_windows` | `scanwindow_must`: lower and upper limit |
| `/spectrum/precursors[]/selected_ions[]` | `spectra_metadata_selected_ions` | `precursor_selectedion_must`: an ion selection attribute |
| `/spectrum/precursors[]/activation` | `spectra_metadata_precursors`, `activation` | `precursor_activation_must`: a dissociation method |
| `/chromatogram` | `chromatograms_metadata` | `chromatogram_must`: a chromatogram type |

A scope carries a term in one of four ways:

1. **a column the specification defines** — its term is in the table's column spec
   (`schema/tables/*.columns.json`, `accession`);
2. **a column mapping** — the `accession` of the `files[].column_mapping[]` entry whose `path` is the column;
3. **a term marker** — a mapping with `term_marker: true`, or a defined column the column spec marks so. A
   boolean marker says on which rows its term holds: it satisfies a required term but is no second entry for
   cardinality or XOR; one with no true value in any row carries nothing (false or null is absence; the footer
   statistics decide, else the column is read; under `--quick` without statistics it counts). A string marker
   holds one child-term CURIE per row: it satisfies a term that allows children of its accession, as one entry;
4. **the `parameters` list** of the scope — its accessions, read outside `--quick`.

A column whose Parquet statistics say it holds only nulls carries nothing. A list group (`scan_windows`) with no
non-null element in any row has no instance and is not judged, and neither is an empty table; an element whose
columns are null, or that holds its terms only in its `parameters` list, is an instance. A struct group the
column spec defines (`activation`) and a table with rows leaves out is null in every row: an empty scope, judged
like an all-null group. Under `--quick` a scope
with a `parameters` column is not judged: its terms may sit there, unread. A string term-marker column is not
read under `--quick` either: it counts as one child of its accession, and a rule it leaves unmet is not reported.

**Not evaluated**, and why:

- `/spectrum/scan_list` (`scan_must`, spectra combination): `spectra.md` lets a writer leave the column out —
  absent or null means no combination.
- `…/data_arrays[]` (`*_binarydataarray_must`): binary data array and binary data type are the array index's
  `array_type` and `data_type`, whose `MS:1000513` / `MS:1000518` ancestry `array_index_valid` checks. A
  compression term (`MS:1000572`) has no required place in Draft 6: the optional `transform` may name one (such
  as Numpress), which `array_index_valid` checks when present, and the chunked layout names one per chunk in
  `chunk_encoding`. The compression part of the AND rule is not enforced: the specification's own example has
  `transform` null.
- the MAY-only scopes. One of them disagrees with the prose: `/spectrum/precursors[]/isolation_window`
  (`precursor_isolationwindow_may`) is MAY in `table_rules.json`, while `spectra.md:267` says writers MUST supply
  children of `MS:1000792` (isolation window attribute) and `:269` allows an absent or undefined window. The
  weaker reading is taken: no error, and no entry in `prose_rules.json`.

**Ceiling.** Placement is judged per table, not per row: a term that some rows carry satisfies the rule for the
table. The values of child-CURIE columns are checked per value by `column_mapping_valid`.

## 3. Index metadata: `cv_mapping_json`

A JSON path walker (`key`, `key[]`, `key[field=value]`, leaf) resolves each rule's `scope_path` to its instances
in `mzpeak_index.json` (`file_description`, `instrument_configuration_list[].components[component_type=…]`,
`software_list[]`, `data_processing_method_list[].methods[]`, …), gathers the accessions at `cv_element_path`
per instance and applies `_cvmap_eval`. Repeated accessions are kept, so a non-repeatable term written twice is
found. An absent scope has no instance and is conformant.

`warn_only` lists rule ids the profile holds to a warning. One is in use: `contact_must` asks for contact name
**and** affiliation, while `file_description.md` requires of a contact only a descendant of `MS:1000585`. The
prose is the weaker and therefore the binding reading for an error; `prose_rules.json` states it
(`contact_attribute_must`), and `contact_must` stays a warning.

## 4. Not implemented

- **MAY as an allow-list** ("a term present in a scope that no rule of the scope allows").
- **`use_term_name`** (matching by name); the spec's rules do not use it.
