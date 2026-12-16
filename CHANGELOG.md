# Changelog

Releases before 0.9.22 are recorded in the git history.

## Unreleased

### Fixed
- **The CLI no longer aborts after a finished run.** After pyarrow's threaded reads, the interpreter's teardown
  could abort the process ("terminate called without an active exception", exit 134) once the report, the log and
  the verdict were out. `mzpeak-validate` and `python -m mzpeak_validator` now flush and leave through `os._exit`
  with the same exit codes (0, 1, 2); `run()` is unchanged, `main()` never returns. For pins that stay on 0.9.20,
  the fix is also `0.9.20.post1` (`c973ceb`, on 0.9.20): its own version number, because pip does not reinstall a
  git requirement whose version is already installed.

## 0.10.0 — 2026-12-01 (rule-primitive catalog 1.23)

The profile `mzpeak-0.9` now follows **mzPeak 0.9, Draft 6** (`HUPO-PSI/mzPeak-specification` @ `cf1db41`,
2026-11-29; before: `840ba4a`, 2026-09-30). Every archive of the current writer failed the previous release on
the stale bundled schemas alone. An archive written for an earlier draft no longer passes.

### Changed
- **Bundled specification artifacts re-synced.** All 12 JSON Schemas under `schema/json/` are the specification's
  again, byte for byte (two had been edited by hand). `tools/check_spec_pin.py` compares them with the pinned
  commit, runs in CI, and re-pins with `--update`.
- **PSI-MS snapshot 4.2.18** (was 4.1.257, which lacks `MS:1003870` index array). A term the pinned snapshot does
  not hold is no longer reported as "not a descendant": it cannot be placed, and `cv_terms_exist` warns.
- **Tables are found through the index** (`entity_type` + `data_kind`), never by member name, and signal columns
  through the array index. An archive that names its members differently is validated like any other.
- **Severity follows the specification**: error = a MUST is violated, warning = a SHOULD or an advisory rule.
  Raised to error: `index` contiguity, chunk order, CV term placement (`cv_term_placement_tables`,
  `cv_term_placement_metadata`; `contact_must` stays a warning, see `docs/cv-mapping-design.md`), an unknown major
  `metadata.version`.
- **Imaging profile as merged**: applies when `metadata.imaging.enabled` is true, and only then; the six checks
  of "What a validator checks".
- **Engine**: a malformed `mzpeak_index.json` is a finding, not exit code 2; encrypted Parquet (encrypted footer,
  or encrypted columns under a plaintext footer) is reported as info instead of aborting the process; large ZIP
  members are extracted under a neutral name (a member name with `..` could leave the temp directory); ZIP member
  names are read as UTF-8 with or without the language flag; `members_stored` also runs on remote archives; an
  exception inside an advisory rule is a warning; `--quick` says in the report how many rules it skipped; the
  `large_`, view and dictionary variants of string, binary and list are one type each.

- **Robustness and scale**: malformed index, array-index and table content gives findings, never "rule … raised …";
  a damaged member is reported by `member_checksum_sha512` and "could not read" findings; encrypted columns make
  the rules that need them stand down with an info finding; auxiliary arrays and chunk lists are read without
  their binary payload and in small batches (peak memory on a 4.9 GB archive 34 GB → 9 GB).
- **Where the specification is optional or its passages disagree, no error**: `number_of_data_points` of
  chromatograms and wavelength spectra (warning, absent or null not checked); null marking declared on wavelength
  spectra (warning); a CvMapping rule whose only candidate term is newer than the pinned CV (warning "cannot be
  verified"); an array of a type that an entry does not use (null or empty for it) is neither null marking nor a
  length mismatch; terms of a secondary namespace defined in a declared CV's file (PEFF in PSI-MS); integers
  written as `1.0`; `MS:1000576` (no compression) as a transform in the point layout.

### Added
- `array_index_valid` — every `data_arrays` / `peaks` table (wavelength spectra included): array index present
  and schema-valid, `prefix` against the table's group, paths and completeness, one layout family, entity index
  first / uint64 / `MS:1003870`, the four chunk roles exactly once, `data_type` / `array_type` / `unit` ancestry,
  time arrays in minutes, `data_processing_id` references, no obscuring transform in the point layout, null-marking
  transforms.
- `signal_arrays_ordered` — entity index ascending; ranked arrays in lexicographic order (any axis, any rank);
  chunks ascending with `chunk_end` < the next `chunk_start`; chunk encodings; parallel list lengths; null runs.
- `entity_keys` — `index` non-null and incrementing by 1 (a start other than 0: warning); `source_index`, signal entity index and
  `precursor_index` resolve; for all three entity types and the `products` tables.
- `key_column_first`, `columns_*` for all eleven metadata tables (defined columns and types, `opt_` prefix and
  column mapping for any other column, unique names, `parameters` and `auxiliary_arrays` shape).
- `members_listed`, `zip_member_flags`, `parquet_page_index`; in `index_files_present`: unique names and at most
  one member per `entity_type` + `data_kind`.
- `id_references` (ids unique, references resolve, from the schemas' `x-key-space` / `x-references`), `step_order`,
  RFC 3339 `start_time` with UTC offset, foreign keys from tables into the index
  (`data_processing_id`, `instrument_configuration_id`).
- `cv_list_declared` now covers every CURIE the archive writes (index, array indexes, term-marker values,
  parameters), not CV codes in column names.
- `per_*_data_points` / `per_spectrum_peaks` in both layouts and for chromatograms and wavelength spectra;
  `parameter_not_in_column_and_list`; `centroids_in_peaks_table`; auxiliary-array CURIE ancestry.
- `columns_provenance_signature`, `provenance_table_structure` — the key-less structure of the signature table.
- `cv_term_placement_prose` (`cv_mapping/prose_rules.json`).
- Per column: page index and statistics (`parquet_page_index`); no top-level column beside the layout group of a
  signal table; time columns in minutes by path (`time`, `scan_start_time`); `items` and `data_processing_id` of
  auxiliary arrays; `PARE` / ZIP-encrypted index reported as findings.
- Array index: `sorting_rank` 0 or below only on the entity index, the physical shape each buffer format implies, chunk_start / chunk_end / chunk_encoding entries copy the
  identity of chunk_values, every chunk_transform entry names its transform. Signal order: NaN in a ranked array,
  null runs across read batches. Child-CURIE columns hold a child (the term itself only for dissociation method and
  spectrum representation); `products.precursor_index` resolves; a group of the specification is a group; a canonical
  term under an `opt_` name (warning); a boolean marker forbids its term in the parameters list in every row; NaN in
  the index; required fields of auxiliary arrays; null signatures. cv_list completeness also covers standardized
  marker columns and auxiliary arrays.
- Not errors: CV-term columns promoted from parameters take any Parquet type (`metadata-tables.md`); notices about
  the validator's own CV snapshots are info; a mapping to an absent column is info; an empty provenance table;
  several `proprietary` members of one kind; a reference into a list the archive leaves empty (warning).

### Removed
- **The packed struct-facet metadata layout** of earlier drafts and its rules, column specs and fixtures
  (`columns_spectra_metadata` in its packed form, `*_split` twins, `facet_key_column_first`,
  `cv_inflection_*`, `cv_term_placement_imaging`, `cv_mapping/imaging_table_rules.json`, …).
- **Rules without a basis in the specification**: `intensity_nonneg_*`, `mz_finite_data`, `*_dtype_*`, the signal
  column specs (physical types and column names of data arrays are free), `imaging_coordinates_1based`,
  `imaging_positions_within_grid`, `imaging_marker`, the `coordinate_base` / `pixel_count` / absolute-offset
  checks, `imaging_mz_range_stored`, the four optical-image rules, the `metadata.sample_metadata` check, the
  seven `meta_*_valid` rules on Parquet-footer copies of the file-level metadata, `cv_list_schema_valid`
  (covered by the index schema), `spectrum_representation_not_null` (covered by term placement).
- The footer-counter rules are kept as **advisory** info findings (`advisory.rules.json`): the specification
  defines no footer counters, an absent key is never reported, and no counter rule is an error or a warning.
- Primitives no longer in the catalog: `cv_inflection`, `data_kind_facet`, `dtype_role`, `column_predicate`,
  `grouped_monotonic`, `index_contiguous`, `count_sum_equals_rows`, `grouped_count_equals`, `chunk_columns`,
  `chunk_bounds`, `column_order`, `column_not_all_null`, `imaging_coordinates`, `imaging_marker`,
  `imaging_position_columns`, `imaging_position_bounds`, `imaging_mz_range`, `member_exists`, `blob_hash`,
  `tiff_magic`, `image_index_entry`. The `MZP` vocabulary snapshot is no longer bundled.
- 124 rules → 99; 42 primitives → 54.

### Conformance review (catalog 1.21)
Results of a chapter-by-chapter review of the validator against Draft 6, in nine work packages.
- **Inside the chunks** — `chunk_contents` decodes every chunk encoding (none, delta, MS-Numpress linear, the linear
  and square-root grids) and checks order, bounds, lengths and null runs; `chunk_transform_columns` checks the
  transform columns' shape. Chunks stored only as Numpress or grid are now point-counted.
- **Provenance** — `provenance_signatures` checks each signature's CMS structure and recomputes the Digest Process;
  signature values and certificate chains are not verified. `provenance_table_structure` checks member rows against
  the archive and the Parquet footer.
- **Metadata tables** — every `parameters` list (groups and auxiliary arrays included) is checked for duplicates,
  value slots and JSON list values; `msn_precursor_chain`, `spectrum_representation_every_row`; column specs for
  chromatogram scans and wavelength precursors / selected ions / products; the wavelength scans table holds the
  columns wavelength-spectra.md lists plus the five spectrum scan attributes it leaves out; any other column, a
  child of a term the chapter lets the table supply included, needs `opt_` and a mapping; term-marker mappings
  without `term_marker: true` are errors.
- **New SHOULD warnings** — time-sorted index, `time` from the scans, empty `scan_windows`, sequential secondary
  indexes, precursor MS levels, co-isolation index, FAIMS ramps, recommended array names, `cv_list` uris naming a
  fixed release, CV term names, custom software names, SDRF sample names, source-file checksum and nativeID format,
  the imaging pixel size.
- **Changed checks** — `array_index_valid` (duplicate entries, full paths, `context`, data_type against the stored
  type, the parallel time column, CV release policy); `signal_arrays_ordered` (null marking per entity and chunk,
  zero runs, rank ties, uint64 above 2^63, the time column); MS:1003901 alone is no longer reported; ZIP64 headers,
  the column index, ECMA-262 schema patterns, real calendar dates; dot-files of an unpacked archive are members.
- **Engine** — a file that is no readable ZIP, a zip bomb or a damaged index is a finding (exit 1), not exit 2;
  remote mode uses the standard library only and reports host failures as exit 2; string_view / list_view /
  dictionary columns are read as plain types; a footer the Thrift reader cannot follow gives an info, not a process
  abort. On a 4.9 GB MS-Numpress archive: peak memory 9.4 GB → 2.2 GB; run time about doubles (50 s → 103 s),
  spent decoding its chunks.
- 26 rules and 19 primitives added (73 → 99 rules, 35 → 54 primitives); 402 fixtures; eight new unit-test files.
- On the 17 Draft-6 sample archives: no new kind of error; new warnings for converter deviations (time not sorted
  along the index, precursor MS level, CV term names, nativeID format).
- 0.9.25 (git `6fa62da`, imaging `mz_range` check, catalog 1.19) has no entry of its own: its check was removed with
  the Draft-6 imaging profile above.

### Second review (catalog 1.22)
Fixes of a second chapter-by-chapter review: 96 confirmed findings (13 P0, 24 P1, 51 P2, 8 P3) in five work
packages; 94 fixed, one not fixed (`run.start_time`, not checkable), one in part (uint64 widths of the secondary
index columns), see `docs/roadmap-full-conformance.md`.
- **No crash on hostile input**: a provenance row at offset 2^63 or 2^64 − 1, a ZIP whose entries need
  version 6.4, a damaged ZIP member, a provenance row over an encrypted column (a process abort before), a
  footer column path that is not UTF-8, an index with a byte order mark: findings now. pandas is no longer
  imported through pyarrow < 22. Remote reads stop at a member's declared size and check its CRC.
- **False errors removed**: encrypted MS-Numpress / grid columns, sorting ranks beyond 2^63, `buffer_format:
  index` on any array, grid chunks without a decoder (counted by `len(indices)`), a duplicate term in signal or
  provenance tables, nested groups mapped by their leaves, float columns holding NaN without a column index,
  0-row row groups, columns a newer minor `metadata.version` may define (warning), one member described twice
  (info), a term name or obsolete term under an older declared CV release (info), a run default into an empty
  list (warning), an upper-case IMS commit hash, an undeclared CV without a bundled snapshot in an archive
  that declares another such CV (warning).
- **MUSTs now enforced**: null pairs, MS:1003901 and three stored zeros in null-marked entities and chunks;
  ranked `chunk_secondary` lists; a null `chunk_values` in an MS-Numpress row; list-of-list chunk columns;
  secondary transform counts; group-typed opaque transforms; non-CURIE `grid_type`; references into empty lists;
  the derived-data content-reference to the last glob node; one content-type / message-digest attribute per
  SignerInfo; a used CV with an empty uri or version; null fields of auxiliary arrays and parameters; MSn chains
  across a precursor absent from the archive; an absent `activation` group; boolean markers false in every row;
  scan windows whose limits sit in their parameters; CURIEs the declared CV release does not hold; a column
  index for float columns; the 4 GiB ZIP offset wrap without ZIP64; segment order by provenance index value.
- **Downgraded where no keyword applies**: footer counters (info), row-group size above 500 MB (info, now
  500,000,000 bytes, its own rule `row_group_size`; catalog 1.23), an `index` column whose value varies within an
  entity (warning in both layouts; catalog 1.23), `index` not starting at 0 in metadata and provenance tables (warning), auxiliary-array
  counts (warning), chunk bound entries with another `buffer_priority` (warning), non-uint64 provenance
  integers (warning).
- **10 new rules (warnings)**: `defined_column_values`, `entity_kind_prefix`, `external_spectrum_usi`,
  `precursor_id_matches_index`, `wavelength_files_without_spectra`, `ion_mobility_frame_representation`,
  `ion_mobility_values_without_dimension` (heuristic for the spectra.md:209 MUST), `sourcefile_checksum_value`,
  `instrument_multi_analyzer_configurations`, `derived_source_files_listed`.
- **Scale**: CK1 (4.9 GB MS-Numpress) 98 s, 2.4 GB max RSS (base 97 s, 2.3 GB); a 1.1 GB single-row-group
  archive 13.3 → 4.9 GB; null marking streamed per entity (2·10^5 spectra 91 → 23 MB); `parameter_not_in_column_and_list`
  7.6 → 2.9 s on 10^7 spectra; 8000 glob signatures 13 s → 0.2 s; OIDs over 1024 bytes refused (27 s → 0.5 s).
- 99 → 110 rules, 54 → 61 primitives, 402 → 532 fixtures, 13 → 18 test files (`test_fix_*.py`).
- **Packaging and CI**: `boto3` is the `s3` extra (`pip install 'mzpeak-validator[s3]'`). CI tests the declared floor
  (Python 3.9, pyarrow 17, no pandas) in a `python:3.9-slim` container; `ubuntu-latest` no longer ships Python 3.9.
- On the 17 Draft-6 samples: the same errors; new warnings `derived_source_files_listed` (11 archives, the
  converter's mzML input is no source file) and `ion_mobility_frame_representation` (pasef.chunked). CK1 gains
  an error (590038 MS-Numpress chunks with a null `chunk_values`) and an `entity_kind_prefix` warning; its
  CV-name warnings become info.

### Tests
- `make_fixtures.py` builds Draft-6 archives: 402 fixtures (87 before), each the conformant base archive with one
  edit. `test_container.py` (ZIP, encrypted Parquet, `--quick`, row groups) replaces `test_layout.py`,
  `test_row_group_health.py`, `test_imaging_checks.py` and `test_conformance_checks.py`; `test_cv_mapping.py` is
  rewritten for the flat tables. `test_malformed.py`: every node of the index and of the array indexes replaced
  by a value of another type, every column replaced, dropped or duplicated — no run may raise.

## 0.9.24 — 2026-10-02 (rule-primitive catalog 1.18)

### Fixed (catalog 1.18)
- **`cv_term_placement_imaging` no longer warns on imaging archives that name their position columns as the
  imaging profile does.** The `cv_mapping` primitive built the set of terms in a facet from inflected column
  names alone (`scan.IMS_1000050_position_x`). The profile's columns are `scan.position_x` / `scan.position_y`,
  which carry `IMS:1000050` / `IMS:1000051` through `column_mapping` entries in the `files[]` entry of their
  table, so every packed-layout imaging archive with those names got "requires all of [position x, position y];
  missing: position x, position y" — as did all 31 packed imaging fixtures, which have used those names since
  0.9.23. A term now counts when a column of the facet carries it either way. A mapping counts only if its
  `path` names a column of the facet itself (`scan.position_x` — the columns the name route reads) that exists
  in the Parquet schema, and it names an accession; a mapping to an absent column, to a child of a nested list
  or struct (`scan.pix.position_x`), in another facet, or in another table's `files[]` entry counts for nothing,
  and neither does a term that appears only as a mapping's `unit`. The rule still warns on a packed imaging
  archive whose scan facet has neither, and when both columns are mapped to the same term. Catalog 1.18,
  because the behaviour of an existing primitive changed.
- **`cv_term_placement_tables` binds the same primitive and gains the same route.** A spectrum type declared
  through a boolean term-marker column that names a child term (`term_marker: true`, accession `MS:1000294`)
  is now seen. A term marker is a per-row flag, so it satisfies a required term but is not counted as an entry:
  an inflected spectrum type next to a boolean marker of a sibling type (`opt_calibration_spectrum`,
  `MS:1000928`) is not "matched by 2 entries", and the same holds for an inflected spectrum representation
  next to boolean centroid / profile markers. The primitive reads schema and index only, so a marker that is
  false on every row still counts as declaring its term, as an all-null inflected column does. Still not seen:
  a string term marker mapped to the parent `MS:1000559` (the spec's own form, child CURIEs as values) — the
  warning "missing: spectrum type" stays on such an archive.
- **The split layout is left to the imaging rules.** `cv_term_placement_imaging` evaluates the scan facet of
  `spectra_metadata`; mzpeak-convert writes positions to `spectra_metadata_scans.parquet`, where the rule does
  not run. On that layout `imaging_coordinates_1based` (no position columns) and `imaging_position_columns` (no
  mapping, or a mapping naming another term) already report these cases as errors, so the rule would only
  repeat them as warnings. Its `doc` says so. No finding on real converter output changes.
- 3 new fixtures (84 in total) and 74 new checks in `test_cv_mapping.py`.

### Added (catalog 1.17)
- **The remaining imaging profile checks** (spec PR #25, "What a validator checks" 2, 3, 6 and 7; catalog 1.17).
  A re-test for HUPO-PSI/mzPeak-specification#23 found three kinds of broken imaging archive that passed:
  - `imaging_position_columns` (error): `position_x`, `position_y` and, when present, `position_z` are integer
    columns, each with a `column_mapping` entry naming its term (`IMS:1000050` / `IMS:1000051` / `IMS:1000052`) in
    the `files[]` entry of the table that holds them. A column under an earlier draft's name
    (`opt_IMS_1000050_position_x`, as mzpeak-convert 0.15.0 wrote it) is held to the same and gets a warning
    for the name. Schema-only, so it runs under `--quick`.
  - `imaging_ims_cv_pinned` (error): an imaging archive declares `IMS` in `cv_list` with a uri of the form
    `https://raw.githubusercontent.com/imzML/imzML/<commit hash>/imagingMS.obo`, with a 40-character hash. A uri
    on a branch (`refs/heads/master`, `/master/`) is reported as such, and so is a uri that names the commit
    in another form (http, a fork, `github.com/.../blob/`). The corpus archives written by mzpeak-convert 0.15.0
    carry the branch uri and now fail.
  - `imaging_positions_within_grid` (error): no position exceeds the declared pixel counts (`IMS:1000042` /
    `IMS:1000043` in the scan settings, `metadata.imaging.pixel_count`, `z` included). A grid that is not fully
    sampled passes, whether its counts are `declared` or `observed_max`: an archive that mzpeak-convert filters
    from an `observed_max` archive (`in.mzpeak --rt ...`) keeps the source grid and the marker while its largest
    positions shrink. A data scan, skipped by `--quick`.
- **Length units other than micrometre (`imaging_length_unit_micrometre`, warning).** The profile accepts any unit
  of length for pixel size, max dimension and absolute position offset and recommends micrometre; another length
  unit, such as the centimetre accession some imzML writers attach to micrometre values, is now a warning. A
  missing or non-length unit stays the error of `imaging_grid_settings`.
- 13 new fixtures (81 in total) and `test_imaging_checks.py`.

### Changed (catalog 1.17)
- The imaging fixtures carry what the profile requires of them: column mappings for their position columns and
  the commit-pinned IMS uri.
- **A pixel position column is one by its full name**: `position_x` / `position_y` / `position_z`, or an earlier
  draft's `IMS_1000050_position_x` / `opt_IMS_1000050_position_x`. Until now any scan column whose name ended in
  `position_x` counted, so a column such as `stage_position_x` marked the archive as imaging and was held to the
  position rules (counted from 1, paired, and with 1.17 mapped, integer and inside the grid). No archive in the
  corpus has such a column.

### Added (catalog 1.16)
- **Member checksums (`member_checksum_sha512`, error).** Every `files[]` entry that declares a `checksum` has its
  member's bytes rehashed with SHA-512 (streamed) and compared (conformance.md, Basic Integrity). The adversarial
  review of 2026-09-30 found the converter's rewrite lane writing stale digests that the validator passed.
  `--quick` rehashes members up to 32 MB only and reports how many larger ones it skipped.
- **Imaging profile checks** (spec PR #25, "What a validator checks" 1–5, 7, 8): `imaging_marker` (position
  columns without `metadata.imaging.is_imaging: true`, or a `coordinate_base` other than 1);
  `imaging_positions_paired` (`position_x`/`position_y` both set or both null in every row, at least one positioned
  scan); `imaging_coordinates_1based` now also requires `position_z >= 1`; `imaging_grid_settings` (exactly one
  scan-settings entry with integer `IMS:1000042`/`IMS:1000043` >= 1, a length unit on pixel size, max dimension
  and absolute position offset, `metadata.imaging.pixel_count` equal to the scan settings); `image_files_entry`
  (warning: embedded images listed in `files[]` as `image`/`other`).
- **Written CV terms exist (`cv_terms_exist`, warning).** Accessions and units in `mzpeak_index.json`, array-index
  CURIEs in Parquet footers and, outside `--quick`, the values of string term-marker and `grid_type` columns are
  checked against the pinned MS/UO/IMS/MZP snapshots; each missing or obsolete term is reported once with the CV,
  the pinned and the declared version. On converter v0.16.0 output it flags the timsTOF `grid_type` values
  `MS:9999001`/`MS:9999002` and the obsolete `MS:1000843` carried over from the imzML example files.
- Imaging fixtures carry the pixel-grid scan settings the profile requires; 15 new fixtures and
  `test_conformance_checks.py`.

## 0.9.23 — 2026-09-30 (rule-primitive catalog 1.15)

### Fixed
- `imaging_coordinates` and imaging detection accept the pixel position columns under the names the imaging
  profile gives them, `position_x` / `position_y` (HUPO-PSI/mzPeak-specification#24, merged 2026-09-30). The rule
  looked only for the inflected `IMS_1000050_position_x`, so a conformant imaging archive — mzpeak-convert writes
  the spec names from its next release — failed with "missing position_x and/or position_y column". The older
  names (`IMS_1000050_position_x`, `opt_IMS_1000050_position_x`) are still accepted. The imaging fixtures now use
  the spec names.

### Changed
- The bundled MZP vocabulary snapshot is 0.2.0 (10 terms, the converter's `cv/mzpeak.obo` at tag
  `mzp-cv-0.2.0`); 0.1.0 had MZP:1000001–5 only, while timsTOF archives use MZP:1000008–10.

## 0.9.22 — 2026-09-26 (rule-primitive catalog 1.15)

### Fixed
- `column_mapping_valid` no longer rejects string term-marker columns. The spec (HUPO-PSI/mzPeak-specification
  `d0c16b3`, docs/layouts/metadata-tables.md and the `term_marker` description in schema/mzpeak_index.json) defines
  two kinds: a boolean column marking presence of a value-less term (e.g. `opt_calibration_spectrum`, MS:1000928),
  and a string or large-string column whose values are CURIEs of a child of the mapping's accession
  (e.g. `spectrum_representation`, MS:1000525). The rule used to accept only the first, so every archive written by
  mzpeak-convert 0.14.0 failed with three errors (`spectrum_representation`, `spectrum_type`, `chromatogram_type`)
  although it is conformant. Those archives now pass.

### Changed
- A string term-marker column's values are now checked outside `--quick`: a value that is not CURIE-shaped, or a
  CURIE that is not an `is_a` descendant of the mapping's accession, is an error. A value or accession absent from
  the pinned CV snapshots is a warning, since it cannot be verified.
- A term marker of any other type (e.g. an integer column) is still an error.
- New fixtures `pass/term_marker_string_child` and `fail/term_marker_string_nonchild`.
