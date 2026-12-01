# CLAUDE.md — mzPeakValidator

A **language-independent-by-design** validator for the **mzPeak** mass-spectrometry file format
(HUPO-PSI's Parquet-in-ZIP successor to mzML). Validation is driven by a versioned **profile** (the
specification's JSON Schemas and CvMapping files + pinned CV OBO snapshots + declarative rules); a
small Python engine implements a **rule-primitive catalog**. Rules are *data*, so any language can
reproduce identical verdicts.

- GitHub: `okohlbacher/mzPeakValidator` (public). User-facing intro: [README.md](README.md). Design: [docs/validation-design.md](docs/validation-design.md). Every rule: [docs/profiles/mzpeak-0.9.md](docs/profiles/mzpeak-0.9.md) (generated).
- The profile follows **mzPeak 0.9, Draft 6**: `HUPO-PSI/mzPeak-specification` @ `cf1db4162920b1109f8707ad3b804d870779e280` (`profile.json`'s `mzpeak_spec.commit` is the authority). mzPeak is pre-1.0: an archive written for an earlier draft does not pass.

## Commands

```bash
pip install -e .                                                  # editable dev install; gives the `mzpeak-validate` script
mzpeak-validate <archive.mzpeak|dir/> [--json out.json] [--log findings.log] [--quick] [--medium] [--profile DIR] [--profiles-dir DIR]
python -m mzpeak_validator <archive.mzpeak|dir/> ...              # equivalent, no console script needed
python smoke_test.py                                              # MUST stay green before any commit
python test_container.py; python test_cv_mapping.py; python test_cv_mapping_json.py; python test_malformed.py
python test_consistency-tests.py                                  # rule files vs catalog, every rule has a fixture, doc counts, CLI
python test_engine-scale.py; python test_index-container.py; python test_metadata-cv.py; python test_signal-point.py
python test_chunk-decode.py; python test_tables-params.py; python test_tables-should.py; python test_imaging-provenance.py
python test_fix_container.py; python test_fix_signal.py; python test_fix_chunk.py; python test_fix_tables.py; python test_fix_metadata.py
MZPEAK_CORPUS=/dir/of/mzpeak python smoke_test.py                 # point the real-file corpus elsewhere
python make_fixtures.py [out_dir]                                 # materialise fixtures to inspect them
python tools/check_spec_pin.py [--update] [--spec CHECKOUT]       # bundled spec artifacts == the pinned commit
python docs/gen_profile_page.py mzpeak_validator/profiles/mzpeak-0.9 > docs/profiles/mzpeak-0.9.md
```

- Exit codes: `0` no errors, `1` ≥1 error-level finding (a file that is no readable ZIP, a zip bomb or a damaged index is a finding too), `2` engine failure (the path cannot be read, a remote host fails, a remote URL is an unpacked prefix rather than a ZIP, or pyarrow >= 17 / numpy / jsonschema is missing).
- `--quick` skips the `DATA_SCAN` primitives (whole-column reads); index, schema and footer checks still run. The smoke test uses it for corpus files >50 MB. `--medium` keeps every column read in the `column()` cache for the whole run instead of clearing it after each rule; only the (file, column) params of `DATA_SCAN` rules (7 small metadata columns in mzpeak-0.9) are prefetched in parallel, signal columns load lazily and stay in memory (about 1.7x the default peak on a 1 GB archive, a few percent faster).
- `smoke_test.py` is the regression gate: 532 fixtures (pass and fail cases), each reaching its expected verdict and tripping the named rule, plus whatever real `.mzpeak` corpus it finds. `test_consistency-tests.py` requires every rule to be some fixture's expected rule, and a PASS fixture to warn only as its expectation says. The five `test_fix_*.py` files hold the unit tests of the second review's fixes.

## Architecture

- **`mzpeak_validator/core.py`** — the engine: `Archive` (a `.mzpeak` ZIP, an unpacked dir or a remote URL; Parquet schemas/columns and raw members), `Profile` (manifest + rules + column specs + JSON Schemas + CV snapshots), `Report` (collates findings), the `PRIMITIVES` dict (61 primitives), `run()`/`main()`.
- **`mzpeak_validator/profiles/mzpeak-0.9/`** — the profile bundle (shipped inside the package):
  - `profile.json` — manifest: spec commit, `rule_primitive_catalog`, `artifacts[]`.
  - `cv/` — pinned OBO snapshots: `psi-ms.obo.gz` (4.2.18), `imagingMS.obo`, `uo.obo`.
  - `schema/json/` — the specification's `schema/*.json`, **byte for byte**. Never edit them here; re-pin with `tools/check_spec_pin.py --update`.
  - `schema/tables/*.columns.json` — per metadata table: the columns the specification defines, their logical types, CV terms (`accession`, `term_marker`) and groups. `closed: true` = any other column must start with `opt_` and have a column mapping. A spec may serve several tables (`also`).
  - `cv_mapping/` — `table_rules.json`, `semantic_rules.json`, `cv_mapping_rule.schema.json` from the specification (byte for byte) + `prose_rules.json` (ours: placement the prose requires and the spec's files leave out — not placement they state at a weaker level, such as the precursor isolation window: MUST in spectra.md:267, MAY in `table_rules.json`; the weaker reading binds).
  - `rules/{structural,container,metadata,cv,semantic,numeric,imaging,advisory}.rules.json` — 109 rule instances. `advisory` = not conformance: the reference writer's footer counters and the row-group size guidance are info, an entity split across row groups (a SHOULD) a warning.
- **`make_fixtures.py`** — `base()` builds one conformant archive (point or chunk layout; optional imaging / chromatograms / wavelength spectra); every case is that archive with one edit. Expectations sit beside the archive (`<name>.expected.json`: `verdict`, the error `rule`, a `warn_rule`, an `info_rule` of an info-severity rule, a `quiet_rule` that must not fire), not in it: every member must be listed in the index. A few cases are ZIP files or rewrite `spectra_data` in row groups (`packed()`), for what a directory cannot hold.

**How a validation runs:** `run()` opens the `Archive`, resolves a `Profile`, then calls `PRIMITIVES[rule.primitive](archive, rule, report, params)` per rule. Each primitive self-gates (no-ops when its table or column is absent).

**Tables are found through the index.** Rules name tables logically (`spectra_data`, `chromatograms_metadata_precursors`, `provenance_signature`); `Archive._fname` resolves the name to the member with that `entity_type` + `data_kind`, whatever the member is called. Nothing is guessed from file names. Signal columns are found through the array index (`<entity_type>_array_index` in the Parquet key-value metadata).

**Profile resolution** (`resolve_profile`): `--profile` wins → else `metadata.version` selects `profiles/mzpeak-<major.minor>/` → else the latest profile with a warning. A major version above every profile is an error finding.

**Severity:** `error` = a MUST / MUST NOT of the specification is violated; `warning` = a SHOULD (or a heuristic for a MUST whose condition the archive does not record); `info` = what was looked at or left out, and advisory notes no keyword backs (footer counters, row-group size). Never raise an error for something the specification does not require, and never for a convention of one writer.

**Findings:** messages name the member, the offending value and row. Identical messages collate to `(xN)`; per-rule volume caps at `MAX_PER_RULE = 25`.

## Amending rules (the common case — no code change)

Each `rules/*.rules.json` opens with an `about` block (purpose, spec basis, a per-primitive param contract); every rule has a `doc`. The engine reads only `id`, `primitive`, `severity`, `recovery`, `params`, `fix`.

To add or adjust a check: copy a rule and edit its `params`. To change which columns a table may hold: edit `schema/tables/*.columns.json`. To accept a new CV: add its OBO as a `cv` artifact in `profile.json`. Then regenerate the profile page.

## Following the specification

When the specification moves: set `mzpeak_spec.commit` in `profile.json`, run `python tools/check_spec_pin.py --update`, then read the spec diff (`docs/**`, `schema/**`) against the rules and column specs — renamed keys and columns, changed requiredness, new entity types and data kinds, changed MUST/SHOULD levels. A stale bundled schema makes every current archive fail; CI runs `check_spec_pin.py`.

## Adding a primitive (catalog change)

1. Write `p_<name>(ar, rule, rep, params)` in `core.py` and register it in `PRIMITIVES`. `run()` injects `_quick`, `_schema_store`, `_index_schema`, `_cv`, `_cv_isa`, `_cv_obsolete`, `_cv_versions`, `_cv_names`, `_cv_types`, `_columns_all` into `params`, and `_columns` and `_newer_minor` (columns_present; the declared minor version when it is newer than the profile's), `_schema` (json_schema, array_index, id_references, foreign_key, provenance_table) or `_mapping` (cv_mapping, cv_mapping_json) where a primitive takes it.
2. If it reads whole columns, add it to `DATA_SCAN` so `--quick` skips it.
3. Bump `CATALOG_VERSION` and the profile's `rule_primitive_catalog` together (currently `1.22`; the engine warns on mismatch). A behaviour change of an existing primitive takes a new catalog number too.
4. Add a fail and a pass fixture in `make_fixtures.py`, describe the primitive in the rule file's `about.primitives`, keep `smoke_test.py` and `test_consistency-tests.py` green (it fails while a rule is no fixture's expected rule, or the counts in README.md / this file are stale).

## Facts about mzPeak worth keeping (Draft 6)

- **Archive** = ZIP (members stored) or directory: Parquet tables + `mzpeak_index.json` = `{files: [{name, entity_type, data_kind, checksum, column_mapping, parameters}], metadata: {version, cv_list, file_description, instrument_configuration_list, software_list, data_processing_method_list, run, …}}`. `metadata` is open; a profile is declared with `metadata.<namespace>.enabled`.
- **Metadata tables are flat**, one per `data_kind`: `metadata` (first column `index`), `scans` / `precursors` / `selected_ions` / `products` (first column `source_index`). Columns have plain names; a term is carried by a defined column, by a `column_mapping` entry, by a term-marker column (boolean, or a string of child-term CURIEs) or in the `parameters` list. The packed struct-facet layout of earlier drafts (`spectrum` / `scan` / … structs with `MS_1000511_…` names) is gone.
- **Signal tables** (`data_arrays`, `peaks`) hold one group, `point` or `chunk`, described by the array index. The entity index (`<entity_type>_index`, uint64, `buffer_format: index`, sorting rank 0) is the first column; the main axis has sorting rank 1. Order is lexicographic over the ranks.
- **Nulls are legitimate.** Null marking writes null m/z + intensity pairs; a count may be null (= 0). Keys never are.
- **Physical types are free.** The specification fixes no width for m/z or intensity; only logical classes are checked, and the `large_` / dictionary variants of a type are the same type. Exceptions: the signal entity index is uint64 (a MUST); the provenance table's integer columns warn when they are not uint64. Other `(uint64)` annotations of metadata columns are read as "an integer".
- **The Imaging profile leaves the coordinate base open**: positions need not start at 1, and the pixel counts do not bound them. Optical images are not part of the profile.
- **Footer counters** (`spectrum_count`, `spectrum_data_point_count`, …) are a convention of mzpeak-convert, not of the specification: advisory info only.
- **Encrypted Parquet is conformant.** pyarrow aborts the process when asked for the column-chunk metadata of an encrypted column, so `Archive.encrypted()` reads the footer's Thrift itself (every row group, fields in any order, its row-group and column counts cross-checked with pyarrow's; a footer it cannot follow yields no column-chunk metadata at all, and an info finding) and `Archive.chunks()` / `fields()` leave those columns out. Never call `row_group(i).column(j)` directly.
- **Untrusted input is contained.** Member names come from the archive: `Archive._contained()` refuses escapes in directory mode, stored ZIP members are read in place with positional reads (a compressed one is inflated into an unnamed temp file), and `__init__` refuses high-inflation ZIPs as a finding. Data helpers hand rules plain Arrow types (`_plain`: string_view, list_view and dictionary columns converted). The index, the array indexes and the table schemas are untrusted too: primitives read them through `_files()`, `_entry_mappings()`, `_ai_entries()` and check a column's logical type before computing on it, so malformed input gives findings, not "rule … raised …" (`test_malformed.py`).

## Conventions & gotchas

- **Keep `smoke_test.py` green** before committing; it is the cross-language verdict gate.
- **Commit/push only when asked.** `gh` is authenticated as `okohlbacher`; default branch `main`.
- **PUSH ALLOWLIST — hard rule.** The ONLY remote you may `git push` to is **`github.com/okohlbacher/mzPeakValidator`**. **NEVER** push to any other remote (e.g. the sibling `okohlbacher/mzML2mzPeak`, or any fork/upstream) unless the user *explicitly and interactively authorizes that specific push in the moment* — and even then, **warn first** and get confirmation before pushing. A generic "commit and push" applies to **this repo only**; for any other repo, stop and ask. Local commits in another repo may be fine, but the push is gated.
- Requires Python ≥ 3.9, pyarrow ≥ 17, jsonschema ≥ 3 (`pyproject.toml`). Parquet fixtures need `write_page_index=True`: pyarrow does not write the page index by default, and the specification requires it.
- The example `.mzpeak` corpus is **git-ignored** and lives at `~/Claude/mzPeak/data/`; `smoke_test.py` and `validate_everything.py` default to it. A fresh clone runs all fixtures self-contained.

## Open items

1. **Provenance signatures** — the CMS structure and the digests are checked; signature values, certificates and chains of trust are not verified, nor are the verifier's derived-data steps (provenance.md:194-196, :236-242).
2. **Term placement per row** — `cv_mapping` judges a table; per row only the spectrum representation (`spectrum_representation_every_row`).
3. **Auto-repair** — designed (design doc §4), not implemented.
4. **Profile content-addressing** — the `sha256` fields of `profile.json` are `null`.
5. **Smaller gaps** — see `docs/roadmap-full-conformance.md` (Open).
