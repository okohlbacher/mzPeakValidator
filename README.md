# mzPeakValidator

[![CI](https://github.com/okohlbacher/mzPeakValidator/actions/workflows/ci.yml/badge.svg)](https://github.com/okohlbacher/mzPeakValidator/actions/workflows/ci.yml)

A first, **language-independent-by-design** validator for the [mzPeak](https://github.com/HUPO-PSI/mzPeak) mass-spectrometry file format.

Validation is driven by a **versioned profile** (JSON Schemas + pinned controlled-vocabulary snapshots + a declarative rule set). A small engine implements the rule-*primitive* catalog; the rules themselves are data, so any language can reproduce the same verdicts. See [`docs/validation-design.md`](docs/validation-design.md).

## Install

```bash
pip install git+https://github.com/okohlbacher/mzPeakValidator.git   # from GitHub
# or, from a clone:
pip install .            # regular install
pip install -e .         # editable (development)
```

Dependencies (`pyarrow>=17`, `numpy`, `jsonschema>=3`) are pulled in automatically. The versioned
profile bundle (CV snapshots + CvMapping files + schemas + rules) ships **inside** the package, so a
plain `pip install` is fully self-contained — no separate data download. Installing
provides the `mzpeak-validate` console command.

## Use

```bash
mzpeak-validate <archive.mzpeak | unpacked_dir/> [options]
# equivalently, without the installed console script:
python -m mzpeak_validator <archive.mzpeak | unpacked_dir/> [options]
```

Arguments and options:

| Argument / option | Meaning |
|---|---|
| `<archive>` (required) | a `.mzpeak` ZIP file, an unpacked archive directory, or an `http(s)://` / `s3://` URL of a ZIP (read with Range requests; `s3://` needs the `s3` extra: `pip install 'mzpeak-validator[s3]'`) |
| `--quick` | skip full-column data scans (the heavy `DATA_SCAN` rules); index, schema and footer checks still run |
| `--medium` | keep every column a rule reads in memory for the whole run, so later rules do not read it again; a few small metadata columns named by rule params are read in parallel up front. Uses about the uncompressed size of the scanned columns in RAM (about 1.7x the default peak on a 1 GB archive) for a small speed-up |
| `--json FILE` | write the full machine-readable JSON report to `FILE` |
| `--log FILE` | write the human-readable findings (the errors/warnings/info lines printed to the console) to `FILE` |
| `--profile DIR` | force a specific profile directory, overriding version resolution |
| `--profiles-dir DIR` | root directory holding the `mzpeak-<version>/` profiles (default: the bundled profiles) |

Exit codes: `0` = no errors, `1` = at least one error-level finding (a file that is no readable ZIP, or a
damaged index, is a finding too), `2` = engine failure (the path cannot be read, a remote host fails, a remote
URL is an unpacked prefix rather than a ZIP, or a dependency is missing).

Examples:

```bash
mzpeak-validate sample.mzpeak                          # validate, human-readable summary to stdout
mzpeak-validate sample.mzpeak --json report.json       # also write the full JSON report
mzpeak-validate big.mzpeak --quick --log findings.log  # metadata-only, save findings to a file
```

Programmatic use:

```python
from mzpeak_validator import run
report = run("archive.mzpeak")        # -> dict (verdict, summary, findings, ...)
```

**Profile selection.** `--profile` wins; else the archive's `mzpeak_index.json` →
`metadata.version` (`MAJOR.MINOR.PATCH`) selects the bundled `mzpeak-<major.minor>` profile; else
the **latest known profile** is used with a warning. A major version newer than every bundled
profile is an error (an incompatible version), and the archive is still checked against the latest.

## Layout

```
mzpeak_validator/            # the installable package
  __init__.py                # public API (run, main, ...) + console entry point
  __main__.py                # `python -m mzpeak_validator`
  core.py                    # the engine (rule-primitive catalog)
  profiles/
    mzpeak-0.9/
      profile.json           # manifest: versions + artifacts + catalog version
      cv/                    # pinned OBO snapshots (psi-ms, imagingMS, uo)
      cv_mapping/            # the spec's PSI CvMapping files (CV term placement) + prose_rules.json
      schema/json/           # the spec's JSON Schemas, byte for byte
      schema/tables/         # column specs of the metadata tables (defined columns, types, CV terms)
      rules/                 # declarative rules: structural / container / metadata / cv / semantic / numeric / imaging / advisory
pyproject.toml               # packaging metadata + console script
make_fixtures.py             # (dev) generate tiny pass/fail conformance fixtures
smoke_test.py                # (dev) fixtures + a real-.mzpeak corpus (env MZPEAK_CORPUS)
test_*.py                    # (dev) unit tests: ZIP container / encryption / CvMapping logic / malformed input /
                             #   consistency of rule files, fixtures, docs and the command line
tools/check_spec_pin.py      # (dev) bundled spec artifacts == the pinned spec commit (--update to re-pin)
docs/validation-design.md    # the design (profiles, primitive catalog, auto-repair, formats)
docs/profiles/               # generated per-profile reference pages (checks + rule structure)
docs/gen_profile_page.py     # regenerates a profile reference page from its bundle
```

## What it checks (mzpeak-0.9)

> **Full per-profile reference:** [`docs/profiles/mzpeak-0.9.md`](docs/profiles/mzpeak-0.9.md) —
> every rule (id / primitive / severity / recovery / what it checks), the primitive param
> contracts, and the column schemas. Index of all profiles: [`docs/profiles/`](docs/profiles/README.md).

The profile is keyed to **mzPeak 0.9, Draft 6** (`HUPO-PSI/mzPeak-specification` @ `cf1db41`); 110 rules.
An **error** is a violated MUST of the specification, a **warning** a SHOULD (or a heuristic for a MUST whose
condition the archive does not record), an **info** finding what was looked at or left out and advisory notes
no keyword backs; warnings and info never change the verdict.

- **Structure** — the index is UTF-8 JSON and lists every member; member names and `entity_type` +
  `data_kind` pairs are unique; tables open as Parquet; every signal table carries a consistent array
  index (layout family, entity index first, units, time in minutes); metadata tables have their key
  column first and only columns the specification defines or that carry the `opt_` prefix and a column
  mapping (a warning only when `metadata.version` is a newer minor version, which MAY define the column);
  Parquet data kinds open as Parquet under every `entity_type` but `proprietary`; an `entity_type` /
  `data_kind` of the archive's own carries a prefix (warning). Tables are found through the index, never by
  file name.
- **Container** — ZIP members stored, unencrypted, named in UTF-8, ZIP64 headers where a member needs them;
  SHA-512 checksum of every member; Parquet page index, column index and column statistics (a float column
  that holds NaN needs no column index; empty row groups are skipped).
- **Index metadata** — the specification's JSON Schemas (bundled byte for byte, patterns with their
  ECMA-262 meaning), unique ids and resolving references (a run default into an empty list: warning), step
  order, column mappings and term markers (a marker mapping without `term_marker: true` included); SHOULDs:
  controlled parameter names equal the CV's names, custom software named, sample names found in the SDRF,
  source-file checksum (with a value) and nativeID format, derived files listed as source files, two
  instrument configurations for a multi-analyzer instrument.
- **Controlled vocabularies** — every CV used is declared in `cv_list` (also in nested `parameters`
  lists and auxiliary arrays); a `cv_list` uri names a fixed release (warning); written terms exist in the
  pinned snapshot (warning); **term placement** by the specification's PSI CvMapping files, for the
  metadata tables and the index metadata — see [`docs/cv-mapping-design.md`](docs/cv-mapping-design.md).
- **Keys, order, counts** — `index` / `source_index` / `precursor_index` and the signal tables' entity
  index (an `index` that does not start at 0: warning); ranked arrays in lexicographic order; chunks ascending and non-overlapping; **inside the chunks**
  (every chunk encoding decoded: delta, MS-Numpress linear, the linear and square-root grids) order,
  bounds and lengths; the shape of chunk_transform columns; null marking per entity and per chunk; the
  parallel time column; declared point counts against the stored points in both layouts; auxiliary
  arrays; every `parameters` list (groups and auxiliary arrays included): parameters not written twice,
  one value slot, list values as JSON; the MSn precursor chain; the spectrum representation in every
  row. SHOULDs: time-sorted index, `time` from the scans, empty `scan_windows` lists, sequential secondary
  indexes, precursor MS levels, co-isolation, FAIMS ramps, the recommended array names, scan polarity
  values and unique chromatogram ids, USIs for external spectrum references, `precursor_id` matching
  `precursor_index`, the ion-mobility frame representation, an ion-mobility dimension for separately acquired
  values (heuristic).
- **Imaging profile** — when `metadata.imaging.enabled` is true: the six checks of the profile's
  "What a validator checks" (every occurrence of a grid term), and its recommendations of micrometre and of
  a pixel size for the pixel grid (warnings).
- **Provenance** — the structure of the signature table, each signature's CMS structure (signed-data,
  SHA-512, an accepted signature algorithm, the signed attributes) and its message digest against the
  recomputed Digest Process. Signature values and certificate chains are not verified.
- **Advisory** — an entity split across row groups (a SHOULD: warning); the row-group size guidance and
  the footer counters of the reference writer (info), marked as advisory.

Encrypted Parquet (an encrypted footer, or encrypted columns under a plaintext footer) is no error:
it is reported as an info finding and left out of the checks that would need the key.

Findings carry an example offending value/row; identical messages are collated and per-rule volume is
capped so a single rule can't flood the log.

## Test

```bash
python smoke_test.py                 # the fixtures (pass and fail cases) + a real-file corpus if present
MZPEAK_CORPUS=/path/to/dir_of_mzpeak python smoke_test.py
python test_container.py && python test_cv_mapping.py && python test_cv_mapping_json.py
python test_malformed.py             # malformed index / array index / tables: findings, never an exception
python test_consistency-tests.py     # every rule has a fixture; rule files match the engine; doc counts; CLI exit codes
python test_engine-scale.py && python test_index-container.py && python test_metadata-cv.py && python test_signal-point.py
python test_chunk-decode.py && python test_tables-params.py && python test_tables-should.py && python test_imaging-provenance.py
python test_fix_container.py && python test_fix_signal.py && python test_fix_chunk.py && python test_fix_tables.py && python test_fix_metadata.py
```

## Status / scope

mzPeak is pre-1.0; this validator follows the specification draft named above and is re-pinned as the
specification moves (`python tools/check_spec_pin.py --update` after changing the commit in
`profile.json`, then review the rules against the spec diff). Archives written for an earlier draft
do not pass.

Not checked:

- signature values, certificates and chains of trust of the provenance signatures, and the verifier's
  derived-data steps;
- term placement per row — it is evaluated per table (per row only for the spectrum representation);
- remote unpacked directories (remote mode reads ZIP archives only; an unpacked prefix ends with exit 2);
- SHOULD-level statements without a rule, listed in [`docs/roadmap-full-conformance.md`](docs/roadmap-full-conformance.md).

Auto-repair (`repair --safe` etc.) is specified in the design doc but not implemented.
