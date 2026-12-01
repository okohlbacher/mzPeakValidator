#!/usr/bin/env python3
"""Generate tiny mzPeak conformance fixtures (spec 0.9 Draft 6; one broken rule per fail case).

`build_all(out_root)` writes unpacked-directory archives under out_root/{pass,fail}/<name>/ and,
beside each, <name>.expected.json: {"verdict", "rule", "warn_rule", "quiet_rule"} (beside, not
inside: every member of an archive must be listed in its index). Each case is the conformant base
archive `base()` with one edit. Used by smoke_test.py (into a temp dir); run directly to
materialise them for inspection.
"""
import copy, hashlib, io, json, os, shutil, struct, zipfile
import pyarrow as pa, pyarrow.compute as pc, pyarrow.parquet as pq

IMS_URI = "https://raw.githubusercontent.com/imzML/imzML/2c28b05ca297430303627d8c7d192cac1a2b1374/imagingMS.obo"
CV_MS = {"id": "MS", "full_name": "PSI-MS", "version": "4.2.18",
         "uri": "https://raw.githubusercontent.com/HUPO-PSI/psi-ms-CV/v4.2.18/psi-ms.obo"}
CV_UO = {"id": "UO", "full_name": "Unit Ontology", "version": "2026-01-16",
         "uri": "http://purl.obolibrary.org/obo/uo/releases/2026-01-16/uo.obo"}
CV_IMS = {"id": "IMS", "full_name": "Imaging MS", "version": "1.1.0", "uri": IMS_URI}

PARAM = pa.struct([("value", pa.struct([("integer", pa.int64()), ("float", pa.float64()),
                                        ("string", pa.large_string()), ("boolean", pa.bool_())])),
                   ("accession", pa.string()), ("name", pa.large_string()), ("unit", pa.string())])
PARAMS = pa.large_list(PARAM)

def param(accession, name, **value):
    """A parameters-list entry; value as integer= / float= / string= / boolean=."""
    return {"value": {"integer": None, "float": None, "string": None, "boolean": None, **value},
            "accession": accession, "name": name, "unit": None}

def entry(entity, path, array_type, name, data_type, unit, fmt, rank=None, transform=None):
    return {"context": entity, "path": path, "data_type": data_type, "array_type": array_type, "array_name": name,
            "unit": unit, "buffer_format": fmt, "transform": transform, "data_processing_id": None,
            "buffer_priority": "primary", "sorting_rank": rank}

def signal(entity, index, axis, intensity, axis_name="mz", axis_type=("MS:1000514", "m/z array", "MS:1000040"),
           layout="point", null_marked=False):
    """A data_arrays / peaks table with its array index. point: one row per value. chunk: one chunk per
    run of equal index, values stored as they are (MS:1000576); the bounds are the first and last non-null
    coordinates, and chunk_values leaves out the start point (chunked-layout.md, Basic encoding) — unless
    the chunk opens with a null: then chunk_values opens with that null and holds the start itself
    (chunked-layout.md:146-149 and its null_delta_encode / null_delta_decode)."""
    acc, name, unit = axis_type
    idx = f"{entity}_index"
    head = entry(entity, f"{layout}.{idx}", "MS:1003870", "index array", "MS:1000522", None, "index", 0)
    tail = lambda fmt, rank=None: entry(entity, f"{layout}.intensity", "MS:1000515", "intensity array", "MS:1000521",
                                        "MS:1000131", fmt, rank)
    ax = lambda col, fmt, rank=None: entry(entity, f"{layout}.{col}", acc, name, "MS:1000523", unit, fmt, rank)
    if layout == "point":
        tbl = pa.table({"point": pa.StructArray.from_arrays(
            [pa.array(index, pa.uint64()), pa.array(axis, pa.float64()), pa.array(intensity, pa.float32())],
            names=[idx, axis_name, "intensity"])})
        entries = [head, ax(axis_name, "point", 1), tail("point")]
    else:
        groups = sorted(set(index))
        rows = [[i for i, g in enumerate(index) if g == k] for k in groups]
        first = [next((i for i in r if axis[i] is not None), r[0]) for r in rows]
        last = [next((i for i in reversed(r) if axis[i] is not None), r[-1]) for r in rows]
        tbl = pa.table({"chunk": pa.StructArray.from_arrays(
            [pa.array(groups, pa.uint64()),
             pa.array([axis[i] for i in first], pa.float64()), pa.array([axis[i] for i in last], pa.float64()),
             pa.array([[axis[i] for i in (r[1:] if f == r[0] else r)] for r, f in zip(rows, first)], pa.large_list(pa.float64())),
             pa.array(["MS:1000576"] * len(rows), pa.string()),
             pa.array([[intensity[i] for i in r] for r in rows], pa.large_list(pa.float32()))],
            names=[idx, f"{axis_name}_chunk_start", f"{axis_name}_chunk_end", f"{axis_name}_chunk_values",
                   "chunk_encoding", "intensity"])})
        entries = [head, ax(f"{axis_name}_chunk_start", "chunk_start"), ax(f"{axis_name}_chunk_end", "chunk_end"),
                   ax(f"{axis_name}_chunk_values", "chunk_values", 1), ax("chunk_encoding", "chunk_encoding"),
                   tail("chunk_secondary")]
    if null_marked:                                    # signal-data.md, Null semantics for signal data
        for e in entries:
            e["transform"] = {"MS:1003870": None, acc: "MS:1003902" if e["buffer_format"] in ("point", "chunk_values") else None,
                              "MS:1000515": "MS:1003901"}[e["array_type"]]
    return set_array_index(tbl, entity, {"prefix": layout, "entries": entries})

def array_index(tbl, entity):
    return json.loads(tbl.schema.metadata[f"{entity}_array_index".encode()])

def set_array_index(tbl, entity, doc):
    md = dict(tbl.schema.metadata or {})
    md[f"{entity}_array_index".encode()] = json.dumps(doc).encode()
    return tbl.replace_schema_metadata(md)

def col(tbl, name, array):
    """`tbl` with column `name` set (replaced in place, or appended)."""
    i = tbl.schema.get_field_index(name)
    return tbl.set_column(i, name, array) if i >= 0 else tbl.append_column(name, array)

# base data: 3 profile spectra x 4 points, m/z ascending
S = [0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2]
MZ = [100., 200., 300., 400.] * 3
IN = [5., 4., 3., 2.] * 3

def base(layout="point", n=3, imaging=False, chromatograms=False, wavelength=False):
    """A conformant archive as {tables, files, metadata, members}: member name -> table / files[] entry
    (without checksum, write() adds it) / raw bytes."""
    spectra = pa.table({
        "index": pa.array(range(n), pa.uint64()),
        "id": pa.array([f"scan={i + 1}" for i in range(n)], pa.large_string()),
        "ms_level": pa.array([1] * n, pa.uint8()),
        "time": pa.array([0.1 * i for i in range(n)], pa.float64()),
        "scan_polarity": pa.array([1] * n, pa.int8()),
        "spectrum_representation": pa.array(["MS:1000128"] * n, pa.string()),
        "spectrum_type": pa.array(["MS:1000579"] * n, pa.string()),
        "number_of_data_points": pa.array([4] * n, pa.uint64()),
        "data_processing_id": pa.array([None] * n, pa.large_string()),
        "parameters": pa.array([[]] * n, PARAMS),
    })
    scans = pa.table({
        "source_index": pa.array(range(n), pa.uint64()),
        "scan_index": pa.array(range(n), pa.uint64()),
        "scan_start_time": pa.array([0.1 * i for i in range(n)], pa.float64()),
        "instrument_configuration_id": pa.array([0] * n, pa.uint32()),
        "scan_windows": pa.array([[{"scan_window_lower_limit": 50.0, "scan_window_upper_limit": 500.0}]] * n,
                                 pa.large_list(pa.struct([("scan_window_lower_limit", pa.float32()),
                                                          ("scan_window_upper_limit", pa.float32())]))),
    })
    idx = [i for i in range(n) for _ in range(4)]
    a = {"tables": {"spectra_metadata.parquet": spectra, "spectra_metadata_scans.parquet": scans,
                    "spectra_data.parquet": signal("spectrum", idx, MZ[:4] * n, IN[:4] * n, layout=layout)},
         "files": {
             "spectra_metadata.parquet": {"entity_type": "spectrum", "data_kind": "metadata", "column_mapping": [
                 {"name": "ms level", "path": "ms_level", "accession": "MS:1000511"},
                 {"name": "spectrum representation", "path": "spectrum_representation", "accession": "MS:1000525", "term_marker": True},
                 {"name": "spectrum type", "path": "spectrum_type", "accession": "MS:1000559", "term_marker": True},
                 {"name": "number of data points", "path": "number_of_data_points", "accession": "MS:1003060"}]},
             "spectra_metadata_scans.parquet": {"entity_type": "spectrum", "data_kind": "scans", "column_mapping": [
                 {"name": "scan start time", "path": "scan_start_time", "accession": "MS:1000016", "unit": "UO:0000031"},
                 {"name": "scan window lower limit", "path": "scan_windows.scan_window_lower_limit", "accession": "MS:1000501", "unit": "MS:1000040"},
                 {"name": "scan window upper limit", "path": "scan_windows.scan_window_upper_limit", "accession": "MS:1000500", "unit": "MS:1000040"}]},
             "spectra_data.parquet": {"entity_type": "spectrum", "data_kind": "data_arrays", "column_mapping": []}},
         "members": {},
         "metadata": {
             "version": "0.9.0",
             "cv_list": [CV_MS, CV_UO],
             "file_description": {
                 "contents": [{"accession": "MS:1000579", "name": "MS1 spectrum"}],
                 "source_files": [{"id": "sf1", "name": "run.raw", "location": "file:///data",
                                   "parameters": [{"accession": "MS:1000563", "name": "Thermo RAW format"},
                                                  {"accession": "MS:1000768", "name": "Thermo nativeID format"},
                                                  {"accession": "MS:1000569", "name": "SHA-1", "value": "0" * 40}]}]},
             "software_list": [{"id": "sw", "version": "1.0", "parameters": [
                 {"accession": "MS:1000799", "name": "custom unreleased software tool", "value": "make_fixtures"}]}],
             "instrument_configuration_list": [{"id": 0, "software_id": "sw", "parameters": [
                 {"accession": "MS:1000449", "name": "LTQ Orbitrap"}], "components": [
                 {"component_type": "ionsource", "order": 1, "parameters": [{"accession": "MS:1000073", "name": "electrospray ionization"}]},
                 {"component_type": "analyzer", "order": 2, "parameters": [{"accession": "MS:1000484", "name": "orbitrap"}]},
                 {"component_type": "detector", "order": 3, "parameters": [{"accession": "MS:1000624", "name": "inductive detector"}]}]}],
             "data_processing_method_list": [{"id": "dp", "methods": [{"order": 1, "software_id": "sw", "parameters": [
                 {"accession": "MS:1000530", "name": "file format conversion"}]}]}],
             "run": {"id": "run1", "default_instrument_configuration_id": 0, "default_data_processing_id": "dp",
                     "default_source_file_id": "sf1", "start_time": "2026-01-01T00:00:00Z"}}}
    if imaging:
        a["tables"]["spectra_metadata_scans.parquet"] = scans.append_column(
            "position_x", pa.array(range(1, n + 1), pa.uint32())).append_column("position_y", pa.array([1] * n, pa.uint32()))
        a["files"]["spectra_metadata_scans.parquet"]["column_mapping"] += [
            {"name": "position x", "path": "position_x", "accession": "IMS:1000050"},
            {"name": "position y", "path": "position_y", "accession": "IMS:1000051"}]
        a["metadata"]["imaging"] = {"enabled": True}
        a["metadata"]["cv_list"] = [CV_MS, CV_UO, CV_IMS]
        a["metadata"]["scan_settings_list"] = [{"id": "grid", "parameters": [
            {"accession": "IMS:1000042", "name": "max count of pixels x", "value": n},
            {"accession": "IMS:1000043", "name": "max count of pixels y", "value": 1},
            {"accession": "IMS:1000046", "name": "pixel size (x)", "value": 100.0, "unit": "UO:0000017"},
            {"accession": "IMS:1000047", "name": "pixel size y", "value": 100.0, "unit": "UO:0000017"}]}]
    if chromatograms:
        a["tables"]["chromatograms_metadata.parquet"] = pa.table({
            "index": pa.array([0], pa.uint64()), "id": pa.array(["TIC"], pa.large_string()),
            "chromatogram_type": pa.array(["MS:1000235"], pa.string()),
            "number_of_data_points": pa.array([3], pa.uint64())})
        a["tables"]["chromatograms_data.parquet"] = signal(
            "chromatogram", [0, 0, 0], [0.0, 0.1, 0.2], [1., 2., 3.], "time", ("MS:1000595", "time array", "UO:0000031"))
        a["files"]["chromatograms_metadata.parquet"] = {"entity_type": "chromatogram", "data_kind": "metadata", "column_mapping": []}
        a["files"]["chromatograms_data.parquet"] = {"entity_type": "chromatogram", "data_kind": "data_arrays", "column_mapping": []}
    if wavelength:
        a["tables"]["wavelength_spectra_metadata.parquet"] = pa.table({
            "index": pa.array([0], pa.uint64()), "id": pa.array(["uv=1"], pa.large_string()),
            "time": pa.array([0.0], pa.float64()), "spectrum_type": pa.array(["MS:1000804"], pa.string()),
            "number_of_data_points": pa.array([3], pa.uint64())})
        a["tables"]["wavelength_spectra_data.parquet"] = signal(
            "wavelength_spectrum", [0, 0, 0], [200., 250., 300.], [1., 2., 3.], "wavelength",
            ("MS:1000617", "wavelength array", "UO:0000018"))
        a["files"]["wavelength_spectra_metadata.parquet"] = {"entity_type": "wavelength_spectrum", "data_kind": "metadata", "column_mapping": []}
        a["files"]["wavelength_spectra_data.parquet"] = {"entity_type": "wavelength_spectrum", "data_kind": "data_arrays", "column_mapping": []}
    return a

def write(a, d, page_index=True):
    """Write archive `a` as the unpacked directory `d`, with the true SHA-512 of every listed member."""
    if os.path.isdir(d): shutil.rmtree(d)
    os.makedirs(d)
    for name, tbl in a["tables"].items():
        os.makedirs(os.path.dirname(os.path.join(d, name)), exist_ok=True)
        pq.write_table(tbl, os.path.join(d, name), write_page_index=page_index)
    for name, payload in a["members"].items():
        os.makedirs(os.path.dirname(os.path.join(d, name)), exist_ok=True)
        open(os.path.join(d, name), "wb").write(payload)
    files = []
    for name, fe in a["files"].items():
        fe = {"name": name, **fe}
        p = os.path.join(d, name)
        if "checksum" not in fe and os.path.isfile(p):
            fe["checksum"] = hashlib.sha512(open(p, "rb").read()).hexdigest()
        files.append({k: v for k, v in fe.items() if v is not None})
    json.dump({"files": files, "metadata": a["metadata"]}, open(os.path.join(d, "mzpeak_index.json"), "w"), indent=1)
    if "raw_index" in a:
        open(os.path.join(d, "mzpeak_index.json"), "wb").write(a["raw_index"])

SKIPPED = []                                           # cases this pyarrow cannot write

def build_all(out_root):
    cases = []
    def case(group, name, verdict, rule=None, edit=None, warn=None, quiet=None, page_index=True, info=None, **kw):
        """base(**kw), edited by `edit(archive)`, written; expectations beside it (`info`: a rule of severity
        info that must report)."""
        a = base(**kw)
        if edit: edit(a)
        write(a, os.path.join(out_root, group, name), page_index=page_index)
        json.dump({"verdict": verdict, "rule": rule, "warn_rule": warn, "quiet_rule": quiet, **({"info_rule": info} if info else {})},
                  open(os.path.join(out_root, group, name + ".expected.json"), "w"))
        cases.append(f"{group}/{name}")
    T = lambda a, t: a["tables"][t + ".parquet"]
    def setT(a, t, tbl): a["tables"][t + ".parquet"] = tbl
    def edit_index_entries(a, t, entity, fn):
        """Rewrite the array index of table t with fn(doc)."""
        doc = array_index(T(a, t), entity); fn(doc); setT(a, t, set_array_index(T(a, t), entity, doc))
    def mapping(a, t, **m): a["files"][t + ".parquet"]["column_mapping"].append(m)
    def drop(t, c):
        """Remove column c of table t together with its column mapping."""
        def edit(a):
            setT(a, t, T(a, t).drop([c]))
            fe = a["files"][t + ".parquet"]; fe["column_mapping"] = [m for m in fe["column_mapping"] if m["path"] != c]
        return edit
    SM, SC, SD = "spectra_metadata", "spectra_metadata_scans", "spectra_data"

    # ---- conformant archives
    case("pass", "valid", "PASS")
    case("pass", "chunk_layout", "PASS", layout="chunk")
    case("pass", "all_entities", "PASS", chromatograms=True, wavelength=True)
    case("pass", "imaging_valid", "PASS", imaging=True)
    def large(a):                                      # large_ / plain / dictionary variants are one type each
        setT(a, SM, col(col(T(a, SM), "id", pa.array(["a", "b", "c"], pa.string())),
                        "spectrum_type", pa.array(["MS:1000579"] * 3).dictionary_encode()))
    case("pass", "string_type_variants", "PASS", edit=large)
    def free_names(a):                                 # members are found through the index, not by name
        for old, new in (("spectra_metadata.parquet", "m.parquet"), ("spectra_metadata_scans.parquet", "tables/s.pq"),
                         ("spectra_data.parquet", "signal.bin")):
            a["tables"] = {new if k == old else k: v for k, v in a["tables"].items()}
            a["files"] = {new if k == old else k: v for k, v in a["files"].items()}
    case("pass", "free_member_names", "PASS", edit=free_names)
    def decoy(a):                                      # a member of kind other named like a logical table
        a["members"]["spectra_peaks"] = b"not a table"
        a["files"]["spectra_peaks"] = {"entity_type": "other", "data_kind": "other"}
    case("pass", "other_member_named_like_a_table", "PASS", edit=decoy)
    case("pass", "cv_term_of_a_secondary_namespace", "PASS",              # PEFF terms are defined in the PSI-MS file
         edit=lambda a: a["metadata"]["file_description"]["contents"].append({"accession": "PEFF:0000008", "name": "DbName"}))
    def other_members(a):                              # unrecognised kinds and non-Parquet members are left alone
        a["members"].update({"notes.txt": b"hello", "vendor/blob.bin": b"\x00\x01", "sample.sdrf.tsv": b"source name\n"})
        a["files"]["notes.txt"] = {"entity_type": "other", "data_kind": "other"}
        a["files"]["vendor/blob.bin"] = {"entity_type": "proprietary", "data_kind": "proprietary"}
        a["files"]["sample.sdrf.tsv"] = {"entity_type": "other", "data_kind": "sdrf"}
        a["members"]["future.parquet"] = b"not parquet at all"
        a["files"]["future.parquet"] = {"entity_type": "opt_feature", "data_kind": "opt_feature_map"}
        a["metadata"]["opt_writer_note"] = {"anything": [1, 2, 3]}
    case("pass", "other_members_and_keys", "PASS", edit=other_members)

    # ---- structural
    def break_index(text):                              # the index file itself, rewritten after the archive is built
        return lambda a: a.setdefault("raw_index", text)
    case("fail", "index_not_json", "FAIL", "index_files_present", break_index(b"{ not json"))
    case("fail", "index_not_an_object", "FAIL", "index_files_present", break_index(b"[1, 2]"))
    case("fail", "index_utf16", "FAIL", "index_files_present", break_index('{"files": [], "metadata": {}}'.encode("utf-16")))
    def missing(a): a["files"]["spectra_peaks.parquet"] = {"entity_type": "spectrum", "data_kind": "peaks", "checksum": "0" * 128}
    case("fail", "missing_indexed_file", "FAIL", "index_files_present", missing)
    case("fail", "index_with_nan", "FAIL", "index_files_present",
         lambda a: a.setdefault("raw_index", b'{"files": [], "metadata": {"version": "0.9.0", "x": NaN}}'))
    def twice(a):
        a["tables"]["more.parquet"] = T(a, SD)
        a["files"]["more.parquet"] = {"entity_type": "spectrum", "data_kind": "data_arrays"}
    case("fail", "data_kind_twice", "FAIL", "index_files_present", twice)
    def not_parquet(a): del a["tables"]["spectra_data.parquet"]; a["members"]["spectra_data.parquet"] = b"garbage"
    case("fail", "table_not_parquet", "FAIL", "index_files_present", not_parquet)
    case("fail", "metadata_key_not_first", "FAIL", "key_column_first",
         lambda a: setT(a, SM, T(a, SM).select(["id", "index"] + T(a, SM).column_names[2:])))
    case("fail", "scans_key_not_first", "FAIL", "key_column_first",
         lambda a: setT(a, SC, T(a, SC).select(["scan_index", "source_index"] + T(a, SC).column_names[2:])))
    case("fail", "no_array_index", "FAIL", "array_index_valid", lambda a: setT(a, SD, T(a, SD).replace_schema_metadata({})))
    def mixed(doc): doc["entries"][2]["buffer_format"] = "chunk_secondary"
    case("fail", "array_index_mixed_layout", "FAIL", "array_index_valid", lambda a: edit_index_entries(a, SD, "spectrum", mixed))
    def no_entry(doc): del doc["entries"][2]
    case("fail", "array_index_column_without_entry", "FAIL", "array_index_valid", lambda a: edit_index_entries(a, SD, "spectrum", no_entry))
    def bad_path(doc): doc["entries"][1]["path"] = "point.mass"
    case("fail", "array_index_dangling_path", "FAIL", "array_index_valid", lambda a: edit_index_entries(a, SD, "spectrum", bad_path))
    def bad_type(doc): doc["entries"][1]["array_type"] = "MS:1000040"           # a unit, not a binary data array
    case("fail", "array_index_array_type_not_array", "FAIL", "array_index_valid", lambda a: edit_index_entries(a, SD, "spectrum", bad_type))
    def bad_unit(doc): doc["entries"][1]["unit"] = "MS:1000514"                 # an array type, not a unit
    case("fail", "array_index_unit_not_unit", "FAIL", "array_index_valid", lambda a: edit_index_entries(a, SD, "spectrum", bad_unit))
    def unitless(doc): doc["entries"][2]["unit"] = None                         # unit is optional
    case("pass", "array_index_unit_null", "PASS", edit=lambda a: edit_index_entries(a, SD, "spectrum", unitless))
    def seconds(doc): doc["entries"][1]["unit"] = "UO:0000010"
    case("fail", "chromatogram_time_in_seconds", "FAIL", "array_index_valid",
         lambda a: edit_index_entries(a, "chromatograms_data", "chromatogram", seconds), chromatograms=True)
    def index_second(a):
        p = T(a, SD).column("point").combine_chunks()
        t = pa.table({"point": pa.StructArray.from_arrays([p.field("mz"), p.field("spectrum_index"), p.field("intensity")],
                                                          names=["mz", "spectrum_index", "intensity"])})
        setT(a, SD, t.replace_schema_metadata(T(a, SD).schema.metadata))
    case("fail", "entity_index_not_first", "FAIL", "array_index_valid", index_second)
    def twice_start(doc): doc["entries"][2]["buffer_format"] = "chunk_start"
    case("fail", "chunk_start_twice", "FAIL", "array_index_valid",
         lambda a: edit_index_entries(a, SD, "spectrum", twice_start), layout="chunk")
    case("fail", "undefined_column", "FAIL", "columns_spectra_metadata",
         lambda a: setT(a, SM, T(a, SM).append_column("quality", pa.array([1.0, 2.0, 3.0]))))
    case("fail", "opt_column_unmapped", "FAIL", "columns_spectra_metadata",
         lambda a: setT(a, SM, T(a, SM).append_column("opt_quality", pa.array([1.0, 2.0, 3.0]))))
    def opt_mapped(a):
        setT(a, SM, T(a, SM).append_column("opt_quality", pa.array([1.0, 2.0, 3.0])))
        mapping(a, SM, name="quality score", path="opt_quality", accession=None)
    case("pass", "opt_column_mapped", "PASS", edit=opt_mapped)
    def opt_group(a):                                  # an extension group whose leaves are mapped
        setT(a, SM, T(a, SM).append_column("opt_lock_mass", pa.StructArray.from_arrays(
            [pa.array([445.12] * 3), pa.array([1.0] * 3)], names=["mz", "error"])))
        mapping(a, SM, name="lock mass m/z", path="opt_lock_mass.mz", accession=None)
        mapping(a, SM, name="lock mass error", path="opt_lock_mass.error", accession=None)
    case("pass", "opt_group_mapped_by_leaves", "PASS", edit=opt_group)
    case("fail", "column_name_twice", "FAIL", "index_files_present",
         lambda a: setT(a, SM, T(a, SM).append_column("id", pa.array(["a", "b", "c"]))))
    case("fail", "column_wrong_type", "FAIL", "columns_spectra_metadata",
         lambda a: setT(a, SM, col(T(a, SM), "ms_level", pa.array(["1", "1", "1"]))))
    case("fail", "parameters_wrong_shape", "FAIL", "columns_spectra_metadata",
         lambda a: setT(a, SM, col(T(a, SM), "parameters", pa.array([["a"], [], []], pa.list_(pa.string())))))

    # ---- container
    case("fail", "unlisted_member", "FAIL", "members_listed", lambda a: a["members"].update({"stray.txt": b"x"}))
    case("fail", "member_checksum_mismatch", "FAIL", "member_checksum_sha512",
         lambda a: a["files"]["spectra_data.parquet"].update(checksum="0" * 128))
    case("fail", "no_page_index", "FAIL", "parquet_page_index", page_index=False)

    # ---- index metadata
    case("fail", "checksum_absent", "FAIL", "index_schema_valid", lambda a: a["files"]["spectra_data.parquet"].update(checksum=None))
    def upper(a):
        a["members"]["notes.txt"] = b"hello"
        a["files"]["notes.txt"] = {"entity_type": "other", "data_kind": "other", "checksum": hashlib.sha512(b"hello").hexdigest().upper()}
    case("fail", "checksum_uppercase", "FAIL", "index_schema_valid", upper)
    case("fail", "run_block_absent", "FAIL", "index_schema_valid", lambda a: a["metadata"].pop("run"))
    case("fail", "version_absent", "FAIL", "index_schema_valid", lambda a: a["metadata"].pop("version"), warn="profile_resolution")
    case("fail", "version_not_semver", "FAIL", "index_schema_valid", lambda a: a["metadata"].update(version="0.9"))
    case("fail", "version_major_unknown", "FAIL", "profile_resolution", lambda a: a["metadata"].update(version="7.0.0"))
    case("pass", "version_minor_unknown", "PASS", edit=lambda a: a["metadata"].update(version="0.31.0"), warn="profile_resolution")
    case("fail", "software_id_twice", "FAIL", "id_references",
         lambda a: a["metadata"]["software_list"].append(copy.deepcopy(a["metadata"]["software_list"][0])))
    case("fail", "software_reference_dangling", "FAIL", "id_references",
         lambda a: a["metadata"]["data_processing_method_list"][0]["methods"][0].update(software_id="nobody"))
    case("fail", "run_default_instrument_dangling", "FAIL", "id_references",
         lambda a: a["metadata"]["run"].update(default_instrument_configuration_id=5))
    case("fail", "step_order_not_from_one", "FAIL", "step_order",
         lambda a: a["metadata"]["data_processing_method_list"][0]["methods"][0].update(order=2))
    case("fail", "component_order_repeats", "FAIL", "step_order",
         lambda a: a["metadata"]["instrument_configuration_list"][0]["components"][2].update(order=2))
    case("fail", "start_time_without_offset", "FAIL", "index_schema_valid", lambda a: a["metadata"]["run"].update(start_time="2026-01-01T00:00:00"))
    case("pass", "start_time_unknown", "PASS", edit=lambda a: a["metadata"]["run"].update(start_time=None))
    case("fail", "contact_without_attribute", "FAIL", "cv_term_placement_prose",
         lambda a: a["metadata"]["file_description"].update(contacts=[{"parameters": [{"name": "lab notebook", "value": "p. 12"}]}]))
    case("pass", "contact_email_only", "PASS", warn="cv_term_placement_metadata",   # semantic_rules.json asks name + affiliation, the prose does not
         edit=lambda a: a["metadata"]["file_description"].update(contacts=[{"parameters": [
             {"accession": "MS:1000589", "name": "contact email", "value": "lab@example.org"}]}]))
    def same_term_twice(a):
        setT(a, SM, T(a, SM).append_column("opt_ms_level_copy", pa.array([1, 1, 1], pa.uint8())))
        mapping(a, SM, name="ms level", path="opt_ms_level_copy", accession="MS:1000511")
    case("fail", "two_columns_one_term", "FAIL", "column_mapping_valid", same_term_twice)
    def unmapped_marker_value(a):                      # a standardized child-CURIE column is checked without its mapping
        fe = a["files"]["spectra_metadata.parquet"]; fe["column_mapping"] = [m for m in fe["column_mapping"] if m["path"] != "spectrum_type"]
        setT(a, SM, col(T(a, SM), "spectrum_type", pa.array(["MS:1000128"] * 3)))
    case("fail", "standard_column_value_not_child", "FAIL", "column_mapping_valid", unmapped_marker_value)
    case("fail", "term_marker_on_integer", "FAIL", "column_mapping_valid",
         lambda a: a["files"]["spectra_metadata.parquet"]["column_mapping"][0].update(term_marker=True))
    case("fail", "term_marker_value_not_child", "FAIL", "column_mapping_valid",
         lambda a: setT(a, SM, col(T(a, SM), "spectrum_type", pa.array(["MS:1000128"] * 3))))   # profile spectrum is no spectrum type
    def bool_marker(a):                                # metadata-tables.md, Example 4 (also used below)
        setT(a, SM, T(a, SM).append_column("opt_calibration_spectrum", pa.array([True, False, False])))
        mapping(a, SM, name="calibration spectrum", path="opt_calibration_spectrum", accession="MS:1000928", term_marker=True)
    case("pass", "term_marker_boolean", "PASS", edit=bool_marker)
    case("fail", "time_mapped_in_seconds", "FAIL", "column_mapping_valid",
         lambda a: mapping(a, SM, name="time", path="time", accession=None, unit="UO:0000010"))
    case("fail", "scan_start_time_in_seconds", "FAIL", "column_mapping_valid",
         lambda a: a["files"]["spectra_metadata_scans.parquet"]["column_mapping"][0].update(unit="UO:0000010"))
    case("pass", "column_mapping_dangling_path", "PASS", quiet="column_mapping_valid",   # info: the spec is neutral
         edit=lambda a: mapping(a, SM, name="base peak m/z", path="base_peak_mz", accession="MS:1000504"))

    # ---- controlled vocabularies
    case("fail", "cv_undeclared", "FAIL", "cv_list_declared", lambda a: a["metadata"].update(cv_list=[CV_MS]))
    case("pass", "cv_version_newer_than_pin", "PASS", quiet="cv_list_declared",         # info: about the validator
         edit=lambda a: a["metadata"].update(cv_list=[{**CV_MS, "version": "4.99.0", "uri": CV_MS["uri"].replace("4.2.18", "4.99.0")}, CV_UO]))
    case("pass", "cv_term_not_in_snapshot", "PASS", warn="cv_terms_exist",
         edit=lambda a: a["metadata"]["file_description"]["contents"].append({"accession": "MS:9999002", "name": "invented"}))
    def other_cv(a):                                   # a vocabulary the validator pins no snapshot of
        a["metadata"]["cv_list"].append({"id": "NCIT", "version": "24.01", "uri": "http://purl.obolibrary.org/obo/ncit/releases/2024-01-01/ncit.obo"})
        a["metadata"]["sample_list"] = [{"id": "s1", "name": "liver", "parameters": [{"accession": "NCIT:C12392", "name": "Liver"}]}]
    case("pass", "cv_other_vocabulary", "PASS", edit=other_cv, quiet="cv_terms_exist")
    case("fail", "missing_spectrum_type", "FAIL", "cv_term_placement_tables", drop(SM, "spectrum_type"))
    case("fail", "spectrum_representation_all_null", "FAIL", "cv_term_placement_tables",
         lambda a: setT(a, SM, col(T(a, SM), "spectrum_representation", pa.array([None] * 3, pa.string()))))
    case("pass", "spectrum_type_in_parameters", "PASS",
         edit=lambda a: [drop(SM, "spectrum_type")(a), setT(a, SM, col(T(a, SM), "parameters",
                                        pa.array([[param("MS:1000579", "MS1 spectrum")]] * 3, PARAMS)))])
    def types_in_parameters(a):                        # MS1 and MSn spectra, the type kept in the parameters list
        drop(SM, "spectrum_type")(a)
        setT(a, SM, col(T(a, SM), "parameters", pa.array([[param("MS:1000579", "MS1 spectrum")], [param("MS:1000580", "MSn spectrum")],
                                                             [param("MS:1000579", "MS1 spectrum")]], PARAMS)))
    case("pass", "spectrum_types_differ_per_row", "PASS", edit=types_in_parameters)
    case("pass", "instrument_model_newer_than_pin", "PASS", quiet="cv_term_placement_metadata",   # a newer release declared: placement unverifiable (info)
         edit=lambda a: [a["metadata"].update(cv_list=[{**CV_MS, "version": "4.99.0", "uri": CV_MS["uri"].replace("4.2.18", "4.99.0")}, CV_UO]),
                         a["metadata"]["instrument_configuration_list"][0].update(parameters=[{"accession": "MS:1999999", "name": "future model"}])])
    case("pass", "ids_written_as_floats", "PASS",
         edit=lambda a: [a["metadata"]["run"].update(default_instrument_configuration_id=0.0),
                         a["metadata"]["data_processing_method_list"][0]["methods"][0].update(order=1.0)])
    case("pass", "archive_accession_not_a_cv", "PASS", edit=lambda a: a["metadata"].update(accession="PRIDE:PXD000001"))
    case("fail", "array_type_parent_term", "FAIL", "array_index_valid",
         lambda a: edit_index_entries(a, SD, "spectrum", lambda doc: doc["entries"][1].update(array_type="MS:1000513")))
    case("fail", "unit_from_other_vocabulary", "FAIL", "array_index_valid",
         lambda a: edit_index_entries(a, SD, "spectrum", lambda doc: doc["entries"][2].update(unit="NCIT:C25709")))
    case("fail", "instrument_without_model", "FAIL", "cv_term_placement_metadata",
         lambda a: a["metadata"]["instrument_configuration_list"][0].update(parameters=[]))
    case("fail", "software_without_term", "FAIL", "cv_term_placement_metadata",
         lambda a: a["metadata"]["software_list"][0].update(parameters=[]))

    # ---- keys, order, counts
    case("fail", "index_not_contiguous", "FAIL", "entity_keys",
         lambda a: setT(a, SM, col(T(a, SM), "index", pa.array([0, 1, 3], pa.uint64()))))
    case("fail", "index_null", "FAIL", "entity_keys",
         lambda a: setT(a, SM, col(T(a, SM), "index", pa.array([0, 1, None], pa.uint64()))))
    case("fail", "scan_source_index_dangling", "FAIL", "entity_keys",
         lambda a: setT(a, SC, col(T(a, SC), "source_index", pa.array([0, 1, 99], pa.uint64()))))
    case("fail", "signal_index_dangling", "FAIL", "entity_keys",
         lambda a: setT(a, SD, signal("spectrum", [0] * 4 + [1] * 4 + [99] * 4, MZ, IN)))
    def precursors(index):
        return pa.table({"source_index": pa.array([1], pa.uint64()), "precursor_index": pa.array([index], pa.uint64()),
                         "activation": pa.StructArray.from_arrays([pa.array(["MS:1000133"], pa.string())], names=["dissociation_method"])})
    def with_precursor(index):
        def edit(a):
            a["tables"]["spectra_metadata_precursors.parquet"] = precursors(index)
            a["files"]["spectra_metadata_precursors.parquet"] = {"entity_type": "spectrum", "data_kind": "precursors", "column_mapping": []}
        return edit
    case("pass", "precursor_in_archive", "PASS", edit=with_precursor(0))
    case("pass", "precursor_not_in_archive", "PASS", warn="precursor_ms_level_when_unlinked", edit=with_precursor(None))
    def product(index):
        def edit(a):
            a["tables"]["spectra_metadata_products.parquet"] = pa.table({"source_index": pa.array([1], pa.uint64()),
                                                                         "precursor_index": pa.array([index], pa.uint64())})
            a["files"]["spectra_metadata_products.parquet"] = {"entity_type": "spectrum", "data_kind": "products", "column_mapping": []}
        return edit
    case("fail", "product_precursor_dangling", "FAIL", "entity_keys", product(42))
    case("fail", "spectrum_type_parent_term", "FAIL", "column_mapping_valid",
         lambda a: setT(a, SM, col(T(a, SM), "spectrum_type", pa.array(["MS:1000559"] * 3))))
    def dissociation_parent(a):                        # spectra.md: "MS:1000044 (dissociation method) or a child"
        with_precursor(0)(a)
        t = a["tables"]["spectra_metadata_precursors.parquet"]
        a["tables"]["spectra_metadata_precursors.parquet"] = col(t, "activation", pa.StructArray.from_arrays(
            [pa.array(["MS:1000044"], pa.string())], names=["dissociation_method"]))
    case("pass", "dissociation_method_term_itself", "PASS", edit=dissociation_parent)
    def canonical_as_opt(a):
        setT(a, SM, T(a, SM).append_column("opt_ms_stage", pa.array([1, 1, 1], pa.uint8())).drop(["ms_level"]))
        a["files"][SM + ".parquet"]["column_mapping"] = [m for m in a["files"][SM + ".parquet"]["column_mapping"] if m["path"] != "ms_level"]
        mapping(a, SM, name="ms level", path="opt_ms_stage", accession="MS:1000511")
    case("pass", "canonical_term_under_opt_name", "PASS", warn="columns_spectra_metadata", edit=canonical_as_opt)
    def marker_false_and_param(a):                     # a boolean marker answers for every row (metadata-tables.md, Example 4)
        bool_marker(a)
        setT(a, SM, col(T(a, SM), "parameters", pa.array([[], [param("MS:1000928", "calibration spectrum")], []], PARAMS)))
    case("fail", "marker_false_term_in_parameters", "FAIL", "parameter_not_in_column_and_list", marker_false_and_param)
    case("fail", "scan_windows_not_groups", "FAIL", "columns_spectra_metadata_scans",
         lambda a: [setT(a, SC, col(T(a, SC), "scan_windows", pa.array([[50.0, 500.0]] * 3, pa.large_list(pa.float32())))),
                    a["files"][SC + ".parquet"].update(column_mapping=[m for m in a["files"][SC + ".parquet"]["column_mapping"] if "scan_windows" not in m["path"]])])
    def ion_by_mobility(a):                            # a selected ion described by its ion mobility alone
        with_precursor(0)(a)
        a["tables"]["spectra_metadata_selected_ions.parquet"] = pa.table({
            "source_index": pa.array([1], pa.uint64()), "precursor_index": pa.array([0], pa.uint64()),
            "ion_mobility_value": pa.array([0.95]), "ion_mobility_type": pa.array(["MS:1002815"])})
        a["files"]["spectra_metadata_selected_ions.parquet"] = {"entity_type": "spectrum", "data_kind": "selected_ions", "column_mapping": []}
    case("pass", "selected_ion_by_ion_mobility", "PASS", edit=ion_by_mobility)
    case("fail", "precursor_index_dangling", "FAIL", "entity_keys", with_precursor(42))
    desc = [400., 300., 200., 100.] + MZ[4:]
    case("fail", "unsorted_mz", "FAIL", "signal_arrays_ordered", lambda a: setT(a, SD, signal("spectrum", S, desc, IN)))
    def unranked(a):                                   # an array without a sorting rank imposes no order
        setT(a, SD, signal("spectrum", S, desc, IN))
        edit_index_entries(a, SD, "spectrum", lambda doc: doc["entries"][1].update(sorting_rank=None))
    case("pass", "unsorted_mz_unranked", "PASS", edit=unranked)
    case("fail", "entity_rows_not_contiguous", "FAIL", "signal_arrays_ordered",
         lambda a: setT(a, SD, signal("spectrum", [0, 1, 0, 1, 0, 1, 0, 1, 2, 2, 2, 2], sorted(MZ[:8]) + MZ[8:], IN)))
    nulled = [None, 200., 300., None] + MZ[4:]         # null marking: null m/z with null intensity
    model = lambda a: [setT(a, SM, T(a, SM).append_column("polynomial_delta_coordinate_interpolation_parameters",
                                                          pa.array([[0.0, 1e-6, 0.0]] * 3, pa.large_list(pa.float64())))),
                       a["metadata"]["data_processing_method_list"][0]["methods"][0]["parameters"].append(   # zero runs stripped
                           {"accession": "MS:1003901", "name": "zero intensity point trimming"})]
    case("pass", "null_marked_points", "PASS",
         edit=lambda a: [model(a), setT(a, SD, signal("spectrum", S, nulled, [None, 4., 3., None] + IN[4:], null_marked=True))])
    case("fail", "null_marking_undeclared", "FAIL", "signal_arrays_ordered",
         lambda a: setT(a, SD, signal("spectrum", S, nulled, [None, 4., 3., None] + IN[4:])))
    def unused_axis(a):                                # spectrum 2 keeps its m/z in a second m/z array
        p = signal("spectrum", S, MZ[:8] + [None] * 4, IN).column("point").combine_chunks()
        doc = array_index(T(a, SD), "spectrum")
        doc["entries"].append(dict(entry("spectrum", "point.mz_secondary", "MS:1000514", "m/z array", "MS:1000523", "MS:1000040",
                                         "point"), buffer_priority="secondary"))
        t = pa.table({"point": pa.StructArray.from_arrays([p.field(0), p.field(1), p.field(2), pa.array([None] * 8 + MZ[8:], pa.float64())],
                                                          names=["spectrum_index", "mz", "intensity", "mz_secondary"])})
        setT(a, SD, set_array_index(t, "spectrum", doc))
    case("pass", "axis_unused_for_an_entry", "PASS", edit=unused_axis)
    case("fail", "null_run_of_three", "FAIL", "signal_arrays_ordered",
         lambda a: [model(a), setT(a, SD, signal("spectrum", S, [100., None, None, None] + MZ[4:], [5., None, None, None] + IN[4:],
                                                 null_marked=True))])
    case("fail", "null_marking_on_chromatogram", "FAIL", "array_index_valid",
         lambda a: edit_index_entries(a, "chromatograms_data", "chromatogram", lambda doc: doc["entries"][1].update(transform="MS:1003902")),
         chromatograms=True)
    case("pass", "no_compression_transform_in_point_layout", "PASS",
         edit=lambda a: edit_index_entries(a, SD, "spectrum", lambda doc: doc["entries"][2].update(transform="MS:1000576")))
    case("pass", "null_marking_on_wavelength_spectrum", "PASS", warn="array_index_valid", wavelength=True,
         edit=lambda a: edit_index_entries(a, "wavelength_spectra_data", "wavelength_spectrum",
                                           lambda doc: doc["entries"][1].update(transform="MS:1003902")))
    case("fail", "rank_zero_on_axis", "FAIL", "array_index_valid",
         lambda a: edit_index_entries(a, SD, "spectrum", lambda doc: doc["entries"][1].update(sorting_rank=0)))
    case("pass", "index_buffer_format_on_intensity", "PASS", warn="signal_arrays_ordered",   # varies within an entity (no keyword)
         edit=lambda a: edit_index_entries(a, SD, "spectrum", lambda doc: doc["entries"][2].update(buffer_format="index")))
    case("fail", "nan_in_ranked_axis", "FAIL", "signal_arrays_ordered",
         lambda a: setT(a, SD, signal("spectrum", S, [100., float("nan"), 50., 400.] + MZ[4:], IN)))
    case("fail", "numpress_in_point_layout", "FAIL", "array_index_valid",
         lambda a: edit_index_entries(a, SD, "spectrum", lambda doc: doc["entries"][1].update(transform="MS:1002312")))
    case("fail", "array_index_data_processing_dangling", "FAIL", "array_index_valid",
         lambda a: edit_index_entries(a, SD, "spectrum", lambda doc: doc["entries"][1].update(data_processing_id="nope")))
    def two_chunks(start2):
        def edit(a):
            c = T(a, SD).column("chunk").combine_chunks()
            arrs = {f.name: c.field(f.name).to_pylist() for f in c.type}
            arrs["spectrum_index"] = [0, 0, 1, 2]
            arrs["mz_chunk_start"] = [100., start2, 100., 100.]; arrs["mz_chunk_end"] = [200., 400., 400., 400.]
            arrs["mz_chunk_values"] = [[200.], [400.], MZ[1:4], MZ[1:4]]          # the start point is excluded
            arrs["chunk_encoding"] = ["MS:1000576"] * 4
            arrs["intensity"] = [[5., 4.], [3., 2.], IN[:4], IN[:4]]
            t = pa.table({"chunk": pa.StructArray.from_arrays([pa.array(arrs[f.name], f.type) for f in c.type],
                                                              names=[f.name for f in c.type])})
            setT(a, SD, t.replace_schema_metadata(T(a, SD).schema.metadata))
        return edit
    case("pass", "chunks_ascending", "PASS", edit=two_chunks(300.), layout="chunk")
    def encoding(value, typ=pa.string()):
        def edit(a):
            c = T(a, SD).column("chunk").combine_chunks()
            arrs = [pa.array([value] * len(c), typ) if f.name == "chunk_encoding" else c.field(f.name) for f in c.type]
            setT(a, SD, pa.table({"chunk": pa.StructArray.from_arrays(arrs, names=[f.name for f in c.type])})
                 .replace_schema_metadata(T(a, SD).schema.metadata))
        return edit
    case("fail", "chunk_encoding_not_a_curie", "FAIL", "signal_arrays_ordered", encoding("numpress-linear"), layout="chunk")
    case("fail", "chunk_encoding_null", "FAIL", "signal_arrays_ordered", encoding(None), layout="chunk")
    case("pass", "chunk_encoding_unknown", "PASS", warn="signal_arrays_ordered", edit=encoding("MS:1000574"), layout="chunk")  # zlib: a term, not a chunk encoding
    case("fail", "numpress_chunk_with_values", "FAIL", "signal_arrays_ordered", encoding("MS:1002312"), layout="chunk")
    case("fail", "chunk_point_count_wrong", "FAIL", "per_spectrum_data_points",
         lambda a: setT(a, SM, col(T(a, SM), "number_of_data_points", pa.array([4, 4, 9], pa.uint64()))), layout="chunk")
    def ragged(a):                                     # a second per-point list column, one value short in one chunk
        c = T(a, SD).column("chunk").combine_chunks()
        names = [f.name for f in c.type] + ["ion_mobility"]
        arrs = [c.field(f.name) for f in c.type] + [pa.array([[1., 2., 3., 4.], [1., 2., 3.], [1., 2., 3., 4.]], pa.large_list(pa.float32()))]
        doc = array_index(T(a, SD), "spectrum")
        doc["entries"].append(entry("spectrum", "chunk.ion_mobility", "MS:1002893", "ion mobility array", "MS:1000521", None, "chunk_secondary"))
        setT(a, SD, set_array_index(pa.table({"chunk": pa.StructArray.from_arrays(arrs, names=names)}), "spectrum", doc))
    case("fail", "chunk_parallel_lengths_differ", "FAIL", "signal_arrays_ordered", ragged, layout="chunk")
    def extra_list(name, entry_, values, typ, drop_plain=False):
        """A chunked spectra_data with one more column under `chunk` (and its array index entry)."""
        def edit(a):
            c = T(a, SD).column("chunk").combine_chunks()
            keep = [f.name for f in c.type if not (drop_plain and f.name == "intensity")]
            arrs = [c.field(n) for n in keep] + [pa.array(values, typ)]
            if drop_plain:                         # the plain intensity column stays, empty in every chunk
                arrs.insert(keep.index("chunk_encoding") + 1, pa.array([[]] * len(c), pa.large_list(pa.float32())))
                keep.insert(keep.index("chunk_encoding") + 1, "intensity")
            doc = array_index(T(a, SD), "spectrum"); doc["entries"].append(entry_)
            setT(a, SD, set_array_index(pa.table({"chunk": pa.StructArray.from_arrays(arrs, names=keep + [name])}), "spectrum", doc))
        return edit
    case("pass", "chunk_alternative_array_unused", "PASS", layout="chunk", warn="signal_array_conventions",   # a second intensity array, null in every chunk
         edit=extra_list("intensity_counts", dict(entry("spectrum", "chunk.intensity_counts", "MS:1000515", "intensity array",
                         "MS:1000519", "MS:1000131", "chunk_secondary"), buffer_priority="secondary"),
                         [None] * 3, pa.large_list(pa.int32())))
    slof = dict(entry("spectrum", "chunk.intensity_numpress_slof_bytes", "MS:1000515", "intensity array", "MS:1000521",
                      "MS:1000131", "chunk_transform", transform="MS:1002314"))
    case("pass", "chunk_intensity_in_transform_column", "PASS", layout="chunk",
         edit=extra_list("intensity_numpress_slof_bytes", slof, [[1, 2, 3, 4, 5, 6]] * 3,
                         pa.large_list(pa.field("item", pa.uint8(), nullable=False)), drop_plain=True))
    case("fail", "chunk_transform_without_transform", "FAIL", "array_index_valid", layout="chunk",
         edit=extra_list("intensity_numpress_slof_bytes", {**slof, "transform": None}, [[1, 2, 3, 4, 5, 6]] * 3,
                         pa.large_list(pa.field("item", pa.uint8(), nullable=False)), drop_plain=True))
    case("fail", "chunk_start_entry_differs", "FAIL", "array_index_valid", layout="chunk",
         edit=lambda a: edit_index_entries(a, SD, "spectrum", lambda doc: doc["entries"][1].update(unit="UO:0000010")))
    case("fail", "signal_table_second_group", "FAIL", "array_index_valid",
         lambda a: setT(a, SD, T(a, SD).append_column("opt_flags", pa.array([True] * T(a, SD).num_rows))
                        .replace_schema_metadata(T(a, SD).schema.metadata)))
    case("fail", "chunks_overlap", "FAIL", "signal_arrays_ordered", two_chunks(150.), layout="chunk")
    case("fail", "per_spectrum_count_swapped", "FAIL", "per_spectrum_data_points",
         lambda a: setT(a, SM, col(T(a, SM), "number_of_data_points", pa.array([2, 6, 4], pa.uint64()))))
    case("fail", "data_points_without_rows", "FAIL", "data_points_imply_spectra_data_rows",   # also trips per_spectrum_data_points
         lambda a: setT(a, SD, signal("spectrum", [], [], [], layout="chunk")), layout="chunk")
    case("pass", "empty_tables", "PASS",
         edit=lambda a: [setT(a, SD, signal("spectrum", [], [], [])),
                         setT(a, SM, col(T(a, SM), "number_of_data_points", pa.array([0, None, 0], pa.uint64())))])
    case("fail", "data_processing_id_dangling", "FAIL", "spectrum_data_processing_fk",
         lambda a: setT(a, SM, col(T(a, SM), "data_processing_id", pa.array([None, "nope", None], pa.large_string()))))
    case("fail", "instrument_configuration_id_dangling", "FAIL", "scan_instrument_configuration_fk",
         lambda a: setT(a, SC, col(T(a, SC), "instrument_configuration_id", pa.array([0, 0, 7], pa.uint32()))))
    def with_peaks(counts):
        def edit(a):
            a["tables"]["spectra_peaks.parquet"] = signal("spectrum", [0, 0, 2], [150., 250., 350.], [9., 8., 7.])
            a["files"]["spectra_peaks.parquet"] = {"entity_type": "spectrum", "data_kind": "peaks", "column_mapping": []}
            setT(a, SM, T(a, SM).append_column("number_of_peaks", pa.array(counts, pa.uint64())))
        return edit
    case("pass", "profile_and_peaks", "PASS", edit=with_peaks([2, None, 1]))
    case("fail", "per_spectrum_peaks_wrong", "FAIL", "per_spectrum_peaks", with_peaks([1, 1, 1]))
    CM, CD = "chromatograms_metadata", "chromatograms_data"
    case("pass", "chromatogram_point_count_wrong", "PASS", warn="per_chromatogram_data_points",   # optional count: warning
         edit=lambda a: setT(a, CM, col(T(a, CM), "number_of_data_points", pa.array([7], pa.uint64()))), chromatograms=True)
    case("pass", "chromatogram_without_counts", "PASS", quiet="per_chromatogram_data_points",
         edit=lambda a: setT(a, CM, T(a, CM).drop(["number_of_data_points"])), chromatograms=True)
    case("fail", "chromatogram_signal_index_dangling", "FAIL", "entity_keys",
         lambda a: setT(a, CD, signal("chromatogram", [0, 0, 5], [0.0, 0.1, 0.2], [1., 2., 3.], "time",
                                      ("MS:1000595", "time array", "UO:0000031"))), chromatograms=True)
    case("fail", "chromatogram_undefined_column", "FAIL", "columns_chromatograms_metadata",
         lambda a: setT(a, CM, T(a, CM).append_column("ms_level", pa.array([1], pa.uint8()))), chromatograms=True)
    case("pass", "wavelength_point_count_wrong", "PASS", warn="per_wavelength_spectrum_data_points",
         edit=lambda a: setT(a, "wavelength_spectra_metadata", col(T(a, "wavelength_spectra_metadata"), "number_of_data_points",
                                                                    pa.array([1], pa.uint64()))), wavelength=True)
    def activation_extra(a):                           # a column inside a group is held to the same naming rule
        with_precursor(0)(a)
        t = a["tables"]["spectra_metadata_precursors.parquet"]
        act = pa.StructArray.from_arrays([pa.array(["MS:1000133"], pa.string()), pa.array([35.0])], names=["dissociation_method", "voltage"])
        a["tables"]["spectra_metadata_precursors.parquet"] = col(t, "activation", act)
    case("fail", "undefined_column_in_group", "FAIL", "columns_spectra_metadata_precursors", activation_extra)
    def no_dissociation(a):
        with_precursor(0)(a)
        t = a["tables"]["spectra_metadata_precursors.parquet"]
        a["tables"]["spectra_metadata_precursors.parquet"] = col(t, "activation", pa.StructArray.from_arrays(
            [pa.array([35.0])], names=["collision_energy"]))
    case("fail", "activation_without_dissociation_method", "FAIL", "cv_term_placement_tables", no_dissociation)
    AUX = pa.struct([("data", pa.large_list(pa.field("item", pa.uint8(), nullable=False))), ("name", PARAM), ("data_type", pa.string()),
                     ("compression", pa.string()), ("items", pa.int64()), ("unit", pa.string())])
    def aux(count, typ=AUX, **over):
        one = {"data": [0, 0, 128, 63], "name": param("MS:1000786", "non-standard data array", string="tic trace"),
               "data_type": "MS:1000521", "compression": "MS:1000576", "items": 1, "unit": None, **over}
        return lambda a: setT(a, SM, T(a, SM).append_column("number_of_auxiliary_arrays", pa.array([count, 0, 0], pa.uint32()))
                              .append_column("auxiliary_arrays", pa.array([[{k: one[k] for k in [f.name for f in typ]}], [], []], pa.large_list(typ))))
    case("pass", "auxiliary_array", "PASS", edit=aux(1))
    case("pass", "auxiliary_array_count_wrong", "PASS", warn="aux_arrays_spectra_metadata", edit=aux(2))   # keyword-less count: warning
    case("fail", "auxiliary_array_compression_not_one", "FAIL", "aux_arrays_spectra_metadata", aux(1, compression="MS:1000521"))
    case("fail", "auxiliary_array_data_type_null", "FAIL", "aux_arrays_spectra_metadata", aux(1, data_type=None))
    case("fail", "auxiliary_array_without_items", "FAIL", "columns_spectra_metadata",
         aux(1, typ=pa.struct([f for f in AUX if f.name != "items"])))
    case("fail", "parameter_also_a_column", "FAIL", "parameter_not_in_column_and_list",
         lambda a: setT(a, SM, col(T(a, SM), "parameters", pa.array([[param("MS:1000511", "ms level", integer=1)], [], []], PARAMS))))
    def user_param(a):                                 # a parameter without accession beside a null term-marker value
        t = col(T(a, SM), "parameters", pa.array([[param(None, "operator note", string="rerun")], [], []], PARAMS))
        setT(a, SM, col(t, "spectra_combination", pa.array([None] * 3, pa.string())))
    case("pass", "uncontrolled_parameter", "PASS", edit=user_param)
    case("pass", "charge_state_as_float", "PASS",     # a promoted CV term "may use any Parquet data type"
         edit=lambda a: [with_precursor(0)(a), a["tables"].update({"spectra_metadata_selected_ions.parquet": pa.table({
             "source_index": pa.array([1], pa.uint64()), "precursor_index": pa.array([0], pa.uint64()),
             "selected_ion_mz": pa.array([445.1]), "charge_state": pa.array([2.0])})}),
             a["files"].update({"spectra_metadata_selected_ions.parquet": {"entity_type": "spectrum", "data_kind": "selected_ions", "column_mapping": []}})])
    case("pass", "proprietary_members_of_one_kind", "PASS", edit=lambda a: [a["members"].update({"v1.bin": b"1", "v2.bin": b"2"}),
         a["files"].update({"v1.bin": {"entity_type": "proprietary", "data_kind": "metadata"},
                            "v2.bin": {"entity_type": "proprietary", "data_kind": "metadata"}})])
    case("fail", "parameter_two_value_slots", "FAIL", "parameter_not_in_column_and_list",
         lambda a: setT(a, SM, col(T(a, SM), "parameters", pa.array([[param("MS:1000512", "filter string", string="FTMS", integer=1)], [], []], PARAMS))))
    case("fail", "parameter_repeats_marker_value", "FAIL", "parameter_not_in_column_and_list",
         lambda a: setT(a, SM, col(T(a, SM), "parameters", pa.array([[], [param("MS:1000579", "MS1 spectrum")], []], PARAMS))))
    case("fail", "centroids_in_data_table", "FAIL", "centroids_in_peaks_table",
         lambda a: setT(a, SM, col(T(a, SM), "spectrum_representation", pa.array(["MS:1000127"] * 3))))
    # provenance: CMS signatures assembled by hand (DER; io and struct imported at module level)
    def der(tag, *parts):
        body = b"".join(parts); n = len(body); k = (n.bit_length() + 7) // 8
        return bytes([tag]) + (bytes([n]) if n < 0x80 else bytes([0x80 | k]) + n.to_bytes(k, "big")) + body
    def oid(dotted):
        arcs = [int(x) for x in dotted.split(".")]; out = [40 * arcs[0] + arcs[1]]
        for v in arcs[2:]:
            enc = [v & 0x7F]; v >>= 7
            while v: enc.insert(0, 0x80 | (v & 0x7F)); v >>= 7
            out += enc
        return der(0x06, bytes(out))
    SHA512, ED25519 = ("2.16.840.1.101.3.4.2.3",), ("1.3.101.112",)
    def cms(digest, ctype="1.2.840.113549.1.7.2", dig=SHA512, alg=ED25519, attrs=("ct", "md")):
        """A CMS ContentInfo as provenance.md's Signing Process builds it, with a dummy signature value (the
        validator does not verify signatures). dig / alg: (OID, encoded parameters...) of the AlgorithmIdentifiers."""
        algid = lambda o, *p: der(0x30, oid(o), *p)
        attr = lambda o, v: der(0x30, oid(o), der(0x31, v))
        signed = {"ct": attr("1.2.840.113549.1.9.3", oid("1.2.840.113549.1.7.1")), "md": attr("1.2.840.113549.1.9.4", der(0x04, digest))}
        si = der(0x30, der(0x02, b"\x03"), der(0x80, b"\x01" * 20), algid(*dig), der(0xA0, *(signed[k] for k in attrs)),
                 algid(*alg), der(0x04, b"\x00" * 64))
        sd = der(0x30, der(0x02, b"\x03"), der(0x31, algid(*dig)), der(0x30, oid("1.2.840.113549.1.7.1")), der(0x31, si))
        return der(0x30, oid(ctype), der(0xA0, sd))
    def member_bytes(a, n):
        """The bytes write() produces for member n (Parquet output is deterministic)."""
        if n not in a["tables"]: return a["members"].get(n, b"")
        buf = io.BytesIO(); pq.write_table(a["tables"][n], buf, write_page_index=True); return buf.getvalue()
    def prov_sigs(a, rows, glob_prefix=False, data=None, index=None, **kw):
        """The CMS signature of each (filename, offset, length) row over the Digest Process (provenance.md);
        a glob node over the earlier signatures, with index and "*" first if glob_prefix. data: {row: bytes signed}."""
        u64 = lambda v: struct.pack("<Q", v % 2 ** 64)
        sigs, ix = [], list(range(len(rows))) if index is None else index
        for i, (fn, off, ln) in enumerate(rows):
            if fn == "*":                              # the signatures of the rows of lower index, in index order
                d = (u64(ix[i]) + b"*" if glob_prefix else b"") + b"".join(
                    s_ for _, s_ in sorted((ix[j], sigs[j]) for j in range(i) if ix[j] < ix[i]))
            else:
                d = (u64(ix[i]) + fn.encode() + b"".join(u64(v) for v in (off, ln) if v is not None)
                     + (data or {}).get(i, member_bytes(a, fn))[off or 0:None if ln is None else (off or 0) + ln])
            sigs.append(cms(hashlib.sha512(d).digest(), **kw))
        return sigs
    def prov(rows, fix=None, types=None, extra=None, index=None, **kw):
        """A provenance/signature table over rows (filename, offset, length) of the archive being built;
        fix(sigs) may change the signatures, types the offset / length column types, extra adds columns,
        index the index values (default 0, 1, 2, ...)."""
        def edit(a):
            sigs = prov_sigs(a, rows, index=index, **kw)
            if fix: fix(sigs)
            a["tables"]["provenance.parquet"] = pa.table({
                "index": pa.array(range(len(rows)) if index is None else index, pa.uint64()), "filename": pa.array([r[0] for r in rows], pa.string()),
                "offset": pa.array([r[1] for r in rows], (types or {}).get("offset", pa.uint64())),
                "length": pa.array([r[2] for r in rows], (types or {}).get("length", pa.uint64())),
                "signature": pa.array(sigs, pa.binary()), **(extra or {})})
            a["files"]["provenance.parquet"] = {"entity_type": "provenance", "data_kind": "signature"}
        return edit
    members = [(n, None, None) for n in ("spectra_metadata.parquet", "spectra_metadata_scans.parquet", "spectra_data.parquet")]
    case("pass", "provenance_table", "PASS", edit=prov(members + [("spectra_data.parquet", 4, 100), ("*", None, None)]))
    case("pass", "provenance_table_empty", "PASS", edit=lambda a: prov([])(a))
    case("fail", "provenance_no_final_glob", "FAIL", "provenance_table_structure", prov(members))
    def null_signature(a):
        prov(members + [("*", None, None)])(a)
        t = a["tables"]["provenance.parquet"]
        sigs = t.column("signature").to_pylist(); sigs[1] = None
        a["tables"]["provenance.parquet"] = col(t, "signature", pa.array(sigs, pa.binary()))
    case("fail", "provenance_null_signature", "FAIL", "provenance_table_structure", null_signature)
    case("fail", "provenance_path_traversal", "FAIL", "provenance_table_structure", prov(members + [("../outside", None, None), ("*", None, None)]))
    case("fail", "provenance_segment_before_whole", "FAIL", "provenance_table_structure",
         prov([("spectra_data.parquet", 4, 100)] + members + [("*", None, None)]))
    case("pass", "provenance_partial_coverage", "PASS", warn="provenance_table_structure", edit=prov(members[:1] + [("*", None, None)]))

    # ---- Imaging profile (docs/profiles/imaging.md, "What a validator checks")
    I = dict(imaging=True)
    pos = lambda c, arr: lambda a: setT(a, SC, col(T(a, SC), c, arr))
    scan_maps = lambda a: a["files"]["spectra_metadata_scans.parquet"]["column_mapping"]
    grid = lambda a: a["metadata"]["scan_settings_list"]
    case("fail", "imaging_no_position_y", "FAIL", "imaging_position_columns", drop(SC, "position_y"), **I)
    case("fail", "imaging_position_unmapped", "FAIL", "imaging_position_columns", lambda a: scan_maps(a).pop(), **I)
    case("fail", "imaging_position_wrong_term", "FAIL", "imaging_position_columns",
         lambda a: scan_maps(a)[-1].update(accession="IMS:1000050"), **I)
    case("fail", "imaging_position_not_integer", "FAIL", "imaging_position_columns", pos("position_x", pa.array([1.0, 2.0, 3.0])), **I)
    def with_z(a):
        setT(a, SC, T(a, SC).append_column("position_z", pa.array([1, 1, 2], pa.uint32())))
        scan_maps(a).append({"name": "position z", "path": "position_z", "accession": "IMS:1000052"})
    case("pass", "imaging_position_z", "PASS", edit=with_z, **I)
    case("fail", "imaging_position_half_set", "FAIL", "imaging_positions_paired", pos("position_y", pa.array([1, None, 1], pa.uint32())), **I)
    case("fail", "imaging_no_positioned_scan", "FAIL", "imaging_positions_paired",
         lambda a: [pos(c, pa.array([None] * 3, pa.uint32()))(a) for c in ("position_x", "position_y")], **I)
    case("pass", "imaging_unpositioned_scan", "PASS",      # a calibration scan belongs to no pixel
         edit=lambda a: [pos(c, pa.array([1, None, 2], pa.uint32()))(a) for c in ("position_x", "position_y")], **I)
    # Open item "Coordinate base": positions need not count from 1, and the pixel counts do not bound them
    case("pass", "imaging_positions_absolute", "PASS", edit=pos("position_x", pa.array([0, 5000, 5001], pa.uint32())), **I)
    case("fail", "imaging_grid_missing", "FAIL", "imaging_grid_settings", lambda a: a["metadata"].pop("scan_settings_list"), **I)
    case("fail", "imaging_grid_twice", "FAIL", "imaging_grid_settings", lambda a: grid(a).append({**grid(a)[0], "id": "grid2"}), **I)
    case("fail", "imaging_grid_count_zero", "FAIL", "imaging_grid_settings", lambda a: grid(a)[0]["parameters"][0].update(value=0), **I)
    case("fail", "imaging_pixel_size_no_unit", "FAIL", "imaging_grid_settings", lambda a: grid(a)[0]["parameters"][2].pop("unit"), **I)
    case("fail", "imaging_pixel_size_not_length", "FAIL", "imaging_grid_settings",
         lambda a: grid(a)[0]["parameters"][2].update(unit="UO:0000010"), **I)
    case("pass", "imaging_pixel_size_centimetre", "PASS", warn="imaging_length_unit_micrometre",
         edit=lambda a: grid(a)[0]["parameters"][2].update(unit="UO:0000015"), **I)
    case("pass", "imaging_no_pixel_size", "PASS", warn="imaging_pixel_size_present",   # SHOULD, omitted when unknown
         edit=lambda a: grid(a)[0].update(parameters=grid(a)[0]["parameters"][:2]), **I)
    on_branch = {**CV_IMS, "uri": IMS_URI.replace(IMS_URI.split("/")[5], "refs/heads/master")}
    case("fail", "imaging_ims_uri_on_branch", "FAIL", "imaging_ims_cv_pinned",
         lambda a: a["metadata"].update(cv_list=[CV_MS, CV_UO, on_branch]), **I)
    # the profile applies when metadata.imaging.enabled is true, and only then
    case("pass", "imaging_not_enabled", "PASS", quiet="imaging_position_columns",
         edit=lambda a: [a["metadata"]["imaging"].update(enabled=False), drop(SC, "position_y")(a)], **I)

    # ---- advisory: footer counters of the reference writer (not conformance)
    def footer(t, **kv):
        return lambda a: setT(a, t, T(a, t).replace_schema_metadata({**(T(a, t).schema.metadata or {}),
                                                                    **{k.encode(): str(v).encode() for k, v in kv.items()}}))
    case("pass", "footer_counters_consistent", "PASS", quiet="spectrum_count_agreement",
         edit=lambda a: [footer(SM, spectrum_count=3)(a), footer(SD, spectrum_count=3, spectrum_data_point_count=12)(a)])
    case("pass", "footer_count_wrong", "PASS", info="spectrum_count_agreement", edit=footer(SM, spectrum_count=5))
    case("pass", "footer_points_over_declared", "PASS", info="spectra_data_points_in_file", edit=footer(SD, spectrum_data_point_count=40))

    # ---- engine-scale
    def views(arr):
        """arr rebuilt with string_view / binary_view leaves and list_view lists (as arrow-rs or pyarrow write
        them with the Arrow schema stored): the same Parquet columns, other Arrow types on reading."""
        t, mask = arr.type, (pc.is_null(arr) if arr.null_count else None)
        if pa.types.is_struct(t):
            kids = [views(arr.field(i)) for i in range(t.num_fields)]
            return pa.StructArray.from_arrays(kids, fields=[pa.field(f.name, k.type, f.nullable, f.metadata)
                                                            for f, k in zip(t, kids)], mask=mask)
        if pa.types.is_list(t) or pa.types.is_large_list(t):
            offs = arr.offsets
            cls = pa.ListViewArray if pa.types.is_list(t) else pa.LargeListViewArray
            return cls.from_arrays(offs[:-1], pc.subtract(offs[1:], offs[:-1]), views(arr.values), mask=mask)
        if pa.types.is_string(t) or pa.types.is_large_string(t):
            return arr.cast(pa.string_view())
        if pa.types.is_binary(t) or pa.types.is_large_binary(t):
            return arr.cast(pa.binary_view())
        return arr
    def view_tables(a):
        for n, t in list(a["tables"].items()):
            cols = [views(c.combine_chunks()) for c in t.columns]
            a["tables"][n] = pa.Table.from_arrays(cols, schema=pa.schema(
                [pa.field(f.name, c.type, f.nullable, f.metadata) for f, c in zip(t.schema, cols)], metadata=t.schema.metadata))
    try:                                               # pyarrow < 18 neither casts nor writes view types (and reads them as plain)
        pq.write_table(pa.table({"s": pa.array(["a"]).cast(pa.string_view())}), io.BytesIO())
        writes_views = True
    except (pa.ArrowNotImplementedError, pa.ArrowInvalid):
        writes_views = False
    if not writes_views:                               # counted, so the stated fixture total holds on any pyarrow
        SKIPPED.extend(["view_types", "view_types_chunk", "view_types_dangling_reference"])
    if writes_views:                                   # view types are the plain types (parquet.md); pyarrow's
        case("pass", "view_types", "PASS", edit=view_tables, chromatograms=True, wavelength=True, imaging=True)
        case("pass", "view_types_chunk", "PASS", edit=view_tables, layout="chunk")   # unique() read a null string_view as ''
        case("fail", "view_types_dangling_reference", "FAIL", "spectrum_data_processing_fk",
             lambda a: [setT(a, SM, col(T(a, SM), "data_processing_id", pa.array([None, "nope", None]))), view_tables(a)])
    # untrusted JSON nested deeper than a recursive validator goes: a finding, not "rule ... raised"
    case("fail", "array_index_nested_too_deeply", "FAIL", "array_index_valid",
         lambda a: setT(a, SD, T(a, SD).replace_schema_metadata({b"spectrum_array_index": b"[" * 100000 + b"]" * 100000})))
    try:                                               # container.md, Encryption: encrypted Parquet is conformant
        import base64, datetime, pyarrow.parquet.encryption as pe
        class _Kms(pe.KmsClient):
            def __init__(self, cfg): super().__init__()
            def wrap_key(self, key, master): return base64.b64encode(key)
            def unwrap_key(self, wrapped, master): return base64.b64decode(wrapped)
        def encrypted(a, t, cols=None):
            """Table t stored as a raw member, Parquet-encrypted: the leaf columns `cols` with a plaintext footer,
            or every leaf with an encrypted footer (column keys only: pyarrow 17 has no uniform_encryption)."""
            tbl, buf = a["tables"].pop(t + ".parquet"), io.BytesIO()
            if cols is None:
                pq.write_table(tbl, buf); s = pq.ParquetFile(io.BytesIO(buf.getvalue())).schema
                buf = io.BytesIO()
            cfg = pe.EncryptionConfiguration(footer_key="k", plaintext_footer=cols is not None, data_key_length_bits=128,
                                             column_keys={"k": cols or [s.column(i).path for i in range(len(s))]},
                                             cache_lifetime=datetime.timedelta(minutes=1))
            props = pe.CryptoFactory(lambda cfg: _Kms(cfg)).file_encryption_properties(pe.KmsConnectionConfig(), cfg)
            pq.write_table(tbl, buf, write_page_index=True, encryption_properties=props)
            a["members"][t + ".parquet"] = buf.getvalue()
        # an unreadable (encrypted-footer) scan table is no missing one (imaging.md positions live there)
        case("pass", "imaging_scans_footer_encrypted", "PASS", quiet="imaging_position_columns",
             edit=lambda a: encrypted(a, SC), imaging=True)
        def model_encrypted(a):
            """A null-marked table whose metadata carries the model column, encrypted: present, not absent."""
            setT(a, SD, signal("spectrum", S, MZ, IN, null_marked=True))
            setT(a, SM, T(a, SM).append_column("polynomial_delta_coordinate_interpolation_parameters",
                                               pa.array([[0.0, 1e-6, 0.0]] * 3, pa.large_list(pa.float64()))))
            encrypted(a, SM, ["polynomial_delta_coordinate_interpolation_parameters.list.element"])
        case("pass", "null_marking_model_encrypted", "PASS", quiet="array_index_valid", edit=model_encrypted)
    except ImportError:                                # pyarrow built without Parquet encryption
        pass

    # ---- index-container
    # conformance.md: "The same requirements apply to an unpacked archive" — a dot-file is a member too
    case("fail", "unlisted_dotfile", "FAIL", "members_listed", lambda a: a["members"].update({".DS_Store": b"\x00\x00\x00\x01Bud1"}))
    def two_of(entity, kind):                          # data-kinds.md: at most one instance of each data_kind per entity_type
        def edit(a):
            for n in ("x1.bin", "x2.bin"):
                a["members"][n] = b"x"; a["files"][n] = {"entity_type": entity, "data_kind": kind}
        return edit
    case("fail", "sdrf_twice", "FAIL", "index_files_present", two_of("other", "sdrf"))
    case("fail", "unrecognised_entity_kind_twice", "FAIL", "index_files_present", two_of("opt_feature", "metadata"))
    def pare_only(a):                                  # PARE at both ends, but no footer that fits: no encrypted Parquet
        del a["tables"]["spectra_data.parquet"]
        a["members"]["spectra_data.parquet"] = b"PARE" + bytes(40) + (10 ** 6).to_bytes(4, "little") + b"PARE"
    case("fail", "pare_without_footer", "FAIL", "index_files_present", pare_only)
    # JSON Schema patterns are ECMA-262: `$` is the end of input and \d is [0-9]
    case("fail", "version_trailing_newline", "FAIL", "index_schema_valid", lambda a: a["metadata"].update(version="0.9.0\n"))
    case("fail", "version_non_ascii_digits", "FAIL", "index_schema_valid", lambda a: a["metadata"].update(version="٠.٩.٠"))
    case("fail", "start_time_no_such_day", "FAIL", "index_schema_valid",
         lambda a: a["metadata"]["run"].update(start_time="2026-02-30T10:00:00Z"))
    case("pass", "start_time_leap_day", "PASS", edit=lambda a: a["metadata"]["run"].update(start_time="2028-02-29T23:59:60+01:00"))
    def rename(names):                                 # members found through the index, whatever they are called
        def edit(a):
            for k in ("tables", "files"):
                a[k] = {names.get(n, n): v for n, v in a[k].items()}
        return edit
    case("pass", "members_named_like_other_tables", "PASS", chromatograms=True, edit=rename({
        "spectra_data.parquet": "chromatograms_data", "chromatograms_data.parquet": "spectra_data",
        "spectra_metadata.parquet": "spectra_metadata_scans", "spectra_metadata_scans.parquet": "spectra_metadata"}))
    def all_nan(a):                                    # parquet-cpp writes no column index for an all-NaN page
        setT(a, SM, T(a, SM).append_column("opt_noise", pa.array([float("nan")] * 3)))
        mapping(a, SM, name="noise level", path="opt_noise", accession=None)
    case("pass", "float_column_without_column_index", "PASS", edit=all_nan)

    # ---- metadata-cv: JSON metadata of the index and controlled vocabularies
    MD = lambda a: a["metadata"]
    sf = lambda a: MD(a)["file_description"]["source_files"]
    def precursor_params(plist):                       # a parameters list nested in the activation group
        def edit(a):
            a["tables"]["spectra_metadata_precursors.parquet"] = pa.table({
                "source_index": pa.array([1], pa.uint64()), "precursor_index": pa.array([0], pa.uint64()),
                "activation": pa.StructArray.from_arrays([pa.array(["MS:1000133"], pa.string()), pa.array([plist], PARAMS)],
                                                         names=["dissociation_method", "parameters"])})
            a["files"]["spectra_metadata_precursors.parquet"] = {"entity_type": "spectrum", "data_kind": "precursors", "column_mapping": []}
        return edit
    # cv_list_declared: CURIEs where the specification puts them, nested parameters lists included
    case("fail", "cv_undeclared_in_group_parameters", "FAIL", "cv_list_declared",
         precursor_params([param("XX:0000001", "vendor term")]))
    def aux_named(a):                                  # an auxiliary array's name is a param (auxiliary_array.json)
        aux = pa.struct([("data", pa.large_list(pa.uint8())), ("name", PARAM), ("data_type", pa.string()),
                         ("compression", pa.string()), ("items", pa.int64())])
        rows = [[{"data": [0, 0, 128, 63], "name": param("XX:0000002", "vendor trace"), "data_type": "MS:1000521",
                  "compression": "MS:1000576", "items": 1}], [], []]
        setT(a, SM, col(col(T(a, SM), "auxiliary_arrays", pa.array(rows, pa.large_list(aux))),
                        "number_of_auxiliary_arrays", pa.array([1, 0, 0], pa.uint32())))
    case("fail", "cv_undeclared_in_auxiliary_array_name", "FAIL", "cv_list_declared", aux_named)
    case("pass", "writer_footer_json_not_cv", "PASS", quiet="cv_list_declared",     # a footer key the spec does not define
         edit=lambda a: setT(a, SM, T(a, SM).replace_schema_metadata({**(T(a, SM).schema.metadata or {}),
                                                                      b"opt_writer": b'{"unit": "x:y", "accession": "LIMS:1"}'})))
    case("pass", "cv_id_not_the_prefix", "PASS", warn="cv_list_declared",           # cv_list.md: the id SHOULD be the prefix
         edit=lambda a: MD(a).update(cv_list=[{**CV_MS, "id": "PSI-MS"}, CV_UO]))
    case("fail", "cv_undeclared_beside_unused_entry", "FAIL", "cv_list_declared",
         lambda a: MD(a).update(cv_list=[CV_MS, {"id": "EFO", "version": "3.70.0",
                                                 "uri": "http://www.ebi.ac.uk/efo/releases/v3.70.0/efo.owl"}]))
    case("pass", "cv_declared_twice", "PASS", warn="id_references",                 # x-key-space: lower-case "must"
         edit=lambda a: MD(a)["cv_list"].append(dict(CV_UO)))
    case("pass", "no_source_files", "PASS", warn="id_references",                   # spectra.md: "If no source files are present"
         edit=lambda a: MD(a)["file_description"].update(source_files=[]))
    # cv_list_uri_fixed_release
    cvl = lambda **ms: lambda a: MD(a).update(cv_list=[{**CV_MS, **ms}, CV_UO])
    case("pass", "cv_uri_on_branch", "PASS", warn="cv_list_uri_fixed_release",
         edit=cvl(uri="https://raw.githubusercontent.com/HUPO-PSI/psi-ms-CV/master/psi-ms.obo"))
    case("pass", "cv_uri_unversioned_purl", "PASS", warn="cv_list_uri_fixed_release",
         edit=lambda a: MD(a).update(cv_list=[CV_MS, {**CV_UO, "uri": "http://purl.obolibrary.org/obo/uo.obo"}]))
    case("pass", "cv_uri_names_other_release", "PASS", warn="cv_list_uri_fixed_release",
         edit=cvl(uri="https://raw.githubusercontent.com/HUPO-PSI/psi-ms-CV/v4.2.17/psi-ms.obo"))
    case("fail", "cv_version_empty", "FAIL", "cv_list_declared", edit=cvl(version=""))   # conformance.md:25 "with uri and version"
    case("pass", "cv_uri_fixed_release_forms", "PASS", quiet="cv_list_uri_fixed_release",   # cv_list.md examples; a CV's own scheme
         edit=lambda a: MD(a).update(cv_list=[{**CV_MS, "version": "4.2.12", "uri": "http://purl.obolibrary.org/obo/ms/4.2.12/psi-ms.obo"},
                                              CV_UO, {"id": "NCIT", "version": "24.01e",
                                                      "uri": "http://purl.obolibrary.org/obo/ncit/releases/2024-01-01/ncit.obo"}]))
    # param_name_matches_cv (param.md: SHOULD; readers MUST NOT reject)
    case("pass", "param_name_differs", "PASS", warn="param_name_matches_cv",
         edit=lambda a: MD(a)["software_list"].append({"id": "pwiz", "version": "3.0", "parameters": [
             {"accession": "MS:1000615", "name": "ProteoWizard"}]}))
    case("pass", "param_name_other_case", "PASS", quiet="param_name_matches_cv",
         edit=lambda a: MD(a)["file_description"].update(contents=[{"accession": "MS:1000579", "name": "ms1 Spectrum"}]))
    case("pass", "param_name_differs_in_group_parameters", "PASS", warn="param_name_matches_cv",
         edit=precursor_params([param("MS:1000045", "CE", float=35.0)]))
    # custom_software_named (software.md: SHOULD)
    case("pass", "custom_software_without_name", "PASS", warn="custom_software_named",
         edit=lambda a: MD(a)["software_list"][0].update(parameters=[{"accession": "MS:1000799", "name": "custom unreleased software tool"}]))
    # cv_term_placement_prose: the source-file SHOULDs (file_description.md checksum, spectra.md nativeID format)
    case("pass", "source_file_without_checksum", "PASS", warn="cv_term_placement_prose",
         edit=lambda a: sf(a)[0].update(parameters=sf(a)[0]["parameters"][:2]))
    case("pass", "default_source_file_without_native_id_format", "PASS", warn="cv_term_placement_prose",
         edit=lambda a: sf(a)[0]["parameters"].pop(1))
    case("pass", "other_source_file_without_native_id_format", "PASS", quiet="cv_term_placement_prose",
         edit=lambda a: sf(a).append({"id": "sf2", "name": "run.mzML", "location": "file:///data", "parameters": [
             {"accession": "MS:1000584", "name": "mzML format"}, {"accession": "MS:1000569", "name": "SHA-1", "value": "1" * 40}]}))
    def chromatograms_only(a):                         # the nativeID SHOULD is about spectrum ids
        for t in (SM, SC, SD):
            a["tables"].pop(t + ".parquet"); a["files"].pop(t + ".parquet")
        sf(a)[0]["parameters"].pop(1)
    case("pass", "no_spectra_no_native_id_format", "PASS", quiet="cv_term_placement_prose", edit=chromatograms_only, chromatograms=True)
    # sdrf_sample_names (sample.md: SHOULD)
    def sdrf(text, *names):
        def edit(a):
            a["members"]["run.sdrf.tsv"] = text if isinstance(text, bytes) else text.encode()
            a["files"]["run.sdrf.tsv"] = {"entity_type": "other", "data_kind": "sdrf"}
            MD(a)["sample_list"] = [{"id": f"s{i}", "name": n, "parameters": []} for i, n in enumerate(names)]
        return edit
    SDRF = ("Source Name\tcharacteristics[organism]\tcomment[data file]\r\n"
            "liver 1\thomo sapiens\trun.raw\r\nliver 2\thomo sapiens\tother.raw\r\n")
    case("pass", "sdrf_sample_name_matches", "PASS", quiet="sdrf_sample_names", edit=sdrf("﻿" + SDRF, "liver 1"))
    case("pass", "sdrf_sample_name_differs", "PASS", warn="sdrf_sample_names", edit=sdrf(SDRF, "Liver1"))
    case("pass", "sdrf_sample_of_another_run", "PASS", warn="sdrf_sample_names", edit=sdrf(SDRF, "liver 2"))
    case("pass", "sdrf_without_source_name", "PASS", warn="sdrf_sample_names", edit=sdrf("characteristics[organism]\nhomo sapiens\n", "liver 1"))
    case("pass", "sdrf_not_text", "PASS", warn="sdrf_sample_names", edit=sdrf(b"\xff\xfe\x00\x01garbage", "liver 1"))
    # foreign keys into the index: a nested (map) column is the columns rule's finding, not a raised rule
    case("fail", "scan_instrument_configuration_id_map_typed", "FAIL", "columns_spectra_metadata_scans",
         quiet="scan_instrument_configuration_fk",
         edit=lambda a: setT(a, SC, col(T(a, SC), "instrument_configuration_id",
                                        pa.array([[(0, 0)]] * 3, pa.map_(pa.uint32(), pa.uint32())))))

    # ---- signal-point: the array index, the point layout, null marking, the parallel time column
    ai = lambda t, entity, fn: lambda a: edit_index_entries(a, t, entity, fn)
    def arrays_of(a, t=SD, group="point"):
        c = T(a, t).column(group).combine_chunks()
        return {f.name: c.field(f.name) for f in c.type}
    def regroup(a, arrays, fn=None, t=SD, entity="spectrum", group="point"):
        """Table t rebuilt as the group `group` of `arrays` ({name: Arrow array}); fn(doc) edits its array index."""
        doc = array_index(T(a, t), entity)
        if fn: fn(doc)
        setT(a, t, set_array_index(pa.table({group: pa.StructArray.from_arrays(list(arrays.values()), names=list(arrays))}),
                                   entity, doc))
    def chunk_field(name, values, t=SD, entity="spectrum"):
        """A chunked table t whose field `name` holds `values`."""
        def edit(a):
            arrs = arrays_of(a, t, group="chunk")
            arrs[name] = pa.array(values, arrs[name].type)
            regroup(a, arrs, t=t, entity=entity, group="chunk")
        return edit
    case("fail", "array_index_entry_twice", "FAIL", "array_index_valid",
         ai(SD, "spectrum", lambda doc: doc["entries"].append(dict(doc["entries"][2]))))
    case("fail", "array_index_path_below_column", "FAIL", "array_index_valid",
         ai(SD, "spectrum", lambda doc: doc["entries"][1].update(path="point.mz.value")))
    case("fail", "array_index_context_other_entity", "FAIL", "array_index_valid",
         ai(SD, "spectrum", lambda doc: doc["entries"][2].update(context="chromatogram")))
    case("fail", "array_index_data_type_not_stored_type", "FAIL", "array_index_valid",   # float64 m/z declared 32-bit
         ai(SD, "spectrum", lambda doc: doc["entries"][1].update(data_type="MS:1000521")))
    case("pass", "array_index_narrow_integer_intensity", "PASS", quiet="array_index_valid",    # no PSI-MS term for 16 bits
         edit=lambda a: regroup(a, {**arrays_of(a), "intensity": arrays_of(a)["intensity"].cast(pa.int16())},
                                lambda doc: doc["entries"][2].update(data_type="MS:1000519")))
    case("fail", "array_index_transform_not_curie", "FAIL", "array_index_valid",
         ai(SD, "spectrum", lambda doc: doc["entries"][2].update(transform="zero trimming")))
    case("fail", "array_index_term_not_in_declared_release", "FAIL", "array_index_valid",
         ai(SD, "spectrum", lambda doc: doc["entries"][2].update(array_type="MS:1999999")))
    case("pass", "array_index_term_of_newer_release", "PASS", quiet="array_index_valid",
         edit=lambda a: [ai(SD, "spectrum", lambda doc: doc["entries"][2].update(array_type="MS:1999999"))(a),
                         a["metadata"].update(cv_list=[{**CV_MS, "version": "4.99.0", "uri": CV_MS["uri"].replace("4.2.18", "4.99.0")}, CV_UO])])
    case("fail", "wavelength_array_index_checked", "FAIL", "array_index_valid", wavelength=True,
         edit=ai("wavelength_spectra_data", "wavelength_spectrum", lambda doc: doc["entries"][1].update(array_type="MS:1000040")))
    case("pass", "zero_filled_intensity_on_chromatogram", "PASS", quiet="array_index_valid", chromatograms=True,  # MS:1003901 alone
         edit=ai("chromatograms_data", "chromatogram", lambda doc: doc["entries"][2].update(transform="MS:1003901")))
    U8 = pa.large_list(pa.field("item", pa.uint8(), nullable=False))
    case("fail", "chunk_transform_not_bytes", "FAIL", "chunk_transform_columns", layout="chunk",
         edit=extra_list("intensity_numpress_slof_bytes", slof, [[1.0, 2.0]] * 3, pa.large_list(pa.float32()), drop_plain=True))
    case("fail", "chunk_opaque_transform_on_secondary", "FAIL", "array_index_valid", layout="chunk",
         edit=ai(SD, "spectrum", lambda doc: doc["entries"][5].update(transform="MS:1002314")))
    linear = lambda unit: entry("spectrum", "chunk.mz_numpress_linear_bytes", "MS:1000514", "m/z array", "MS:1000523", unit,
                                "chunk_transform", transform="MS:1002312")
    case("pass", "chunk_numpress_entry_copies_values", "PASS", quiet="chunk_transform_columns", layout="chunk",
         edit=extra_list("mz_numpress_linear_bytes", linear("MS:1000040"), [[1, 2, 3]] * 3, U8))
    # an axis Numpress entry that differs from chunk_values: chunk-decode's chunk_numpress_entry_differs (chunk_transform_columns)
    # the parallel time column (signal-data.md, Parallel time index); scans.scan_start_time is 0.0, 0.1, 0.2
    def with_time(values, typ=pa.float64(), name="spectrum_time"):
        def edit(a):
            arrs = arrays_of(a)
            regroup(a, {"spectrum_index": arrs["spectrum_index"], name: pa.array(values, typ), "mz": arrs["mz"],
                        "intensity": arrs["intensity"]},
                    lambda doc: doc["entries"].insert(1, entry("spectrum", f"point.{name}", "MS:1000595", "time array",
                                                               "MS:1000523", "UO:0000031", "index")))
        return edit
    TIME = [0.0] * 4 + [0.1] * 4 + [0.2] * 4
    case("pass", "parallel_time_column", "PASS", quiet="signal_arrays_ordered", edit=with_time(TIME))
    case("fail", "parallel_time_column_float32", "FAIL", "array_index_valid", with_time(TIME, pa.float32()))
    case("fail", "parallel_time_column_varies", "FAIL", "signal_arrays_ordered", with_time([0.0] * 3 + [0.05] + TIME[4:]))
    case("fail", "parallel_time_column_not_scan_start", "FAIL", "signal_arrays_ordered", with_time([0.5] * 4 + TIME[4:]))
    case("pass", "parallel_time_column_misnamed", "PASS", warn="signal_array_conventions", edit=with_time(TIME, name="rt"))
    # order: ties of rank, unsigned 64-bit axes, chunk bounds
    def rank_tie(a):                                   # two arrays of rank 1: each is ordered within the entity
        setT(a, SD, signal("spectrum", S, desc, [1., 2., 3., 4.] * 3))
        edit_index_entries(a, SD, "spectrum", lambda doc: doc["entries"][2].update(sorting_rank=1))
    case("fail", "sorting_rank_tie_unsorted_axis", "FAIL", "signal_arrays_ordered", rank_tie)
    def uint_axis(values):
        return lambda a: regroup(a, {**arrays_of(a), "mz": pa.array(values, pa.uint64())},
                                 lambda doc: doc["entries"][1].update(array_type="MS:1000786", array_name="tof bin",
                                                                      data_type="MS:1000522", unit=None))
    big = 2 ** 63 + 5
    case("pass", "uint64_axis_above_2_63", "PASS", edit=uint_axis([10, 20, 30, big] * 3))
    case("fail", "uint64_axis_decreasing_above_2_63", "FAIL", "signal_arrays_ordered", uint_axis([big, 10, 20, 30] * 3))
    case("pass", "ranked_text_array_not_ordered", "PASS", quiet="signal_arrays_ordered",
         edit=lambda a: regroup(a, {**arrays_of(a), "label": pa.array(list("dcba") * 3)}, lambda doc: doc["entries"].append(
             entry("spectrum", "point.label", "MS:1000786", "label", "MS:1001479", None, "point", 2))))
    case("fail", "chunk_start_null", "FAIL", "signal_arrays_ordered", chunk_field("mz_chunk_start", [None, 100., 100.]), layout="chunk")
    case("fail", "chunk_start_nan", "FAIL", "signal_arrays_ordered", chunk_field("mz_chunk_start", [float("nan"), 100., 100.]),
         layout="chunk")
    case("pass", "chunk_points_counted_from_axis", "PASS", layout="chunk",     # spectrum 2 stores no intensity
         edit=chunk_field("intensity", [IN[:4], IN[:4], None]))
    def chunked_traces(a):                             # chunked chromatograms, one trace without intensity values, and
        setT(a, CM, pa.table({"index": pa.array([0, 1], pa.uint64()),   # chunked wavelength spectra
                              "id": pa.array(["TIC", "pressure"], pa.large_string()),
                              "chromatogram_type": pa.array(["MS:1000235", "MS:1003019"], pa.string()),
                              "number_of_data_points": pa.array([3, 3], pa.uint64())}))
        setT(a, CD, signal("chromatogram", [0] * 3 + [1] * 3, [0.0, 0.1, 0.2] * 2, [1., 2., 3.] * 2, "time",
                           ("MS:1000595", "time array", "UO:0000031"), layout="chunk"))
        chunk_field("intensity", [[1., 2., 3.], None], CD, "chromatogram")(a)
        setT(a, "wavelength_spectra_data", signal("wavelength_spectrum", [0, 0, 0], [200., 250., 300.], [1., 2., 3.],
                                                  "wavelength", ("MS:1000617", "wavelength array", "UO:0000018"), layout="chunk"))
    case("pass", "chunked_chromatograms_and_wavelength_spectra", "PASS", quiet="per_chromatogram_data_points", layout="chunk",
         chromatograms=True, wavelength=True, edit=chunked_traces)
    # null marking, per entity and per chunk
    marked = lambda a: setT(a, SD, signal("spectrum", S, nulled, [None, 4., 3., None] + IN[4:], null_marked=True))
    case("fail", "null_marked_intensity_interpolation_transform", "FAIL", "signal_arrays_ordered",
         lambda a: [model(a), marked(a), ai(SD, "spectrum", lambda doc: doc["entries"][2].update(transform="MS:1003902"))(a)])
    def zero_run(intensity):
        def edit(a):
            model(a)
            setT(a, SD, signal("spectrum", [0] * 6 + S[4:], [None, 200., 250., 300., 350., None] + MZ[4:],
                               intensity + IN[4:], null_marked=True))
            setT(a, SM, col(T(a, SM), "number_of_data_points", pa.array([6, 4, 4], pa.uint64())))
        return edit
    case("fail", "null_marked_zero_run_not_stripped", "FAIL", "signal_arrays_ordered", zero_run([None, 0., 0., 0., 4., None]))
    case("pass", "null_marked_two_zeros", "PASS", warn="signal_arrays_ordered",   # read as 0, the leading null makes three
         edit=zero_run([None, 0., 0., 5., 4., None]))
    def unused_intensity(a):                           # spectrum 2 keeps its intensity in a second, unmarked array
        model(a)
        marked(a)
        arrs = arrays_of(a)
        regroup(a, {**arrs, "intensity": pa.array(arrs["intensity"].to_pylist()[:8] + [None] * 4, pa.float32()),
                    "intensity_counts": pa.array([None] * 8 + [5, 4, 3, 2], pa.int32())},
                lambda doc: doc["entries"].append(dict(entry("spectrum", "point.intensity_counts", "MS:1000515", "intensity array",
                                                             "MS:1000519", "MS:1000131", "point"), buffer_priority="secondary")))
    case("pass", "null_marked_second_intensity_array_unused", "PASS", quiet="array_index_valid", edit=unused_intensity)
    case("pass", "chunk_null_marked", "PASS", layout="chunk",
         edit=lambda a: [model(a), setT(a, SD, signal("spectrum", S, nulled, [None, 4., 3., None] + IN[4:], layout="chunk",
                                                      null_marked=True))])
    case("fail", "chunk_nulls_without_null_marking", "FAIL", "signal_arrays_ordered", layout="chunk",
         edit=lambda a: setT(a, SD, signal("spectrum", S, nulled, [None, 4., 3., None] + IN[4:], layout="chunk")))
    # SHOULD-level conventions (warnings)
    case("pass", "primary_array_not_under_short_name", "PASS", warn="signal_array_conventions",
         edit=lambda a: regroup(a, {("mass" if k == "mz" else k): v for k, v in arrays_of(a).items()},
                                lambda doc: doc["entries"][1].update(path="point.mass")))
    case("pass", "buffer_priority_absent", "PASS", warn="signal_array_conventions",
         edit=ai(SD, "spectrum", lambda doc: doc["entries"][2].pop("buffer_priority")))
    case("pass", "two_primary_arrays_of_one_type", "PASS", warn="signal_array_conventions",
         edit=lambda a: [unused_axis(a), edit_index_entries(a, SD, "spectrum", lambda doc: doc["entries"][3].update(buffer_priority="primary"))])
    second = lambda values: lambda a: regroup(a, {**arrays_of(a), "intensity_counts": pa.array(values, pa.int32())},
                                              lambda doc: doc["entries"].append(dict(entry(
                                                  "spectrum", "point.intensity_counts", "MS:1000515", "intensity array",
                                                  "MS:1000519", "MS:1000131", "point"), buffer_priority="secondary")))
    case("pass", "two_arrays_of_one_type_in_one_row", "PASS", warn="signal_array_conventions", edit=second([5, 4, 3, 2] * 3))
    case("pass", "array_of_a_shared_type_null_throughout", "PASS", warn="signal_array_conventions", edit=second([None] * 12))

    # ---- chunk-decode: inside the chunks (chunked-layout.md, Chunk encodings); base(layout="chunk") has one chunk
    # per spectrum: start 100, end 400, chunk_values [200, 300, 400] (MS:1000576), intensity [5, 4, 3, 2]
    def numpress(xs, fp=1e5):
        """MS-Numpress linear bytes of xs (MSNumpress.cpp encodeLinear) as a list of ints."""
        ints, half = [int(x * fp + 0.5) for x in xs], []
        out = bytearray(struct.pack(">d", fp)) + b"".join(struct.pack("<I", v & 0xFFFFFFFF) for v in ints[:2])
        for k in range(2, len(ints)):
            d = (ints[k] - 2 * ints[k - 1] + ints[k - 2]) & 0xFFFFFFFF
            nib, ones = [(d >> 4 * i) & 15 for i in range(8)], d >> 28 == 15
            lead = next((i for i in range(8) if nib[7 - i] != (15 if ones else 0)), 7 if ones else 8)
            half += [lead + 8 * ones] + nib[:8 - lead]
        half += [0] * (len(half) % 2)
        return list(out + bytes(h << 4 | l for h, l in zip(half[0::2], half[1::2])))
    BYTES = pa.large_list(pa.field("item", pa.uint8(), nullable=False))
    GRID = pa.struct([("grid_type", pa.string()), ("parameters", pa.large_list(pa.float64())), ("indices", pa.large_list(pa.uint32()))])
    ax_entry = lambda path, fmt, tr=None, **kw: {**entry("spectrum", path, "MS:1000514", "m/z array", "MS:1000523", "MS:1000040", fmt,
                                                        transform=tr), **kw}
    def chunks(**over):
        """The chunked spectra_data of base(layout="chunk") with columns replaced (name=array) or added
        (name=(array, array index entry)); `_entries=fn(doc)` edits the array index."""
        def edit(a):
            c, doc = T(a, SD).column("chunk").combine_chunks(), array_index(T(a, SD), "spectrum")
            names = [f.name for f in c.type]; arrs = {n: c.field(n) for n in names}
            for k, v in over.items():
                if k == "_entries": v(doc); continue
                if isinstance(v, tuple): v, e = v; doc["entries"].append(e)
                names += [] if k in arrs else [k]; arrs[k] = v
            setT(a, SD, set_array_index(pa.table({"chunk": pa.StructArray.from_arrays([arrs[n] for n in names], names=names)}),
                                        "spectrum", doc))
        return edit
    enc = lambda c: pa.array([c] * 3, pa.string())
    vals = lambda *rows: pa.array(list(rows) * (3 // len(rows)), pa.large_list(pa.float64()))
    npl = lambda *rows, **kw: (pa.array([numpress(r, **kw) for r in rows] * (3 // len(rows)), BYTES),
                               ax_entry("chunk.mz_numpress_linear_bytes", "chunk_transform", "MS:1002312"))
    def grid_col(gtype, params, idx, typ=GRID):
        return (pa.array([{"grid_type": gtype, "parameters": params, "indices": idx}] * 3, typ),
                ax_entry("chunk.mz_grid", "chunk_transform", "MS:1003826"))
    C, CC = dict(layout="chunk"), "chunk_contents"
    case("pass", "chunk_delta_encoded", "PASS", edit=chunks(chunk_encoding=enc("MS:1003089"), mz_chunk_values=vals([100., 100., 100.])), **C)
    case("pass", "chunk_numpress_linear", "PASS", **C,
         edit=chunks(chunk_encoding=enc("MS:1002312"), mz_chunk_values=vals([]), mz_numpress_linear_bytes=npl([100., 200., 300., 400.])))
    residuals = [100., 100.5, 150.25, 160., 400., 640.]  # positive, negative and zero residuals, a padded last byte
    case("pass", "chunk_numpress_residuals", "PASS", **C,
         edit=lambda a: [chunks(chunk_encoding=enc("MS:1002312"), mz_chunk_values=vals([]), mz_chunk_end=pa.array([640.] * 3),
                                mz_numpress_linear_bytes=npl(residuals), intensity=pa.array([[1.] * 6] * 3, pa.large_list(pa.float32())))(a),
                         setT(a, SM, col(T(a, SM), "number_of_data_points", pa.array([6] * 3, pa.uint64())))])
    case("pass", "chunk_grid_encoded", "PASS", **C,             # x = (b + i a) / c with [b, a, c] = [0, 0.5, 1], indices delta-encoded
         edit=chunks(chunk_encoding=enc("MS:1003826"), mz_chunk_values=vals([]), mz_grid=grid_col("MS:1003824", [0., .5, 1.], [200, 200, 200, 200])))
    case("pass", "chunk_grid_square_root", "PASS", **C,         # x = (b + i a)^2 / c: sqrt(x) = 10, 14.14, 17.32, 20 at a = 0.001
         edit=chunks(chunk_encoding=enc("MS:1003826"), mz_chunk_values=vals([]), mz_grid=grid_col(
             "MS:1003825", [0., .001], [10000, 4142, 3179, 2679]), mz_chunk_end=pa.array([20.0 ** 2] * 3)))
    def null_marked(a):                                # spectrum 0: [100, 110, null, null, 300, 310]; 1: [null, 200, 300, 400]
        chunks(chunk_encoding=enc("MS:1003089"), mz_chunk_start=pa.array([100., 200., 100.]), mz_chunk_end=pa.array([310., 400., 400.]),
               mz_chunk_values=pa.array([[10., None, None, 300., 10.], [None, 200., 100., 100.], [100., 100., 100.]], pa.large_list(pa.float64())),
               intensity=pa.array([[5., 4., None, None, 3., 2.], [None, 4., 3., 2.], [5., 4., 3., 2.]], pa.large_list(pa.float32())),
               _entries=lambda doc: [doc["entries"][3].update(transform="MS:1003902"), doc["entries"][5].update(transform="MS:1003901")])(a)
        setT(a, SM, col(T(a, SM), "number_of_data_points", pa.array([6, 4, 4], pa.uint64())))
        model(a)
    case("pass", "chunk_null_marked_delta", "PASS", edit=null_marked, **C)
    case("fail", "chunk_values_include_start", "FAIL", CC, chunks(mz_chunk_values=vals(MZ[:4])), **C)   # decoded: 5 points, intensity 4
    case("fail", "chunk_delta_end_mismatch", "FAIL", CC, **C,
         edit=chunks(chunk_encoding=enc("MS:1003089"), mz_chunk_values=vals([100., 100., 100.]), mz_chunk_end=pa.array([500.] * 3)))
    case("fail", "chunk_delta_negative", "FAIL", CC, chunks(chunk_encoding=enc("MS:1003089"), mz_chunk_values=vals([150., -50., 200.])), **C)
    case("fail", "chunk_values_unsorted", "FAIL", CC, chunks(mz_chunk_values=vals([300., 200., 400.])), **C)
    case("fail", "chunk_start_null_delta", "FAIL", CC, **C,
         edit=chunks(chunk_encoding=enc("MS:1003089"), mz_chunk_values=vals([100., 100., 100.]), mz_chunk_start=pa.array([None, 100., 100.], pa.float64())))
    def null_run(a):
        chunks(chunk_encoding=enc("MS:1003089"), mz_chunk_end=pa.array([400.] * 3),
               mz_chunk_values=pa.array([[None, None, None, 400.]] * 3, pa.large_list(pa.float64())),
               intensity=pa.array([[5., None, None, None, 2.]] * 3, pa.large_list(pa.float32())),
               _entries=lambda doc: [doc["entries"][3].update(transform="MS:1003902"), doc["entries"][5].update(transform="MS:1003901")])(a)
        setT(a, SM, col(T(a, SM), "number_of_data_points", pa.array([5] * 3, pa.uint64())))
    case("fail", "chunk_null_run_of_three", "FAIL", CC, null_run, **C)
    case("fail", "chunk_numpress_corrupt", "FAIL", CC, **C,
         edit=chunks(chunk_encoding=enc("MS:1002312"), mz_chunk_values=vals([]),
                     mz_numpress_linear_bytes=(pa.array([numpress(MZ[:4])[:14]] * 3, BYTES), npl([1.])[1])))
    case("fail", "chunk_numpress_start_mismatch", "FAIL", CC, **C,
         edit=chunks(chunk_encoding=enc("MS:1002312"), mz_chunk_values=vals([]), mz_numpress_linear_bytes=npl([101., 200., 300., 400.])))
    case("fail", "chunk_grid_indices_absolute", "FAIL", CC, **C,   # absolute indices: cumulated, they decode to 100, 300, 600, 1000
         edit=chunks(chunk_encoding=enc("MS:1003826"), mz_chunk_values=vals([]), mz_grid=grid_col("MS:1003824", [0., .5, 1.], [200, 400, 600, 800])))
    case("fail", "chunk_grid_type_not_a_model", "FAIL", CC, **C,
         edit=chunks(chunk_encoding=enc("MS:1003826"), mz_chunk_values=vals([]), mz_grid=grid_col("MS:1000514", [0., .5, 1.], [200, 200, 200, 200])))
    case("pass", "chunk_grid_parameters_swapped", "PASS", warn=CC, **C,   # [a, b, c]: the worked example's order, not the definition's
         edit=chunks(chunk_encoding=enc("MS:1003826"), mz_chunk_values=vals([]), mz_grid=grid_col("MS:1003824", [.5, 0., 1.], [200, 200, 200, 200])))
    def delta32(a):
        f32 = lambda col_: pa.array(col_.to_pylist(), pa.float32())
        c = T(a, SD).column("chunk").combine_chunks()
        chunks(chunk_encoding=enc("MS:1003089"), mz_chunk_values=pa.array([[100., 100., 100.]] * 3, pa.large_list(pa.float32())),
               mz_chunk_start=f32(c.field("mz_chunk_start")), mz_chunk_end=f32(c.field("mz_chunk_end")),
               _entries=lambda doc: [e.update(data_type="MS:1000521") for e in doc["entries"][1:5]])(a)
    case("pass", "chunk_delta_on_float32", "PASS", warn=CC, edit=delta32, **C)
    slof = pa.array([[1, 2, 3]] * 3, BYTES), dict(entry("spectrum", "chunk.intensity_numpress_slof_bytes", "MS:1000515", "intensity array",
                                                       "MS:1000521", "MS:1000131", "chunk_transform", transform="MS:1002314"))
    axis_only = dict(chunk_encoding=enc("MS:1002312"), mz_chunk_values=vals([]), mz_numpress_linear_bytes=npl(MZ[:4]),
                     intensity=pa.array([[]] * 3, pa.large_list(pa.float32())), intensity_numpress_slof_bytes=slof)
    case("pass", "chunk_points_from_decoded_axis", "PASS", edit=chunks(**axis_only), **C)    # 4 decoded points, no plain intensity
    case("fail", "chunk_points_from_decoded_axis_wrong", "FAIL", "per_spectrum_data_points", **C,
         edit=lambda a: [chunks(**axis_only)(a), setT(a, SM, col(T(a, SM), "number_of_data_points", pa.array([4, 4, 3], pa.uint64())))])
    case("fail", "chunk_numpress_bytes_not_uint8", "FAIL", "chunk_transform_columns", **C,
         edit=chunks(chunk_encoding=enc("MS:1002312"), mz_chunk_values=vals([]),
                     mz_numpress_linear_bytes=(pa.array([numpress(MZ[:4])] * 3, pa.large_list(pa.int32())), npl([1.])[1])))
    case("fail", "chunk_numpress_column_of_another_array", "FAIL", CC, **C,   # the only MS:1002312 column is an intensity array's
         edit=chunks(chunk_encoding=enc("MS:1002312"), mz_chunk_values=vals([]), mz_numpress_linear_bytes=(npl(MZ[:4])[0], dict(entry(
             "spectrum", "chunk.mz_numpress_linear_bytes", "MS:1000515", "intensity array", "MS:1000521", "MS:1000131",
             "chunk_transform", transform="MS:1002312")))))
    case("fail", "chunk_numpress_entry_differs", "FAIL", "chunk_transform_columns", **C,
         edit=chunks(chunk_encoding=enc("MS:1002312"), mz_chunk_values=vals([]),
                     mz_numpress_linear_bytes=(npl(MZ[:4])[0], {**npl([1.])[1], "unit": "UO:0000221"})))
    bad_grid = pa.struct([("grid_type", pa.string()), ("parameters", pa.large_list(pa.string())), ("indices", pa.large_list(pa.uint32()))])
    case("fail", "chunk_grid_group_wrong_shape", "FAIL", "chunk_transform_columns", **C,
         edit=chunks(chunk_encoding=enc("MS:1003826"), mz_chunk_values=vals([]), mz_grid=grid_col("MS:1003824", ["0", "0.5"], [200] * 4, bad_grid)))
    wide = pa.struct([("grid_type", pa.string()), ("parameters", pa.large_list(pa.float64())), ("indices", pa.large_list(pa.uint64()))])
    case("pass", "chunk_grid_indices_uint64", "PASS", warn="chunk_transform_columns", **C,
         edit=chunks(chunk_encoding=enc("MS:1003826"), mz_chunk_values=vals([]), mz_grid=grid_col("MS:1003824", [0., .5, 1.], [200] * 4, wide)))
    case("fail", "chunks_touching", "FAIL", "signal_arrays_ordered", two_chunks(200.), **C)   # chunk_end MUST be < the next chunk_start
    case("fail", "auxiliary_array_name_not_an_array", "FAIL", "aux_arrays_spectra_metadata", aux(1, name=param("MS:1000040", "m/z")))
    case("pass", "auxiliary_array_bytes_not_items", "PASS", warn="aux_arrays_spectra_metadata", edit=aux(1, items=2))

    # ---- tables-params: parameters lists (in groups and auxiliary arrays too), list values, term markers, columns per table
    TP_PREC, TP_SM, TP_SC = "spectra_metadata_precursors", "spectra_metadata", "spectra_metadata_scans"
    TP_IW = pa.struct([("isolation_window_target", pa.float64()), ("parameters", PARAMS)])
    TP_ACT = pa.struct([("dissociation_method", pa.string()), ("collision_energy", pa.float64()), ("parameters", PARAMS)])
    TP_AUX = pa.struct([("data", pa.large_list(pa.field("item", pa.uint8(), nullable=False))), ("name", PARAM),
                        ("data_type", pa.string()), ("compression", pa.string()), ("items", pa.int64()), ("parameters", PARAMS)])
    TP_SW = pa.large_list(pa.struct([("scan_window_lower_limit", pa.float32()), ("scan_window_upper_limit", pa.float32()),
                                     ("parameters", PARAMS)]))
    def tp_table(t, tbl, et="spectrum", kind=None, cm=()):
        def edit(a):
            a["tables"][t + ".parquet"] = tbl
            a["files"][t + ".parquet"] = {"entity_type": et, "data_kind": kind or t.rsplit("metadata_", 1)[1], "column_mapping": list(cm)}
        return edit
    def tp_prec(act=(), ce=None, iw=(), rows=((1, 0),), extra=None, cm=()):
        """A precursors table whose isolation_window and activation groups carry parameters lists."""
        n = len(rows)
        cols = {"source_index": pa.array([r[0] for r in rows], pa.uint64()), "precursor_index": pa.array([r[1] for r in rows], pa.uint64()),
                "isolation_window": pa.array([{"isolation_window_target": 445.3, "parameters": list(iw)}] * n, TP_IW),
                "activation": pa.array([{"dissociation_method": "MS:1000133", "collision_energy": ce, "parameters": list(act)}] * n, TP_ACT),
                **(extra or {})}
        return tp_table(TP_PREC, pa.table(cols), cm=cm)
    def tp_params(*entries, t=TP_SM, typ=PARAMS):
        return lambda a: setT(a, t, col(T(a, t), "parameters", pa.array([list(entries), [], []], typ)))
    def tp_sw(entry):
        return lambda a: setT(a, TP_SC, col(T(a, TP_SC), "scan_windows", pa.array(
            [[{"scan_window_lower_limit": 50.0, "scan_window_upper_limit": 500.0, "parameters": [entry]}]] * 3, TP_SW)))
    def tp_aux(*entries):
        one = {"data": [0, 0, 128, 63], "name": param("MS:1000786", "non-standard data array", string="trace"),
               "data_type": "MS:1000521", "compression": "MS:1000576", "items": 1, "parameters": list(entries)}
        return lambda a: setT(a, TP_SM, T(a, TP_SM).append_column("number_of_auxiliary_arrays", pa.array([1, 0, 0], pa.uint32()))
                              .append_column("auxiliary_arrays", pa.array([[one], [], []], pa.large_list(TP_AUX))))
    def tp_all(*edits):
        return lambda a: [e(a) for e in edits]
    note = lambda name, **v: param(None, name, **v)
    poly = lambda s: param("MS:1003821", "polynomial delta coordinate interpolation parameters", string=s)
    # the fixed schema of the parameters list: one list level, `optional int64 integer` (metadata-tables.md:103-118)
    i32 = pa.struct([("value", pa.struct([("integer", pa.int32()), ("float", pa.float64()), ("string", pa.large_string()),
                                          ("boolean", pa.bool_())])), ("accession", pa.string()), ("name", pa.large_string()), ("unit", pa.string())])
    case("fail", "tp_parameters_integer_int32", "FAIL", "columns_spectra_metadata", tp_params(typ=pa.large_list(i32)))
    case("fail", "tp_parameters_list_of_lists", "FAIL", "columns_spectra_metadata",
         lambda a: setT(a, TP_SM, col(T(a, TP_SM), "parameters", pa.array([[[]]] * 3, pa.list_(PARAMS)))))
    case("fail", "tp_scan_windows_list_of_lists", "FAIL", "columns_spectra_metadata_scans",
         lambda a: setT(a, TP_SC, col(T(a, TP_SC), "scan_windows", pa.array([[T(a, TP_SC).column("scan_windows")[0].as_py()]] * 3,
                                                                          pa.list_(T(a, TP_SC).schema.field("scan_windows").type)))))
    # list-valued terms (has_value_type list of ...): a JSON array in the string slot (metadata-tables.md:126-129)
    case("fail", "tp_list_parameter_not_json", "FAIL", "parameter_not_in_column_and_list", tp_params(poly("0.0 1e-6")))
    case("pass", "tp_list_parameter_json_array", "PASS", edit=tp_params(poly("[0.0, 1e-06]")))
    # parameters lists inside groups and auxiliary arrays: duplicates and value slots (metadata-tables.md:96-97, :125)
    case("fail", "tp_activation_parameter_also_a_column", "FAIL", "parameter_not_in_column_and_list",
         tp_prec(act=[param("MS:1000045", "collision energy", float=35.0)], ce=35.0))
    case("fail", "tp_scan_window_parameter_two_slots", "FAIL", "parameter_not_in_column_and_list", tp_sw(note("n", string="x", integer=1)))
    case("fail", "tp_aux_array_parameter_two_slots", "FAIL", "parameter_not_in_column_and_list", tp_aux(note("n", string="x", integer=1)))
    case("pass", "tp_nested_parameters_distinct", "PASS", edit=tp_all(
        tp_prec(act=[param("MS:1002680", "supplemental collision energy", float=10.0)], ce=35.0, iw=[note("window note", string="x")]),
        tp_sw(note("window note", string="x")), tp_aux(note("aux note", string="y"))))
    case("fail", "tp_parameter_without_name", "FAIL", "parameter_not_in_column_and_list",   # name is not optional (metadata-tables.md:117)
         tp_params(param("MS:1000512", None, string="FTMS")))
    # CV declaration covers the accessions of nested parameters lists (conformance.md:25)
    case("fail", "tp_nested_parameter_cv_undeclared", "FAIL", "cv_list_declared", tp_prec(act=[note("vendor term") | {"accession": "XYZ:0000001"}]))
    # term markers by content need term_marker: true (metadata-tables.md:79-84); a boolean value term does not
    flag = lambda acc, name: lambda a: [setT(a, TP_SM, T(a, TP_SM).append_column("opt_flag", pa.array([True, False, False]))),
                                        mapping(a, TP_SM, name=name, path="opt_flag", accession=acc)]
    case("fail", "tp_boolean_marker_without_flag", "FAIL", "column_mapping_valid", flag("MS:1000928", "calibration spectrum"))
    case("pass", "tp_boolean_column_value_term", "PASS", edit=flag("MS:1001194", "quality estimation with decoy database"))
    case("fail", "tp_child_curie_column_without_flag", "FAIL", "column_mapping_valid", lambda a: [
        setT(a, TP_SC, T(a, TP_SC).append_column("opt_scan_direction", pa.array(["MS:1000092"] * 3))),
        mapping(a, TP_SC, name="scan direction", path="opt_scan_direction", accession="MS:1000018")])
    # a defined column and an opt_ column carrying one term (metadata-tables.md:139-140)
    case("fail", "tp_defined_and_opt_column_one_term", "FAIL", "column_mapping_valid", lambda a: [
        setT(a, TP_SM, T(a, TP_SM).append_column("total_ion_current", pa.array([1.0] * 3)).append_column("opt_tic", pa.array([1.0] * 3))),
        mapping(a, TP_SM, name="total ion current", path="opt_tic", accession="MS:1000285")])
    # columns per (entity_type, data_kind): the wavelength scans list, auxiliary arrays, pairs no chapter defines
    wl_scans = lambda **c: tp_table("wavelength_spectra_metadata_scans", pa.table({
        "source_index": pa.array([0], pa.uint64()), "scan_start_time": pa.array([0.0]), **c}), et="wavelength_spectrum", kind="scans",
        cm=[{"name": k.replace("_", " "), "path": k, "accession": acc} for k, acc in (("ion_injection_time", "MS:1000927"),
                                                                                    ("filter_string", "MS:1000512")) if k in c])
    case("pass", "tp_wavelength_scans_ion_injection_time", "PASS",     # a spectrum scan attribute the wavelength list leaves out (roadmap Open 7)
         edit=wl_scans(ion_injection_time=pa.array([1.0])), wavelength=True)
    case("pass", "tp_wavelength_scans_listed_attribute", "PASS", edit=wl_scans(filter_string=pa.array(["UV 200-400"])), wavelength=True)
    case("fail", "tp_auxiliary_arrays_in_scans_table", "FAIL", "columns_spectra_metadata_scans",
         lambda a: setT(a, TP_SC, T(a, TP_SC).append_column("auxiliary_arrays", pa.array([[]] * 3, pa.large_list(TP_AUX)))))
    case("fail", "tp_chromatogram_scans_table", "FAIL", "columns_chromatograms_metadata_scans", tp_table(
        "chromatograms_metadata_scans", pa.table({"source_index": pa.array([0], pa.uint64()), "scan_start_time": pa.array([0.0])}),
        et="chromatogram"), chromatograms=True)
    # an undefined group: its leaves are columns and need a mapping unless the group has one (metadata-tables.md:184-186)
    grp = {"opt_grp": pa.StructArray.from_arrays([pa.array([1.0]), pa.array([2.0])], names=["opt_x", "opt_y"])}
    case("fail", "tp_opt_group_leaf_unmapped", "FAIL", "columns_spectra_metadata_precursors",
         tp_prec(extra=grp, cm=[{"name": "x", "path": "opt_grp.opt_x", "accession": None}]))
    case("pass", "tp_opt_group_leaves_mapped", "PASS", edit=tp_prec(extra=grp, cm=[
        {"name": "x", "path": "opt_grp.opt_x", "accession": None}, {"name": "y", "path": "opt_grp.opt_y", "accession": None}]))
    # MSn chain: an MS3 spectrum repeats its MS2 precursor's precursor (spectra.md:252-253)
    case("fail", "tp_msn_chain_not_replicated", "FAIL", "msn_precursor_chain", tp_prec(rows=((1, 0), (2, 1))))
    case("pass", "tp_msn_chain_replicated", "PASS", edit=tp_prec(rows=((1, 0), (2, 1), (2, 0))))

    # ---- tables-should: SHOULD-level and ordering checks of the metadata tables, centroid disposition
    u64 = lambda v: pa.array(v, pa.uint64())
    act = lambda n: pa.StructArray.from_arrays([pa.array(["MS:1000133"] * n, pa.string())], names=["dissociation_method"])
    def table(a, t, kind, entity="spectrum", **cols):
        """Add the metadata table t (logical name) of data kind `kind`, without column mappings."""
        a["tables"][t + ".parquet"] = pa.table(cols)
        a["files"][t + ".parquet"] = {"entity_type": entity, "data_kind": kind, "column_mapping": []}
    PR, SI = "spectra_metadata_precursors", "spectra_metadata_selected_ions"
    def rep_in_params(acc, name):                      # the representation kept in the parameters list
        def edit(a):
            drop(SM, "spectrum_representation")(a)
            setT(a, SM, col(T(a, SM), "parameters", pa.array([[param(acc, name)]] * 3, PARAMS)))
        return edit
    case("fail", "centroid_in_parameters_list", "FAIL", "centroids_in_peaks_table", rep_in_params("MS:1000127", "centroid spectrum"))
    case("pass", "profile_in_parameters_list", "PASS", quiet="centroids_in_peaks_table",
         edit=rep_in_params("MS:1000128", "profile spectrum"))
    def centroid_marker(a):                            # boolean term markers name the representation per row
        drop(SM, "spectrum_representation")(a)
        setT(a, SM, T(a, SM).append_column("opt_centroid_spectrum", pa.array([True, False, False]))
             .append_column("opt_profile_spectrum", pa.array([False, True, True])))
        mapping(a, SM, name="centroid spectrum", path="opt_centroid_spectrum", accession="MS:1000127", term_marker=True)
        mapping(a, SM, name="profile spectrum", path="opt_profile_spectrum", accession="MS:1000128", term_marker=True)
    case("fail", "centroid_by_term_marker", "FAIL", "centroids_in_peaks_table", centroid_marker)
    case("fail", "representation_missing_in_a_row", "FAIL", "spectrum_representation_every_row",
         lambda a: setT(a, SM, col(T(a, SM), "spectrum_representation", pa.array(["MS:1000128", None, "MS:1000128"]))))
    def msn(links, levels=(1, 2, 3)):                  # spectrum 2 is an MS3 of spectrum 1, itself an MS2 of spectrum 0
        def edit(a):
            setT(a, SM, col(col(T(a, SM), "ms_level", pa.array(levels, pa.uint8())), "spectrum_type",
                            pa.array(["MS:1000579" if lv == 1 else "MS:1000580" for lv in levels])))
            table(a, PR, "precursors", source_index=u64([s for s, _ in links]), precursor_index=u64([p for _, p in links]),
                  activation=act(len(links)))
        return edit
    case("fail", "msn_chain_not_replicated", "FAIL", "msn_precursor_chain", msn([(1, 0), (2, 1)]))
    case("pass", "msn_chain_replicated", "PASS", quiet="msn_precursor_chain", edit=msn([(1, 0), (2, 1), (2, 0)]))
    case("pass", "msn_chain_descending", "PASS", quiet="precursors_descending_ms_level", edit=msn([(1, 0), (2, 1), (2, 0)]))
    case("pass", "precursors_ascending_ms_level", "PASS", warn="precursors_descending_ms_level", edit=msn([(1, 0), (2, 0), (2, 1)]))
    def unlinked(**extra):                             # the precursor spectrum is not in the archive
        return lambda a: table(a, PR, "precursors", source_index=u64([1]), precursor_index=u64([None]), activation=act(1), **extra)
    case("pass", "precursor_unlinked_without_ms_level", "PASS", warn="precursor_ms_level_when_unlinked", edit=unlinked())
    case("pass", "precursor_unlinked_ms_level_column", "PASS", quiet="precursor_ms_level_when_unlinked",
         edit=unlinked(ms_level=pa.array([1], pa.uint8())))
    case("pass", "precursor_unlinked_ms_level_parameter", "PASS", quiet="precursor_ms_level_when_unlinked",
         edit=unlinked(parameters=pa.array([[param("MS:1000511", "ms level", integer=1)]], PARAMS)))
    def times(t, s=None):
        def edit(a):
            setT(a, SM, col(T(a, SM), "time", pa.array(t, pa.float64())))
            if s is not None:
                setT(a, SC, col(T(a, SC), "scan_start_time", pa.array(s, pa.float64())))
        return edit
    case("pass", "time_not_sorted", "PASS", warn="spectrum_index_time_sorted", edit=times([0.2, 0.1, 0.0], [0.2, 0.1, 0.0]))
    case("pass", "time_not_from_scans", "PASS", warn="spectrum_time_from_scans", edit=times([0.0, 0.15, 0.2]))
    case("pass", "time_unsorted_run_from_scans", "PASS", warn="spectrum_index_time_sorted", quiet="spectrum_time_from_scans", edit=times([0.2, 0.1, 0.0], [0.2, 0.1, 0.0]))
    def two_scans(a):                                  # spectrum 1 sums two scans; its time is the earlier one
        t = T(a, SC).take(pa.array([0, 1, 1, 2]))
        setT(a, SC, col(col(t, "scan_index", u64([0, 1, 2, 3])), "scan_start_time", pa.array([0.0, 0.1, 0.12, 0.2])))
    case("pass", "time_minimum_of_two_scans", "PASS", quiet="spectrum_time_from_scans", edit=two_scans)
    def wl_scan(t):
        return lambda a: table(a, "wavelength_spectra_metadata_scans", "scans", "wavelength_spectrum", source_index=u64([0]),
                               scan_index=u64([0]), scan_start_time=pa.array([t]))
    case("pass", "wavelength_time_not_from_scans", "PASS", warn="wavelength_spectrum_time_from_scans", edit=wl_scan(0.5), wavelength=True)
    case("pass", "wavelength_time_from_scans", "PASS", quiet="wavelength_spectrum_time_from_scans", edit=wl_scan(0.0), wavelength=True)
    windows = lambda rows: lambda a: setT(a, SC, col(T(a, SC), "scan_windows", pa.array(rows, T(a, SC).schema.field("scan_windows").type)))
    case("pass", "scan_windows_null", "PASS", warn="scan_windows_empty_list", edit=windows([None, [], []]))
    case("pass", "scan_windows_empty", "PASS", quiet="scan_windows_empty_list", edit=windows([[], [], []]))
    case("pass", "scan_index_not_sequential", "PASS", warn="secondary_index_sequence",
         edit=lambda a: setT(a, SC, col(T(a, SC), "scan_index", u64([0, 0, 1]))))
    def co_isolated(**extra):                          # two ions isolated together from spectrum 0 for spectrum 1
        def edit(a):
            table(a, PR, "precursors", source_index=u64([1]), precursor_index=u64([0]), activation=act(1))
            table(a, SI, "selected_ions", source_index=u64([1, 1]), precursor_index=u64([0, 0]),
                  selected_ion_mz=pa.array([445.1, 446.2]), **extra)
        return edit
    case("pass", "co_isolation_without_selected_ion_index", "PASS", warn="selected_ion_index_on_co_isolation", edit=co_isolated())
    case("pass", "co_isolation_with_selected_ion_index", "PASS", quiet="selected_ion_index_on_co_isolation",
         edit=co_isolated(selected_ion_index=u64([0, 1])))
    case("pass", "selected_ion_index_not_sequential", "PASS", warn="secondary_index_sequence",
         edit=co_isolated(selected_ion_index=u64([1, 2])))
    def faims(rows, types, values, combination):       # FAIMS CV ramp: one scan for the ramp start, one for its end
        def edit(a):
            t = T(a, SC).take(pa.array(rows))
            t = col(t, "scan_index", u64(range(len(rows))))
            setT(a, SC, t.append_column("ion_mobility_value", pa.array(values, pa.float64()))
                 .append_column("ion_mobility_type", pa.array(types, pa.string())))
            setT(a, SM, T(a, SM).append_column("spectra_combination", pa.array(combination, pa.string())))
        return edit
    case("pass", "faims_ramp_both_ends", "PASS", quiet="faims_ramp_scans",
         edit=faims([0, 0, 1, 2], ["MS:1003450", "MS:1003451", None, None], [-45., -30., None, None], ["MS:1000571", None, None]))
    case("pass", "faims_ramp_one_end", "PASS", warn="faims_ramp_scans",
         edit=faims([0, 1, 2], ["MS:1003450", None, None], [-45., None, None], ["MS:1000571", None, None]))
    case("pass", "faims_ramp_not_summed", "PASS", warn="faims_ramp_scans",
         edit=faims([0, 0, 1, 2], ["MS:1003450", "MS:1003451", None, None], [-45., -30., None, None], [None, None, None]))

    # ---- imaging-provenance
    # Imaging profile: every occurrence of a grid term is checked; the pixel size is SHOULD (imaging.md:53-54, :61)
    case("fail", "imaging_grid_count_repeated_zero", "FAIL", "imaging_grid_settings",
         lambda a: grid(a)[0]["parameters"].insert(0, {"accession": "IMS:1000042", "name": "max count of pixels x", "value": 0}), **I)
    case("fail", "imaging_pixel_size_repeated_without_unit", "FAIL", "imaging_grid_settings",
         lambda a: grid(a)[0]["parameters"].insert(2, {"accession": "IMS:1000046", "name": "pixel size (x)", "value": 100.0}), **I)
    case("pass", "imaging_pixel_size_y_absent", "PASS", warn="imaging_pixel_size_present", edit=lambda a: grid(a)[0]["parameters"].pop(), **I)
    case("pass", "imaging_profile_not_declared", "PASS", quiet="imaging_position_columns",   # an earlier draft's marker: info only
         edit=lambda a: a["metadata"].update(imaging={"is_imaging": True}), **I)
    # Provenance: the key-less CMS checks and the Digest Process (provenance.md)
    G, PS, PT = ("*", None, None), "provenance_signatures", "provenance_table_structure"
    signed = members + [G]
    case("pass", "provenance_glob_digest_with_index", "PASS", quiet=PS, edit=prov(signed, glob_prefix=True))
    case("pass", "provenance_digest_parameters_null", "PASS", quiet=PS, edit=prov(signed, dig=(SHA512[0], der(0x05, b""))))
    case("pass", "provenance_ml_dsa_signer", "PASS", quiet=PS, edit=prov(signed, alg=("2.16.840.1.101.3.4.3.18",)))
    case("fail", "provenance_signature_not_cms", "FAIL", PS, prov(signed, fix=lambda s: s.__setitem__(0, b"not CMS")))
    case("fail", "provenance_not_signed_data", "FAIL", PS, prov(signed, ctype="1.2.840.113549.1.7.3"))   # enveloped-data
    case("fail", "provenance_digest_sha256", "FAIL", PS, prov(signed, dig=("2.16.840.1.101.3.4.2.1",)))
    case("fail", "provenance_signature_rsa", "FAIL", PS, prov(signed, alg=("1.2.840.113549.1.1.13", der(0x05, b""))))
    case("fail", "provenance_signature_parameters", "FAIL", PS, prov(signed, alg=(ED25519[0], oid("1.3.101.112"))))
    case("fail", "provenance_no_message_digest", "FAIL", PS, prov(signed, attrs=("ct",)))
    case("fail", "provenance_member_changed", "FAIL", PS,           # replaced after signing; its index checksum is rewritten
         lambda a: [prov(signed)(a), setT(a, SD, signal("spectrum", S, [101.] + MZ[1:], IN))])
    case("fail", "provenance_glob_digest_wrong", "FAIL", PS, prov(signed, fix=lambda s: s.__setitem__(-1, cms(hashlib.sha512(b"x").digest()))))
    case("pass", "provenance_superseded_row", "PASS", quiet=PS,   # row 0 signed an earlier version; row 3 signs the file again
         edit=prov([members[2]] + members + [G], data={0: b"an earlier spectra_data.parquet"}))
    case("fail", "provenance_names_no_member", "FAIL", PT, prov(members + [("ghost.parquet", None, None), G]))
    case("fail", "provenance_segment_past_end", "FAIL", PT, prov(members + [("spectra_data.parquet", 4, 10 ** 6), G]))
    case("fail", "provenance_offset_negative", "FAIL", PT, prov(members + [("spectra_data.parquet", -4, 100), G], types={"offset": pa.int64()}))
    def chunk_row(rg=0, shift=0):
        """A segment row for the first column chunk of spectra_data.parquet, with row_group / column / path."""
        def edit(a):
            cc = pq.ParquetFile(io.BytesIO(member_bytes(a, "spectra_data.parquet"))).metadata.row_group(0).column(0)
            off = (cc.dictionary_page_offset if cc.has_dictionary_page else cc.data_page_offset) + shift
            ext = lambda v, t: pa.array([None] * 3 + [v, None], t)
            prov(members + [("spectra_data.parquet", off, cc.total_compressed_size), G],
                 extra={"row_group": ext(rg, pa.uint64()), "column": ext(0, pa.uint64()), "path": ext(cc.path_in_schema, pa.string())})(a)
        return edit
    case("pass", "provenance_column_chunk_row", "PASS", quiet=PT, edit=chunk_row())
    case("pass", "provenance_column_chunk_offset_differs", "PASS", warn=PT, edit=chunk_row(shift=1))   # SHOULD NOT be trusted
    case("pass", "provenance_row_group_out_of_range", "PASS", warn=PT, edit=chunk_row(rg=9))

    # ---- consistency-tests: every rule is the expectation of a fixture (test_consistency-tests.py checks it)
    WM, WD, WS = "wavelength_spectra_metadata", "wavelength_spectra_data", "wavelength_spectra_metadata_scans"
    ALL = dict(chromatograms=True, wavelength=True)
    def ct_table(a, t, entity, kind, tbl, maps=()):
        a["tables"][t + ".parquet"] = tbl
        a["files"][t + ".parquet"] = {"entity_type": entity, "data_kind": kind, "column_mapping": list(maps)}
    window = lambda *v: pa.StructArray.from_arrays([pa.array([x]) for x in v], names=[
        "isolation_window_target", "isolation_window_lower_offset", "isolation_window_upper_offset"][:len(v)])
    def aux_in(t, count):
        """A one-row metadata table t with one auxiliary array and `count` declared."""
        one = {"data": [0, 0, 128, 63], "name": param("MS:1000786", "non-standard data array", string="tic trace"),
               "data_type": "MS:1000521", "compression": "MS:1000576", "items": 1, "unit": None}
        return lambda a: setT(a, t, T(a, t).append_column("number_of_auxiliary_arrays", pa.array([count], pa.uint32()))
                              .append_column("auxiliary_arrays", pa.array([[one]], pa.large_list(AUX))))
    def kinds(a):
        """Every metadata table kind beside the base tables, all conformant: spectrum 1 is an MS2 of
        spectrum 0 (precursor, selected ion, product); one SRM chromatogram with its Q1 / Q3 tables; one
        wavelength scan; auxiliary arrays and data_processing_id on the chromatogram and the wavelength spectrum."""
        setT(a, SM, col(col(T(a, SM), "ms_level", pa.array([1, 2, 1], pa.uint8())),
                        "spectrum_type", pa.array(["MS:1000579", "MS:1000580", "MS:1000579"])))
        for ent, t, src, prec in (("spectrum", "spectra", 1, 0), ("chromatogram", "chromatograms", 0, None)):
            s, p = pa.array([src], pa.uint64()), pa.array([prec], pa.uint64())
            ct_table(a, f"{t}_metadata_precursors", ent, "precursors", pa.table({
                "source_index": s, "precursor_index": p, "isolation_window": window(445.1, 1.0, 1.0),
                "activation": pa.StructArray.from_arrays([pa.array(["MS:1000133"]), pa.array([35.0])],
                                                         names=["dissociation_method", "collision_energy"]),
                "ms_level": pa.array([1], pa.uint8())}))
            ct_table(a, f"{t}_metadata_selected_ions", ent, "selected_ions", pa.table({
                "source_index": s, "precursor_index": p, "selected_ion_index": pa.array([0], pa.uint64()),
                "selected_ion_mz": pa.array([445.1]), "charge_state": pa.array([2], pa.int32())}))
            ct_table(a, f"{t}_metadata_products", ent, "products", pa.table({
                "source_index": s, "precursor_index": p, "product_index": pa.array([0], pa.uint64()),
                "isolation_window": window(300.2)}))
        setT(a, CM, col(col(T(a, CM), "chromatogram_type", pa.array(["MS:1001473"])), "data_processing_id",
                        pa.array(["dp"], pa.large_string())))
        setT(a, WM, col(T(a, WM), "data_processing_id", pa.array(["dp"], pa.large_string())))
        aux_in(CM, 1)(a); aux_in(WM, 1)(a)
        nm = [{"name": f"scan window {e} limit", "path": f"scan_windows.scan_window_{e}_limit", "accession": acc, "unit": "UO:0000018"}
              for e, acc in (("lower", "MS:1000501"), ("upper", "MS:1000500"))]
        ct_table(a, WS, "wavelength_spectrum", "scans", pa.table({
            "source_index": pa.array([0], pa.uint64()), "scan_index": pa.array([0], pa.uint64()),
            "instrument_configuration_id": pa.array([0], pa.uint32()), "scan_start_time": pa.array([0.0]),
            "scan_windows": pa.array([[{"scan_window_lower_limit": 200.0, "scan_window_upper_limit": 300.0}]],
                                     pa.large_list(pa.struct([("scan_window_lower_limit", pa.float32()),
                                                              ("scan_window_upper_limit", pa.float32())])))}),
              [{"name": "scan start time", "path": "scan_start_time", "accession": "MS:1000016", "unit": "UO:0000031"}] + nm)
    def on_kinds(t, c, arr):
        """kinds(), then column c of table t set to arr."""
        return lambda a: [kinds(a), setT(a, t, col(T(a, t), c, arr))]
    case("pass", "all_table_kinds", "PASS", edit=kinds, **ALL)
    for t in ("spectra_metadata_selected_ions", "spectra_metadata_products", "chromatograms_metadata_precursors",
              "chromatograms_metadata_selected_ions", "chromatograms_metadata_products", WM, WS):
        case("fail", f"undefined_column_in_{t}", "FAIL", f"columns_{t}", on_kinds(t, "quality", pa.array([1.0])), **ALL)
    # foreign keys into the index and between the tables, for the chromatogram and wavelength tables
    case("fail", "chromatogram_data_processing_dangling", "FAIL", "chromatogram_data_processing_fk",
         on_kinds(CM, "data_processing_id", pa.array(["nope"], pa.large_string())), **ALL)
    case("fail", "wavelength_data_processing_dangling", "FAIL", "wavelength_spectrum_data_processing_fk",
         on_kinds(WM, "data_processing_id", pa.array(["nope"], pa.large_string())), **ALL)
    case("fail", "wavelength_scan_instrument_configuration_dangling", "FAIL", "wavelength_scan_instrument_configuration_fk",
         on_kinds(WS, "instrument_configuration_id", pa.array([7], pa.uint32())), **ALL)
    case("fail", "wavelength_scan_source_index_dangling", "FAIL", "entity_keys",
         on_kinds(WS, "source_index", pa.array([5], pa.uint64())), **ALL)
    case("fail", "chromatogram_precursor_source_index_dangling", "FAIL", "entity_keys",
         on_kinds("chromatograms_metadata_precursors", "source_index", pa.array([3], pa.uint64())), **ALL)
    case("fail", "chromatogram_selected_ion_precursor_dangling", "FAIL", "entity_keys",
         on_kinds("chromatograms_metadata_selected_ions", "precursor_index", pa.array([9], pa.uint64())), **ALL)
    # auxiliary arrays of chromatograms and wavelength spectra (the pass case is all_table_kinds)
    case("pass", "chromatogram_auxiliary_array_count_wrong", "PASS", warn="aux_arrays_chromatograms_metadata", edit=aux_in(CM, 2), chromatograms=True)
    case("pass", "wavelength_auxiliary_array_count_wrong", "PASS", warn="aux_arrays_wavelength_spectra_metadata", edit=aux_in(WM, 2), wavelength=True)
    case("fail", "peaks_declared_without_peaks_table", "FAIL", "peaks_imply_spectra_peaks_rows",
         lambda a: setT(a, SM, T(a, SM).append_column("number_of_peaks", pa.array([1, 0, 0], pa.uint64()))))
    case("pass", "wavelength_without_counts", "PASS", quiet="per_wavelength_spectrum_data_points", wavelength=True,
         edit=lambda a: setT(a, WM, T(a, WM).drop(["number_of_data_points"])))
    case("fail", "provenance_without_signature_column", "FAIL", "columns_provenance_signature",
         lambda a: [prov(members + [("*", None, None)])(a), setT(a, "provenance", T(a, "provenance").drop(["signature"]))])
    # advisory footer counters: one info fixture per rule, and consistent counters in both layouts
    chunked = lambda t, ent, axis, ax_type, n: lambda a: setT(a, t, signal(ent, [0] * n, axis, [1.] * n, axis_type=ax_type,
                                                                          axis_name=ax_type[1].split()[0], layout="chunk"))
    chunk_chrom = chunked(CD, "chromatogram", [0.0, 0.1, 0.2], ("MS:1000595", "time array", "UO:0000031"), 3)
    chunk_uv = chunked(WD, "wavelength_spectrum", [200., 250., 300.], ("MS:1000617", "wavelength array", "UO:0000018"), 3)
    peaks = with_peaks([2, None, 1])
    def chunk_peaks(a):
        peaks(a); a["tables"]["spectra_peaks.parquet"] = signal("spectrum", [0, 0, 2], [150., 250., 350.], [9., 8., 7.], layout="chunk")
    then = lambda *edits: lambda a: [e(a) for e in edits]
    C, W = dict(chromatograms=True), dict(wavelength=True)
    for name, rule, kw, edit in (
            ("footer_counter_not_an_integer", "spectrum_count_agreement", {}, footer(SM, spectrum_count="3.0")),
            ("footer_data_count_zero_with_rows", "spectra_data_footer_implies_rows", {}, footer(SD, spectrum_count=0)),
            ("footer_data_count_beyond_index", "spectra_data_count_max_index_point", {}, footer(SD, spectrum_count=5)),
            ("footer_chunk_count_beyond_index", "spectra_data_count_max_index_chunk", {"layout": "chunk"}, footer(SD, spectrum_count=5)),
            ("footer_peaks_count_zero_with_rows", "spectra_peaks_footer_implies_rows", {}, then(peaks, footer("spectra_peaks", spectrum_count=0))),
            ("footer_peaks_count_beyond_index", "spectra_peaks_count_max_index_point", {}, then(peaks, footer("spectra_peaks", spectrum_count=9))),
            ("footer_peaks_chunk_count_beyond_index", "spectra_peaks_count_max_index_chunk", {},
             then(chunk_peaks, footer("spectra_peaks", spectrum_count=9))),
            ("footer_peaks_points_wrong", "spectra_peaks_points_in_file", {}, then(peaks, footer("spectra_peaks", spectrum_data_point_count=99))),
            ("footer_chromatogram_count_wrong", "chromatogram_count_agreement", C, footer(CM, chromatogram_count=4)),
            ("footer_chromatogram_data_count_zero", "chromatograms_data_footer_implies_rows", C, footer(CD, chromatogram_count=0)),
            ("footer_chromatogram_count_beyond_index", "chromatograms_data_count_max_index_point", C, footer(CD, chromatogram_count=2)),
            ("footer_chromatogram_chunk_count_beyond_index", "chromatograms_data_count_max_index_chunk", C,
             then(chunk_chrom, footer(CD, chromatogram_count=2))),
            ("footer_chromatogram_points_wrong", "chromatograms_data_points_in_file", C, footer(CD, chromatogram_data_point_count=5)),
            ("footer_wavelength_count_wrong", "wavelength_spectrum_count_agreement", W, footer(WM, wavelength_spectrum_count=2)),
            ("footer_wavelength_data_count_zero", "wavelength_spectra_data_footer_implies_rows", W, footer(WD, wavelength_spectrum_count=0)),
            ("footer_wavelength_count_beyond_index", "wavelength_spectra_data_count_max_index_point", W, footer(WD, wavelength_spectrum_count=4)),
            ("footer_wavelength_chunk_count_beyond_index", "wavelength_spectra_data_count_max_index_chunk", W,
             then(chunk_uv, footer(WD, wavelength_spectrum_count=4))),
            ("footer_wavelength_points_wrong", "wavelength_spectra_data_points_in_file", W, footer(WD, wavelength_spectrum_data_point_count=9))):
        case("pass", name, "PASS", edit=edit, info=rule, **kw)
    case("pass", "footer_counters_consistent_chunked", "PASS", quiet="spectra_data_points_in_file", layout="chunk",
         edit=footer(SD, spectrum_count=3, spectrum_data_point_count=12))
    case("pass", "footer_counters_consistent_all_entities", "PASS", quiet="chromatograms_data_points_in_file", **ALL,
         edit=then(footer(SM, spectrum_count=3), footer(SD, spectrum_count=3, spectrum_data_point_count=12),
                   footer(CM, chromatogram_count=1), footer(CD, chromatogram_count=1, chromatogram_data_point_count=3),
                   footer(WM, wavelength_spectrum_count=1), footer(WD, wavelength_spectrum_count=1, wavelength_spectrum_data_point_count=3)))
    # what an unpacked directory cannot hold: a ZIP container, a signal table split into row groups
    utf = "résumé.txt"
    def named(a):                                      # written as notes.txt, renamed in the ZIP (see packed)
        a["members"]["notes.txt"] = b"x"
        a["files"][utf] = {"entity_type": "other", "data_kind": "other", "checksum": hashlib.sha512(b"x").hexdigest()}
    def packed(group, name, verdict, rule=None, edit=None, warn=None, zipped=True, deflate=(), raw_names=None, row_group_size=None):
        """case(), then: spectra_data rewritten in row groups of row_group_size rows (checksum updated), and
        the directory replaced by a ZIP of the same name — members stored unless in `deflate`; a member in
        raw_names is named by those bytes, without the language-encoding flag (zipfile would set it)."""
        case(group, name, verdict, rule, edit, warn)
        d = os.path.join(out_root, group, name)
        if row_group_size:
            p, ip = os.path.join(d, "spectra_data.parquet"), os.path.join(d, "mzpeak_index.json")
            pq.write_table(pq.read_table(p), p, row_group_size=row_group_size, write_page_index=True)
            ix = json.load(open(ip))
            for fe in ix["files"]:
                if fe["name"] == "spectra_data.parquet": fe["checksum"] = hashlib.sha512(open(p, "rb").read()).hexdigest()
            json.dump(ix, open(ip, "w"), indent=1)
        if not zipped:
            return
        raw, src = raw_names or {}, d + ".unpacked"
        os.rename(d, src)
        with zipfile.ZipFile(d, "w", zipfile.ZIP_STORED) as z:
            for root, _, fns in os.walk(src):
                for fn in sorted(fns):
                    rel = os.path.relpath(os.path.join(root, fn), src).replace(os.sep, "/")
                    zi = zipfile.ZipInfo("~" * len(raw[rel]) if rel in raw else rel)
                    zi.compress_type = zipfile.ZIP_DEFLATED if rel in deflate else zipfile.ZIP_STORED
                    z.writestr(zi, open(os.path.join(root, fn), "rb").read())
        b = open(d, "rb").read()
        for rel, name_bytes in raw.items():
            b = b.replace(b"~" * len(name_bytes), name_bytes)
        open(d, "wb").write(b)
        shutil.rmtree(src)
    packed("pass", "zip_container", "PASS")
    packed("fail", "zip_member_deflated", "FAIL", "members_stored", deflate={"mzpeak_index.json"})
    packed("pass", "zip_member_name_utf8_without_flag", "PASS", edit=named, raw_names={"notes.txt": utf.encode("utf-8")})
    packed("fail", "zip_member_name_not_utf8", "FAIL", "zip_member_flags", named, raw_names={"notes.txt": utf.encode("latin-1")})
    packed("pass", "entity_rows_span_row_groups", "PASS", warn="row_groups_fit_entities", zipped=False, row_group_size=6)

    # ---- integration: the rules no package gave a fixture of their own
    for kind in ("precursors", "selected_ions", "products"):   # pairs no chapter defines: source_index only (closed spec)
        case("fail", f"wavelength_{kind}_table", "FAIL", f"columns_wavelength_spectra_metadata_{kind}", tp_table(
            f"wavelength_spectra_metadata_{kind}", pa.table({"source_index": u64([0]), "precursor_index": u64([0])}),
            et="wavelength_spectrum"), wavelength=True)
    def wl_two(a):                                     # two wavelength spectra, the second earlier: the index is not time-sorted
        setT(a, WM, pa.table({"index": u64([0, 1]), "id": pa.array(["w0", "w1"], pa.large_string()), "time": pa.array([0.2, 0.1]),
                              "spectrum_type": pa.array([T(a, WM).column("spectrum_type")[0].as_py()] * 2, pa.string()),
                              "number_of_data_points": u64([3, 0])}))
    case("pass", "wavelength_time_not_sorted", "PASS", warn="wavelength_spectrum_index_time_sorted", edit=wl_two, wavelength=True)
    case("pass", "wavelength_scan_windows_null", "PASS", warn="wavelength_scan_windows_empty_list", wavelength=True,
         edit=lambda a: table(a, WS, "scans", "wavelength_spectrum", source_index=u64([0]), scan_index=u64([0]),
                              scan_start_time=pa.array([0.0]), scan_windows=pa.array([None], T(a, SC).schema.field("scan_windows").type)))
    # ---- wavelength scans: the chapter's columns plus the spectrum scan attributes it leaves out (roadmap Open 7, lenient)
    def wl_scans_plain(extra):
        def edit(a):
            a["tables"]["wavelength_spectra_metadata_scans.parquet"] = pa.table({
                "source_index": pa.array([0], pa.uint64()), "scan_start_time": pa.array([0.0]), **extra})
            a["files"]["wavelength_spectra_metadata_scans.parquet"] = {"entity_type": "wavelength_spectrum", "data_kind": "scans",
                                                                       "column_mapping": []}
        return edit
    case("pass", "wavelength_scan_attribute_child", "PASS", wavelength=True,   # ion_injection_time: defined for spectrum scans (spectra.md:234)
         edit=wl_scans_plain({"ion_injection_time": pa.array([12.5])}))
    case("fail", "wavelength_scan_column_not_an_attribute", "FAIL", "columns_wavelength_spectra_metadata_scans", wavelength=True,
         edit=wl_scans_plain({"spectrum_reference": pa.array(["x"])}))
    # ---- fix-container: container and engine robustness (review 2: R010, R013, R020, R023, R053, R055, R083)
    def post(group, name, verdict, rule=None, fn=None, warn=None, quiet=None, **kw):
        """case(), then fn(directory) rewrites what write() produced (the index text, a member's bytes)."""
        case(group, name, verdict, rule, warn=warn, quiet=quiet, **kw)
        fn(os.path.join(out_root, group, name))
    def index_edit(edit, prefix=b""):
        def fn(d):
            p = os.path.join(d, "mzpeak_index.json")
            ix = json.load(open(p)); edit(ix)
            for fe in ix["files"]:                     # members rewritten after write(): their true checksums again
                if os.path.isfile(os.path.join(d, fe["name"])):
                    fe["checksum"] = hashlib.sha512(open(os.path.join(d, fe["name"]), "rb").read()).hexdigest()
            open(p, "wb").write(prefix + json.dumps(ix, indent=1).encode())
        return fn
    # conformance.md:12 is about archive members: one member described by two files[] entries is info, no error
    post("pass", "member_described_twice", "PASS", quiet="index_files_present", fn=index_edit(lambda ix: ix["files"].append(
        {**next(fe for fe in ix["files"] if fe["name"] == SD + ".parquet"), "entity_type": "other", "data_kind": "other"})))
    # an index that begins with a byte order mark: an error, and the rest of the index is validated all the same
    post("fail", "index_bom_and_dangling_id", "FAIL", "id_references", fn=index_edit(
        lambda ix: ix["metadata"]["run"].update(default_data_processing_id="nope"), prefix=b"\xef\xbb\xbf"))
    # conformance.md:24: a Parquet data kind is Parquet under entity_type other / provenance too; an unrecognised
    # entity_type (treated as other) warns; proprietary is exempt (proprietary_members_of_one_kind)
    def stray_table(et, payload=b"not parquet at all"):
        return lambda a: [a["members"].update({"x.parquet": payload}), a["files"].update({"x.parquet": {"entity_type": et, "data_kind": "metadata"}})]
    case("fail", "other_metadata_not_parquet", "FAIL", "index_files_present", stray_table("other"))
    case("fail", "provenance_metadata_not_parquet", "FAIL", "index_files_present", stray_table("provenance"))
    case("pass", "unknown_entity_metadata_not_parquet", "PASS", warn="index_files_present", edit=stray_table("opt_feature"))
    def other_metadata_parquet(a):
        buf = io.BytesIO(); pq.write_table(T(a, SM), buf, write_page_index=True); stray_table("other", buf.getvalue())(a)
    case("pass", "other_metadata_parquet", "PASS", quiet="index_files_present", edit=other_metadata_parquet)
    # provenance.md:69 / 107-110: offsets are uint64; past the member's end with a null length, no bytes are digested
    case("pass", "provenance_offset_past_end_u64", "PASS", edit=prov(members + [(SD + ".parquet", 2 ** 63, None), ("*", None, None)]))
    packed("pass", "provenance_offset_past_end_zip", "PASS", edit=prov(members + [(SD + ".parquet", 2 ** 63 - 1, None), ("*", None, None)]))
    # 'version needed to extract' 6.4 on every entry: zipfile refuses such a ZIP, the specification says nothing about it
    packed("pass", "zip_version_needed_above_6_3", "PASS")
    p = os.path.join(out_root, "pass", "zip_version_needed_above_6_3")
    with zipfile.ZipFile(p) as z:
        at = z.start_dir
    b = bytearray(open(p, "rb").read())
    i = b.find(b"PK\x01\x02", at)
    while i >= 0:
        b[i + 6] = 64; i = b.find(b"PK\x01\x02", i + 46)
    open(p, "wb").write(bytes(b))
    # a column path in a Parquet footer that is not UTF-8 (Thrift strings are): not a valid Parquet file. A ZIP,
    # so that no test rewrites the member (test_engine-scale's view variants rewrite directory members)
    def footer_path_not_utf8(d):
        p = os.path.join(d, SD + ".parquet"); b = bytearray(open(p, "rb").read())
        start = len(b) - 8 - struct.unpack("<I", bytes(b[-8:-4]))[0]
        i = b.find(b"intensity", b.find(b"intensity", start) + 1)   # schema element first, then the column's path
        b[i] = 0xFF; open(p, "wb").write(bytes(b))
        index_edit(lambda ix: None)(d)
        os.rename(d, d + ".unpacked")
        with zipfile.ZipFile(d, "w", zipfile.ZIP_STORED) as z:
            for fn in sorted(os.listdir(d + ".unpacked")):
                z.write(os.path.join(d + ".unpacked", fn), fn)
        shutil.rmtree(d + ".unpacked")
    post("fail", "footer_column_path_not_utf8", "FAIL", "index_files_present", fn=footer_path_not_utf8)
    # an advisory footer counter on a table whose entity index is no integer: array_index_valid's error, the counter rule quiet
    def index_as_string(a):
        t = T(a, SD); pt = t.column("point").combine_chunks()
        kids = [pt.field(0).cast(pa.string()), pt.field(1), pt.field(2)]
        setT(a, SD, t.set_column(0, "point", pa.StructArray.from_arrays(kids, names=[f.name for f in pt.type]))
             .replace_schema_metadata({**t.schema.metadata, b"spectrum_count": b"3"}))
    case("fail", "entity_index_string_with_footer_count", "FAIL", "array_index_valid", index_as_string,
         quiet="spectra_data_count_max_index_point")
    # ---- fix-signal: array index, point layout, null marking, time column (review 2)
    def extra_index(name, values, at="MS:1000786", typ=pa.int32(), dt="MS:1000519", group="point"):
        """One more buffer_format index column under `group` (signal-data.md:119: any layout)."""
        return lambda a: regroup(a, {**arrays_of(a, group=group), name: pa.array(values, typ)}, lambda doc: doc["entries"].append(
            entry("spectrum", f"{group}.{name}", at, "non-standard data array", dt, None, "index")), group=group)
    case("pass", "fs_extra_index_column", "PASS", quiet="array_index_valid", edit=extra_index("ms_level_per_entity", [1] * 12))   # R001
    case("pass", "fs_extra_index_column_chunk", "PASS", quiet="array_index_valid", layout="chunk",
         edit=extra_index("ms_level_per_entity", [1] * 3, group="chunk"))
    case("pass", "fs_extra_index_column_varies", "PASS", warn="signal_arrays_ordered",   # signal-data.md:119, no keyword
         edit=extra_index("frame", list(range(12))))
    case("pass", "fs_extra_index_column_varies_chunk", "PASS", warn="signal_arrays_ordered", layout="chunk",
         edit=lambda a: [two_chunks(300.)(a), extra_index("frame", [1, 2, 1, 1], group="chunk")(a)])
    case("pass", "fs_second_entity_index_array", "PASS", warn="signal_array_conventions",                 # R062
         edit=extra_index("frame_index", S, "MS:1003870", pa.uint64(), "MS:1000522"))
    def encrypt_or_skip(name, **kw):                                                                  # R008
        try:
            enc_ = encrypted
        except NameError:                              # pyarrow built without Parquet encryption
            return
        case("pass", name, "PASS", quiet="signal_arrays_ordered", layout="chunk", **kw)
    encrypt_or_skip("fs_numpress_bytes_encrypted", edit=lambda a: [chunks(
        chunk_encoding=enc("MS:1002312"), mz_chunk_values=vals([]), mz_numpress_linear_bytes=npl(MZ[:4]))(a),
        encrypted(a, SD, ["chunk.mz_numpress_linear_bytes.list.element"])])
    encrypt_or_skip("fs_grid_type_encrypted", edit=lambda a: [chunks(
        chunk_encoding=enc("MS:1003826"), mz_chunk_values=vals([]), mz_grid=grid_col("MS:1003824", [0., .5, 1.], [200] * 4))(a),
        encrypted(a, SD, ["chunk.mz_grid.grid_type"])])
    case("pass", "fs_sorting_rank_huge", "PASS", quiet="signal_arrays_ordered",                             # R009
         edit=ai(SD, "spectrum", lambda doc: doc["entries"][2].update(sorting_rank=10 ** 400)))
    case("fail", "fs_sorting_rank_huge_negative", "FAIL", "array_index_valid", quiet="signal_arrays_ordered",
         edit=ai(SD, "spectrum", lambda doc: doc["entries"][2].update(sorting_rank=-10 ** 400)))
    mobility = lambda *rows, rank=2: (pa.array(list(rows) * (3 // len(rows)), pa.large_list(pa.float64())), entry(
        "spectrum", "chunk.ion_mobility", "MS:1002893", "ion mobility array", "MS:1000523", None, "chunk_secondary", rank))
    tie = dict(mz_chunk_values=vals([100., 300., 400.]))                     # decoded m/z 100, 100, 300, 400        # R014
    tie_delta = dict(chunk_encoding=enc("MS:1003089"), mz_chunk_values=vals([0., 200., 100.]))
    case("pass", "fs_chunk_rank2_ordered", "PASS", quiet="signal_arrays_ordered", edit=chunks(**tie, ion_mobility=mobility([1., 2., 0., 0.])), layout="chunk")
    case("fail", "fs_chunk_rank2_unsorted_in_tie", "FAIL", "signal_arrays_ordered", chunks(**tie, ion_mobility=mobility([2., 1., 0., 0.])), layout="chunk")
    case("fail", "fs_chunk_rank2_unsorted_in_delta_tie", "FAIL", "signal_arrays_ordered",
         chunks(**tie_delta, ion_mobility=mobility([2., 1., 0., 0.])), layout="chunk")
    case("fail", "fs_chunk_rank1_secondary_decreasing", "FAIL", "signal_arrays_ordered",
         chunks(ion_mobility=mobility([4., 3., 2., 1.], rank=1)), layout="chunk")
    case("pass", "fs_chunk_bounds_priority_differs", "PASS", warn="array_index_valid", layout="chunk",       # R018
         edit=ai(SD, "spectrum", lambda doc: [doc["entries"][i].update(buffer_priority="secondary") for i in (1, 2, 4)]))
    def nm_intensity(intensity, layout="point", transform=None, mz=nulled, counts=None):                   # R032 / R033
        def edit(a):
            model(a)
            setT(a, SD, signal("spectrum", [0] * len(mz[:-8]) + S[4:], mz, intensity, layout=layout, null_marked=True))
            ai(SD, "spectrum", lambda doc: doc["entries"][-1].update(transform=transform))(a)
            setT(a, SM, col(T(a, SM), "number_of_data_points", pa.array([len(mz) - 8, 4, 4], pa.uint64())))
        return edit
    case("fail", "fs_null_marked_zero_intensity_untransformed", "FAIL", "signal_arrays_ordered",
         nm_intensity([0., 4., 3., 0.] + IN[4:]))
    case("fail", "fs_chunk_null_marked_zero_intensity_untransformed", "FAIL", "signal_arrays_ordered",
         nm_intensity([0., 4., 3., 0.] + IN[4:], "chunk"))
    run_mz = [100., None, None, 400., 500., 600.] + MZ[4:]
    case("fail", "fs_null_marked_zero_run_untransformed", "FAIL", "signal_arrays_ordered",
         nm_intensity([5., 0., 0., 0., 0., 0.] + IN[4:], mz=run_mz))
    case("pass", "fs_null_marked_zero_run_through_nulls", "PASS", warn="signal_arrays_ordered",
         edit=nm_intensity([5., 0., None, None, 1., 7.] + IN[4:], transform="MS:1003901", mz=[100., 200., None, None, 500., 600.] + MZ[4:]))
    case("fail", "fs_chunk_null_marked_zero_run", "FAIL", "signal_arrays_ordered",
         nm_intensity([None, 0., 0., 0., 4., None] + IN[4:], "chunk", "MS:1003901", [None, 200., 250., 300., 350., None] + MZ[4:]))
    case("fail", "fs_parallel_time_column_inf", "FAIL", "signal_arrays_ordered", with_time([0.0] * 4 + [float("inf")] * 4 + TIME[8:]))  # R034
    case("pass", "fs_transform_names_no_transformation", "PASS", warn="array_index_valid",                  # R043
         edit=ai(SD, "spectrum", lambda doc: doc["entries"][1].update(transform="MS:1000514")))
    case("pass", "fs_zero_trimming_not_recorded", "PASS", warn="signal_arrays_ordered",                    # R064
         edit=lambda a: [model(a), a["metadata"]["data_processing_method_list"][0]["methods"][0]["parameters"].pop(), marked(a)])
    case("pass", "fs_array_type_without_primary", "PASS", warn="signal_array_conventions",                 # R063
         edit=ai(SD, "spectrum", lambda doc: doc["entries"][2].update(buffer_priority="secondary")))
    slof_e = lambda path: dict(entry("spectrum", f"chunk.{path}", "MS:1000515", "intensity array", "MS:1000521", "MS:1000131",
                                     "chunk_transform", transform="MS:1002314"))
    case("pass", "fs_transform_column_primary", "PASS", quiet="signal_array_conventions", layout="chunk",
         edit=lambda a: [extra_list("intensity_numpress_slof_bytes", slof_e("intensity_numpress_slof_bytes"), [[1, 2, 3, 4, 5, 6]] * 3,
                                    U8, drop_plain=True)(a),
                         ai(SD, "spectrum", lambda doc: doc["entries"][5].update(buffer_priority="secondary"))(a)])
    case("pass", "fs_transform_column_misnamed", "PASS", warn="signal_array_conventions", layout="chunk",   # R066
         edit=extra_list("slofintens", slof_e("slofintens"), [[1, 2, 3, 4, 5, 6]] * 3, U8, drop_plain=True))
    pair = lambda mz, layout="point": nm_intensity([None if m is None else 5. for m in mz[:-8]] + IN[4:], layout,
                                                   "MS:1003901", mz)                                         # R031
    case("fail", "fs_null_unpaired_interior", "FAIL", "signal_arrays_ordered",
         pair([100., None, None, 400., None, 600., None, None, 900.] + MZ[4:]))
    case("fail", "fs_null_pair_at_end", "FAIL", "signal_arrays_ordered", pair([100., 200., None, None] + MZ[4:]))
    case("fail", "fs_chunk_null_pair_at_end", "FAIL", "signal_arrays_ordered", pair([100., 200., 300., None, None] + MZ[4:], "chunk"))
    # ---- fix-chunk: chunked layout, decoding, chunk transforms (review 2); CH = base(layout="chunk")
    CH = dict(layout="chunk")
    def fc_no_intensity(a):                            # an m/z-only chunked table (no rule requires an intensity array)
        arrs = arrays_of(a, group="chunk"); arrs.pop("intensity")
        regroup(a, arrs, lambda doc: doc.update(entries=[e for e in doc["entries"] if e["path"] != "chunk.intensity"]), group="chunk")
    then_ = lambda *edits: lambda a: [e(a) for e in edits]
    # metadata-tables.md:139-140 (a parameter twice per row -> parameters list) is a metadata-table rule: the bounds and
    # values of one chunked array may carry its term
    case("pass", "fc_chunk_columns_mapped_to_one_term", "PASS", quiet="column_mapping_valid", **CH,
         edit=lambda a: [mapping(a, SD, name="m/z array", path=f"chunk.mz_chunk_{k}", accession="MS:1000514") for k in ("start", "end", "values")])
    # a main axis without a decoder: its points are len(indices) (vendor grid model) or unknown (another encoding), never 0
    case("pass", "fc_vendor_grid_model_mz_only", "PASS", quiet="per_spectrum_data_points", **CH,
         edit=then_(chunks(chunk_encoding=enc("MS:1003826"), mz_chunk_values=vals([]),
                           mz_grid=grid_col("MS:1004031", [0., .5, 1.], [200, 200, 200, 200])), fc_no_intensity))
    case("pass", "fc_unknown_encoding_mz_only", "PASS", warn="signal_arrays_ordered", **CH,
         edit=then_(encoding("MS:1000574"), fc_no_intensity))
    try:                                               # container.md: one encrypted column under a plaintext footer
        import pyarrow.parquet.encryption              # noqa: F401 (encrypted() above exists when this imports)
        case("pass", "fc_chunk_entity_index_encrypted", "PASS", quiet="chunk_contents", **CH,
             edit=lambda a: encrypted(a, SD, ["chunk.spectrum_index"]))
    except ImportError:
        pass
    # chunked-layout.md:425-426: an opaquely transformed column is a list<uint8>; only the grid encoding is a group
    case("fail", "fc_slof_column_is_a_group", "FAIL", "chunk_transform_columns", **CH,
         edit=extra_list("intensity_numpress_slof_bytes", slof[1], [{"bytes": [1, 2, 3]}] * 3,
                         pa.struct([("bytes", U8)]), drop_plain=True))
    def fc_empty_row_group(a):                         # spectra_data in row groups [12 rows, 0 rows]
        tbl, buf = a["tables"].pop(SD + ".parquet"), io.BytesIO()
        with pq.ParquetWriter(buf, tbl.schema, write_page_index=True) as w:
            w.write_table(tbl); w.write_table(tbl.slice(0, 0))
        a["members"][SD + ".parquet"] = buf.getvalue()
    case("pass", "fc_empty_row_group", "PASS", quiet="parquet_page_index", edit=fc_empty_row_group)
    # a secondary array (ion mobility) grid-encoded or MS-Numpress-linear encoded: as many values as the chunk has points
    im = lambda path, tr: entry("spectrum", f"chunk.{path}", "MS:1003006", "mean inverse reduced ion mobility array", "MS:1000523",
                                "MS:1002814", "chunk_transform", transform=tr)
    im_grid = lambda idx: (pa.array([{"grid_type": "MS:1003824", "parameters": [0., .001, 1.], "indices": idx}] * 3, GRID),
                           im("ion_mobility_grid", "MS:1003826"))
    case("pass", "fc_secondary_grid_four_of_four", "PASS", quiet=CC, **CH, edit=chunks(ion_mobility_grid=im_grid([900, 910, 920, 930])))
    case("fail", "fc_secondary_grid_three_of_four", "FAIL", CC, **CH, edit=chunks(ion_mobility_grid=im_grid([900, 910, 920])))
    case("fail", "fc_secondary_numpress_three_of_four", "FAIL", CC, **CH, edit=chunks(ion_mobility_numpress_linear_bytes=(
        pa.array([numpress([0.9, 0.91, 0.92])] * 3, BYTES), im("ion_mobility_numpress_linear_bytes", "MS:1002312"))))
    # chunked-layout.md:255-256: chunk_values of an MS-Numpress-linear row MUST be an empty list, not null
    case("fail", "fc_numpress_chunk_values_null", "FAIL", "signal_arrays_ordered", **CH,
         edit=chunks(chunk_encoding=enc("MS:1002312"), mz_chunk_values=pa.array([None] * 3, pa.large_list(pa.float64())),
                     mz_numpress_linear_bytes=npl(MZ[:4])))
    # chunk_values / chunk_secondary hold one list per chunk, not lists of lists
    case("fail", "fc_chunk_values_nested_lists", "FAIL", "array_index_valid", **CH,
         edit=chunks(mz_chunk_values=pa.array([[[200.], [300.], [400.]]] * 3, pa.large_list(pa.large_list(pa.float64())))))
    case("fail", "fc_chunk_secondary_nested_lists", "FAIL", "array_index_valid", **CH,
         edit=chunks(intensity=pa.array([[[5.], [4.], [3.], [2.]]] * 3, pa.large_list(pa.large_list(pa.float32())))))
    # OBO escapes: MS:1001476 is named 'X\!Tandem' in the OBO text, which is X!Tandem
    case("pass", "fc_cv_name_obo_escape", "PASS", quiet="param_name_matches_cv",
         edit=lambda a: a["metadata"]["software_list"].append({"id": "xt", "version": "1.0", "parameters": [
             {"accession": "MS:1001476", "name": "X!Tandem"}]}))
    # chunked-layout.md:443-444: of several alternative chunk_transform columns only one SHOULD hold a value
    case("pass", "fc_two_alternative_transforms_filled", "PASS", warn="signal_array_conventions", **CH,
         edit=chunks(chunk_encoding=enc("MS:1002312"), mz_chunk_values=vals([]), mz_numpress_linear_bytes=npl(MZ[:4]),
                     mz_grid=grid_col("MS:1003824", [0., .5, 1.], [200, 200, 200, 200])))
    # chunked-layout.md:301-302: grid_type holds a CV term CURIE
    case("fail", "fc_grid_type_not_a_curie", "FAIL", CC, **CH,
         edit=chunks(chunk_encoding=enc("MS:1003826"), mz_chunk_values=vals([]), mz_grid=grid_col("linear", [0., .5, 1.], [200, 200, 200, 200])))
    # ---- fix-tables: metadata tables, column specs, opt_ / mappings, term markers, parameters, CvMapping over tables, MSn
    PK = "spectra_peaks"
    def add_col(t, c, arr, **m):                       # column c appended to table t, with a mapping when m is given
        def edit(a):
            setT(a, t, T(a, t).append_column(c, arr))
            if m: mapping(a, t, path=c, **m)
        return edit
    # standardized columns MAY omit term_marker (metadata-tables.md:80-81); their values are children all the same
    case("pass", "ft_frame_representation_mapped_without_flag", "PASS", edit=add_col(
        SM, "ion_mobility_frame_representation", pa.array(["MS:1003441"] * 3), name="ion mobility frame representation", accession="MS:1003439"))
    case("fail", "ft_frame_representation_not_a_child", "FAIL", "column_mapping_valid",
         add_col(SM, "ion_mobility_frame_representation", pa.array(["MS:1000128"] * 3)))
    case("pass", "ft_zoom_scan_mapped_without_flag", "PASS", edit=add_col(
        SC, "zoom_scan", pa.array([True, False, False]), name="zoom scan", accession="MS:1000497"))
    # a child of a term the chapter MAY / MUST supply is no defined column: opt_ and a mapping (metadata-tables.md:35, Example 4)
    case("fail", "ft_unlisted_child_without_opt", "FAIL", "columns_spectra_metadata",
         add_col(SM, "calibration_spectrum", pa.array([True, False, False])))
    def si(name, mapped=True):
        def edit(a):
            with_precursor(0)(a)
            table(a, SI, "selected_ions", source_index=u64([1]), precursor_index=u64([0]), **{name: pa.array([0.95])})
            if mapped: mapping(a, SI, name="inverse reduced ion mobility", path=name, accession="MS:1002815")
        return edit
    case("fail", "ft_selected_ion_child_without_opt", "FAIL", "columns_spectra_metadata_selected_ions", si("inverse_reduced_ion_mobility"))
    case("pass", "ft_selected_ion_child_opt_mapped", "PASS", edit=si("opt_inverse_reduced_ion_mobility"))
    # undefined groups at any depth: a mapping for each leaf (metadata-tables.md:184-186; parquet.md:9-10)
    lohi = lambda: pa.StructArray.from_arrays([pa.array([1.0] * 3), pa.array([2.0] * 3)], names=["opt_lo", "opt_hi"])
    def deep(arr, leaves):
        return lambda a: [setT(a, SM, T(a, SM).append_column("opt_grp", arr)),
                          [mapping(a, SM, name=lf, path=lf, accession=None) for lf in leaves]]
    sub = lambda: pa.StructArray.from_arrays([lohi()], names=["opt_sub"])
    case("pass", "ft_group_of_group_mapped", "PASS", edit=deep(sub(), ["opt_grp.opt_sub.opt_lo", "opt_grp.opt_sub.opt_hi"]))
    lst = lambda: pa.StructArray.from_arrays([pa.array([[{"opt_lo": 1.0, "opt_hi": 2.0}]] * 3)], names=["opt_w"])
    case("pass", "ft_group_of_list_group_mapped", "PASS", edit=deep(lst(), ["opt_grp.opt_w.opt_lo", "opt_grp.opt_w.opt_hi"]))
    case("pass", "ft_list_of_list_group_mapped", "PASS", edit=deep(pa.array([[[{"opt_lo": 1.0, "opt_hi": 2.0}]]] * 3),
                                                                    ["opt_grp.opt_lo", "opt_grp.opt_hi"]))
    case("fail", "ft_group_of_group_leaf_unmapped", "FAIL", "columns_spectra_metadata", deep(sub(), ["opt_grp.opt_sub.opt_lo"]))
    # CvMapping over tables: an absent activation group, a false-only boolean marker, windows held in parameters lists
    case("fail", "ft_precursor_without_activation", "FAIL", "cv_term_placement_tables",
         lambda a: table(a, PR, "precursors", source_index=u64([1]), precursor_index=u64([0])))
    def cid_marker(values):
        def edit(a):
            table(a, PR, "precursors", source_index=u64([1, 2]), precursor_index=u64([0, 0]),
                  activation=pa.StructArray.from_arrays([pa.array([35.0, 35.0]), pa.array(values, pa.bool_())], names=["collision_energy", "opt_cid"]))
            mapping(a, PR, name="collision-induced dissociation", path="activation.opt_cid", accession="MS:1000133", term_marker=True)
        return edit
    case("fail", "ft_dissociation_marker_false_everywhere", "FAIL", "cv_term_placement_tables", cid_marker([False, None]))
    case("pass", "ft_dissociation_marker_true", "PASS", edit=cid_marker([True, True]))
    SWP = pa.large_list(pa.struct([("parameters", PARAMS)]))
    def window_params(*entries):
        def edit(a):
            setT(a, SC, col(T(a, SC), "scan_windows", pa.array([[{"parameters": list(entries)}]] * 3, SWP)))
            fe = a["files"][SC + ".parquet"]; fe["column_mapping"] = [m for m in fe["column_mapping"] if "scan_windows" not in m["path"]]
        return edit
    lower, upper = param("MS:1000501", "scan window lower limit", float=50.0), param("MS:1000500", "scan window upper limit", float=500.0)
    case("fail", "ft_scan_window_lower_limit_only_in_parameters", "FAIL", "cv_term_placement_tables", window_params(lower))
    case("pass", "ft_scan_window_limits_in_parameters", "PASS", edit=window_params(lower, upper))
    # term of the pinned release missing from the snapshot: no term, not "unverifiable" (conformance.md:25)
    case("fail", "ft_spectrum_type_not_a_term", "FAIL", "column_mapping_valid",
         lambda a: setT(a, SM, col(T(a, SM), "spectrum_type", pa.array(["MS:4999999"] * 3))))
    case("fail", "ft_instrument_model_not_a_term", "FAIL", "cv_term_placement_metadata",
         lambda a: a["metadata"]["instrument_configuration_list"][0].update(parameters=[{"accession": "MS:4999999", "name": "no such model"}]))
    case("fail", "ft_aux_data_type_not_a_term", "FAIL", "aux_arrays_spectra_metadata", aux(1, data_type="MS:4999999"))
    # auxiliary arrays: required fields, the param shape of `name`, one list level of `data`
    case("fail", "ft_aux_name_null", "FAIL", "aux_arrays_spectra_metadata", aux(1, name=None))
    case("fail", "ft_aux_name_name_null", "FAIL", "aux_arrays_spectra_metadata", aux(1, name=param("MS:1000786", None, string="x")))
    case("fail", "ft_aux_data_null", "FAIL", "aux_arrays_spectra_metadata", aux(1, data=None))
    case("fail", "ft_aux_items_null", "FAIL", "aux_arrays_spectra_metadata", aux(1, items=None))
    aux_with = lambda **kv: pa.struct([(f.name, kv.get(f.name, f.type)) for f in AUX])
    case("fail", "ft_aux_name_not_a_param", "FAIL", "columns_spectra_metadata",
         aux(1, typ=aux_with(name=pa.struct([("accession", pa.string())])), name={"accession": "MS:1000786"}))
    case("fail", "ft_aux_data_list_of_lists", "FAIL", "columns_spectra_metadata",
         aux(1, typ=aux_with(data=pa.large_list(pa.large_list(pa.uint8()))), data=[[0, 0], [128, 63]]))
    case("pass", "ft_aux_count_without_list_column", "PASS", warn="aux_arrays_spectra_metadata",
         edit=add_col(SM, "number_of_auxiliary_arrays", pa.array([2, 0, 0], pa.uint32())))
    # parameters lists: a promoted list-valued term, units varying between rows, the name (metadata-tables.md:96-140)
    case("fail", "ft_list_column_and_parameter", "FAIL", "parameter_not_in_column_and_list", lambda a: [
        setT(a, SM, T(a, SM).append_column("polynomial_delta_coordinate_interpolation_parameters", pa.array([[0.1, 0.01], None, None]))),
        setT(a, SM, col(T(a, SM), "parameters", pa.array([[poly("[0.1, 0.01]")], [], []], PARAMS)))])
    def iit_units(unit):
        def edit(a):
            entry_ = {**param("MS:1000927", "ion injection time", float=0.03), "unit": unit}
            setT(a, SC, T(a, SC).append_column("ion_injection_time", pa.array([10.0, 20.0, None]))
                 .append_column("parameters", pa.array([[], [], [entry_]], PARAMS)))
            mapping(a, SC, name="ion injection time", path="ion_injection_time", accession="MS:1000927", unit="UO:0000028")
        return edit
    case("fail", "ft_parameter_units_vary_between_rows", "FAIL", "parameter_not_in_column_and_list", iit_units("UO:0000010"))
    case("pass", "ft_parameter_same_unit_other_row", "PASS", edit=iit_units("UO:0000028"))
    # MSn chains across a precursor the archive does not hold (spectra.md:252-254)
    def chain(links, levels):
        def edit(a):
            setT(a, SM, col(col(T(a, SM), "ms_level", pa.array([1, 2, 3], pa.uint8())), "spectrum_type",
                            pa.array(["MS:1000579", "MS:1000580", "MS:1000580"])))
            table(a, PR, "precursors", source_index=u64([s for s, _ in links]), precursor_index=u64([p for _, p in links]),
                  activation=act(len(links)), ms_level=pa.array(levels, pa.uint8()))
        return edit
    case("fail", "ft_msn_chain_null_link_not_replicated", "FAIL", "msn_precursor_chain", chain([(1, None), (2, 1)], [2, 2]))
    case("fail", "ft_msn_chain_null_link_other_level", "FAIL", "msn_precursor_chain", chain([(1, None), (2, 1), (2, None)], [1, 2, 2]))
    case("pass", "ft_msn_chain_null_link_replicated", "PASS", quiet="msn_precursor_chain", edit=chain([(1, None), (2, 1), (2, None)], [1, 2, 1]))
    # several selected-ion records that are no co-isolation (spectra.md:304-305, :312)
    def selected(prec_targets, ions, **extra):
        def edit(a):
            table(a, PR, "precursors", source_index=u64([1] * len(prec_targets)), precursor_index=u64([0] * len(prec_targets)),
                  activation=act(len(prec_targets)), isolation_window=pa.StructArray.from_arrays(
                      [pa.array(prec_targets)], names=["isolation_window_target"]))
            mapping(a, PR, name="isolation window target m/z", path="isolation_window.isolation_window_target", accession="MS:1000827", unit="MS:1000040")
            table(a, SI, "selected_ions", source_index=u64([1] * len(ions)), precursor_index=u64([0] * len(ions)),
                  selected_ion_mz=pa.array(ions), **extra)
        return edit
    case("pass", "ft_ramp_records_without_selected_ion_index", "PASS", quiet="selected_ion_index_on_co_isolation", edit=selected(
        [445.3], [445.1, 445.1], ion_mobility_value=pa.array([-45.0, -30.0]), ion_mobility_type=pa.array(["MS:1003450", "MS:1003451"])))
    case("pass", "ft_two_precursor_selections_one_ion_each", "PASS", quiet="selected_ion_index_on_co_isolation",
         edit=selected([445.3, 645.3], [445.3, 645.3]))
    case("pass", "ft_two_selections_three_ions", "PASS", warn="selected_ion_index_on_co_isolation",
         edit=selected([445.3, 645.3], [445.3, 446.3, 645.3]))
    # keyword-less definitions: warnings (conventions.md:3-8)
    def chrom_index_from_1(a):
        setT(a, CM, col(T(a, CM), "index", pa.array([1], pa.uint64())))
        setT(a, CD, signal("chromatogram", [1, 1, 1], [0.0, 0.1, 0.2], [1., 2., 3.], "time", ("MS:1000595", "time array", "UO:0000031")))
    case("pass", "ft_chromatogram_index_from_1", "PASS", warn="entity_keys", edit=chrom_index_from_1, chromatograms=True)
    case("pass", "ft_scan_polarity_zero", "PASS", warn="defined_column_values",
         edit=lambda a: setT(a, SM, col(T(a, SM), "scan_polarity", pa.array([0, 0, 0], pa.int8()))))
    def chrom_ids(ids):
        def edit(a):
            setT(a, CM, pa.table({"index": u64([0, 1]), "id": pa.array(ids, pa.large_string()),
                                  "chromatogram_type": pa.array(["MS:1000235"] * 2), "number_of_data_points": u64([3, 3])}))
            setT(a, CD, signal("chromatogram", [0, 0, 0, 1, 1, 1], [0.0, 0.1, 0.2] * 2, [1., 2., 3.] * 2, "time",
                               ("MS:1000595", "time array", "UO:0000031")))
        return edit
    case("pass", "ft_chromatogram_ids_repeat", "PASS", warn="defined_column_values", edit=chrom_ids(["TIC", "TIC"]), chromatograms=True)
    case("pass", "ft_chromatogram_ids_unique", "PASS", quiet="defined_column_values", edit=chrom_ids(["TIC", "BPC"]), chromatograms=True)
    def prec_id(ids, index=0):
        return lambda a: table(a, PR, "precursors", source_index=u64([1]), precursor_index=u64([index]), activation=act(1),
                               precursor_id=pa.array(ids), ms_level=pa.array([1], pa.uint8()))
    case("pass", "ft_precursor_id_other_spectrum", "PASS", warn="precursor_id_matches_index", edit=prec_id(["scan=99"]))
    case("pass", "ft_precursor_id_matches", "PASS", quiet="precursor_id_matches_index", edit=prec_id(["scan=1"]))
    case("pass", "ft_external_precursor_not_usi", "PASS", warn="external_spectrum_usi", edit=prec_id(["scan=42"], None))
    case("pass", "ft_external_precursor_usi", "PASS", quiet="external_spectrum_usi", edit=prec_id(["mzspec:USI000000:sf1:scan:42"], None))
    case("pass", "ft_spectrum_reference_not_usi", "PASS", warn="external_spectrum_usi",
         edit=add_col(SC, "spectrum_reference", pa.array(["otherfile.raw scan 7", "scan=1", None])))
    case("pass", "ft_spectrum_reference_local_or_usi", "PASS", quiet="external_spectrum_usi",
         edit=add_col(SC, "spectrum_reference", pa.array(["mzspec:USI000000:sf1:scan:7", "scan=1", None])))
    # SHOULD-level statements without a rule so far
    def own_kinds(et, dk):
        def edit(a):
            a["members"]["u1.bin"] = b"x"
            a["files"]["u1.bin"] = {"entity_type": et, "data_kind": dk}
        return edit
    case("pass", "ft_own_kind_without_prefix", "PASS", warn="entity_kind_prefix", edit=own_kinds("features", "featuremap"))
    case("pass", "ft_own_kind_with_prefix", "PASS", quiet="entity_kind_prefix", edit=own_kinds("opt_features", "acme_featuremap"))
    case("pass", "ft_wavelength_files_empty", "PASS", warn="wavelength_files_without_spectra", wavelength=True,
         edit=lambda a: [setT(a, t, T(a, t).slice(0, 0)) for t in (WM, WD)])
    case("pass", "ft_wavelength_files_used", "PASS", quiet="wavelength_files_without_spectra", wavelength=True)
    def im_peaks(rep=None):                            # a timsTOF-style frame: centroid m/z, a per-peak ion mobility array
        def edit(a):
            with_peaks([2, None, 1])(a)
            t = T(a, PK); pt = t.column("point").combine_chunks()
            doc = array_index(t, "spectrum")
            doc["entries"].append(entry("spectrum", "point.mean_inverse_reduced_ion_mobility", "MS:1003006",
                                        "mean inverse reduced ion mobility array", "MS:1000523", "MS:1002814", "point"))
            setT(a, PK, set_array_index(pa.table({"point": pa.StructArray.from_arrays(
                [pt.field(i) for i in range(pt.type.num_fields)] + [pa.array([0.8, 0.9, 1.0])],
                names=[f.name for f in pt.type] + ["mean_inverse_reduced_ion_mobility"])}), "spectrum", doc))
            if rep:
                setT(a, SM, T(a, SM).append_column("ion_mobility_frame_representation", pa.array([rep] * 3)))
        return edit
    case("pass", "ft_im_frame_without_representation", "PASS", warn="ion_mobility_frame_representation", edit=im_peaks())
    case("pass", "ft_im_frame_with_representation", "PASS", quiet="ion_mobility_frame_representation", edit=im_peaks("MS:1003440"))
    def im_scans(types):                               # spectrum 0 sums two scans of distinct ion mobility
        def edit(a):
            t = T(a, SC).take(pa.array([0, 0, 1, 2]))
            t = col(col(t, "scan_index", u64(range(4))), "scan_start_time", pa.array([0.0, 0.0, 0.1, 0.2]))
            setT(a, SC, t.append_column("ion_mobility_value", pa.array([0.8, 0.9, None, None]))
                 .append_column("ion_mobility_type", pa.array(types)))
        return edit
    case("pass", "ft_im_values_without_dimension", "PASS", warn="ion_mobility_values_without_dimension",
         edit=im_scans(["MS:1002815", "MS:1002815", None, None]))
    # ---- fix-metadata: index JSON metadata, CVs, provenance, imaging (review 2)
    md = lambda a: a["metadata"]
    # R016: only the run's schema-required defaults may dangle into an empty list; other references are errors
    case("fail", "fm_software_id_into_empty_list", "FAIL", "id_references", lambda a: md(a).update(software_list=[]))
    case("fail", "fm_scan_settings_id_without_list", "FAIL", "id_references",
         lambda a: md(a)["instrument_configuration_list"][0].update(scan_settings_id="nope"))
    case("fail", "fm_source_file_ids_without_source_files", "FAIL", "id_references",
         lambda a: [md(a)["file_description"].update(source_files=[]),
                    md(a).update(scan_settings_list=[{"id": "ss", "source_file_ids": ["nope"], "parameters": []}])])
    case("pass", "fm_no_data_processing_methods", "PASS", warn="id_references", edit=lambda a: md(a).update(data_processing_method_list=[]))
    case("pass", "fm_no_instrument_configurations", "PASS", warn="id_references",
         edit=lambda a: [md(a).update(instrument_configuration_list=[]), setT(a, SC, T(a, SC).drop(["instrument_configuration_id"]))])
    # R042 / R071: a used CV needs a non-empty uri and version; an unused entry keeps the warning
    case("fail", "fm_cv_uri_empty", "FAIL", "cv_list_declared", cvl(uri=" "))
    case("fail", "fm_imaging_ims_version_empty", "FAIL", "cv_list_declared",
         lambda a: md(a).update(cv_list=[CV_MS, CV_UO, {**CV_IMS, "version": ""}]), **I)
    case("pass", "fm_unused_cv_version_empty", "PASS", warn="cv_list_uri_fixed_release",
         edit=lambda a: md(a)["cv_list"].append({"id": "NCIT", "version": "", "uri": "http://purl.obolibrary.org/obo/ncit/releases/2024-01-01/ncit.obo"}))
    # R073: the IMS commit hash in upper case names the same commit
    case("pass", "fm_imaging_ims_uri_uppercase_hash", "PASS", quiet="imaging_ims_cv_pinned",
         edit=lambda a: md(a).update(cv_list=[CV_MS, CV_UO, {**CV_IMS, "uri": IMS_URI.replace(IMS_URI.split("/")[5], IMS_URI.split("/")[5].upper())}]), **I)
    # R048: a name / obsolescence of an older declared release is info
    ms186 = {**CV_MS, "version": "4.1.186", "uri": CV_MS["uri"].replace("4.2.18", "4.1.186")}
    case("pass", "fm_cv_older_release_name", "PASS", quiet="param_name_matches_cv",
         edit=lambda a: [md(a).update(cv_list=[ms186, CV_UO]),
                         md(a)["instrument_configuration_list"][0].update(parameters=[{"accession": "MS:1001910", "name": "LTQ Orbitrap Elite"}])])
    case("pass", "fm_cv_older_release_obsolete_term", "PASS", quiet="cv_terms_exist",
         edit=lambda a: [md(a).update(cv_list=[ms186, CV_UO]),
                         md(a)["run"].update(parameters=[{"accession": "MS:4000052", "name": "XIC-Height quartile ratios", "value": "1"}])])
    # R057: a checksum term without a value records no checksum
    case("pass", "fm_source_file_checksum_without_value", "PASS", warn="sourcefile_checksum_value",
         edit=lambda a: sf(a)[0]["parameters"][2].pop("value"))
    # R059: an ion trap FT-ICR instrument SHOULD have several configurations
    def ltq_ft(n):
        def edit(a):
            ic = md(a)["instrument_configuration_list"][0]
            ic["parameters"] = [{"accession": "MS:1000448", "name": "LTQ FT"}]
            ic["components"][1]["parameters"] = [{"accession": "MS:1000079", "name": "fourier transform ion cyclotron resonance"}]
            md(a)["instrument_configuration_list"] += [{**copy.deepcopy(ic), "id": k} for k in range(1, n)]
        return edit
    case("pass", "fm_ltq_ft_one_configuration", "PASS", warn="instrument_multi_analyzer_configurations", edit=ltq_ft(1))
    case("pass", "fm_ltq_ft_two_configurations", "PASS", quiet="instrument_multi_analyzer_configurations", edit=ltq_ft(2))
    # R074: a recorded conversion to mzML implies a derived mzML file, which SHOULD be listed
    to_mzml = lambda a: md(a)["data_processing_method_list"][0]["methods"][0].update(parameters=[{"accession": "MS:1000544", "name": "Conversion to mzML"}])
    case("pass", "fm_derived_mzml_not_listed", "PASS", warn="derived_source_files_listed", edit=to_mzml)
    case("pass", "fm_derived_mzml_listed", "PASS", quiet="derived_source_files_listed",
         edit=lambda a: [to_mzml(a), sf(a).append({"id": "sf2", "name": "run.mzML", "location": "file:///data", "parameters": [
             {"accession": "MS:1000584", "name": "mzML format"}, {"accession": "MS:1000569", "name": "SHA-1", "value": "1" * 40}]})])
    # R079: an undeclared namespace without a snapshot, beside a declared CV without one, is a warning
    efo = {"id": "EFO", "version": "3.70.0", "uri": "http://www.ebi.ac.uk/efo/releases/v3.70.0/efo.owl"}
    case("pass", "fm_ncbitaxon_beside_efo", "PASS", warn="cv_list_declared",
         edit=lambda a: [md(a)["cv_list"].append(efo), md(a).update(sample_list=[{"id": "s1", "name": "x", "parameters": [
             {"accession": "EFO:0000408", "name": "disease"}, {"accession": "NCBITaxon:9606", "name": "Homo sapiens"}]}])])
    # R077: content-type / message-digest twice in one SignerInfo (RFC 5652 11.1, 11.2)
    case("fail", "fm_provenance_duplicate_message_digest", "FAIL", PS, prov(signed, attrs=("ct", "md", "md")))
    case("fail", "fm_provenance_duplicate_content_type", "FAIL", PS, prov(signed, attrs=("ct", "ct", "md")))
    # R078: provenance integer columns are uint64 (provenance.md:64-70)
    case("pass", "fm_provenance_index_int64", "PASS", warn=PT, edit=lambda a: [prov(signed)(a), setT(a, "provenance", col(
        T(a, "provenance"), "index", T(a, "provenance").column("index").cast(pa.int64())))])
    # R040: derived data adding a new file refers to the last glob node (provenance.md:244-245)
    def derived(ref):
        """members, glob, a new member v.bin whose signer carries a content-reference to ref(glob signature), final glob;
        every row with its own signature value."""
        sigval = [bytes([k]) * 64 for k in range(6)]
        def edit(a):
            a["members"]["v.bin"] = b"derived"
            a["files"]["v.bin"] = {"entity_type": "other", "data_kind": "other"}
            u64 = lambda v: struct.pack("<Q", v)
            attr = lambda o, v: der(0x30, oid(o), der(0x31, v))
            algid = lambda o: der(0x30, oid(o))
            rows, sigs = members + [G, ("v.bin", None, None), G], []
            for i, (fn, _, _) in enumerate(rows):
                d = b"".join(sigs) if fn == "*" else u64(i) + fn.encode() + member_bytes(a, fn)
                attrs = [attr("1.2.840.113549.1.9.3", oid("1.2.840.113549.1.7.1")),
                         attr("1.2.840.113549.1.9.4", der(0x04, hashlib.sha512(d).digest()))]
                if fn == "v.bin":
                    attrs.append(attr("1.2.840.113549.1.9.16.2.10", der(0x30, oid("1.2.840.113549.1.7.1"), der(0x04, b"stage-1"),
                                                                        der(0x04, ref(sigval[3])))))
                si = der(0x30, der(0x02, b"\x01"), der(0x80, b"\x01" * 20), algid(SHA512[0]), der(0xA0, *attrs),
                         algid(ED25519[0]), der(0x04, sigval[i]))
                sd = der(0x30, der(0x02, b"\x01"), der(0x31, algid(SHA512[0])), der(0x30, oid("1.2.840.113549.1.7.1")), der(0x31, si))
                sigs.append(der(0x30, oid("1.2.840.113549.1.7.2"), der(0xA0, sd)))
            a["tables"]["provenance.parquet"] = pa.table({
                "index": pa.array(range(len(rows)), pa.uint64()), "filename": pa.array([r[0] for r in rows], pa.string()),
                "offset": pa.array([None] * len(rows), pa.uint64()), "length": pa.array([None] * len(rows), pa.uint64()),
                "signature": pa.array(sigs, pa.binary())})
            a["files"]["provenance.parquet"] = {"entity_type": "provenance", "data_kind": "signature"}
        return edit
    case("pass", "fm_provenance_derived_file_refers_to_last_glob", "PASS", quiet=PS, edit=derived(lambda g: g))
    case("fail", "fm_provenance_derived_file_refers_elsewhere", "FAIL", PS, derived(lambda g: b"\x42" * 64))

    # ---- integration: findings moved between packages (R084, R045 provenance part, R044)
    # R084: a signature row names a member called like another table's logical name: read as itself
    renamed = {"spectra_data.parquet": "chromatograms_data", "chromatograms_data.parquet": "spectra_data",
               "spectra_metadata.parquet": "spectra_metadata_scans", "spectra_metadata_scans.parquet": "spectra_metadata"}
    def chunk_row_renamed(a):
        rename(renamed)(a)
        cc = pq.ParquetFile(io.BytesIO(member_bytes(a, "spectra_data"))).metadata.row_group(0).column(0)
        off = cc.dictionary_page_offset if cc.has_dictionary_page else cc.data_page_offset
        whole = [(n, None, None) for n in sorted(a["files"])]
        ext = lambda v, t: pa.array([None] * len(whole) + [v, None], t)
        prov(whole + [("spectra_data", off, cc.total_compressed_size), G],
             extra={"row_group": ext(0, pa.uint64()), "column": ext(0, pa.uint64()), "path": ext(cc.path_in_schema, pa.string())})(a)
    case("pass", "provenance_chunk_row_member_named_like_table", "PASS", quiet=PT, chromatograms=True, edit=chunk_row_renamed)
    # R045: the signature table's index form is a keyword-less definition (warning); segment order by index value
    case("pass", "provenance_index_one_based", "PASS", warn=PT, quiet=PS,
         edit=prov(members + [("spectra_data.parquet", 4, 100), G], index=[1, 2, 3, 4, 5]))
    case("fail", "provenance_segment_index_below_whole", "FAIL", PT,      # rows in order, the segment's index lower
         prov(members + [("spectra_data.parquet", 4, 100), G], index=[1, 2, 3, 0, 4]))
    return cases

if __name__ == "__main__":
    import sys
    out = sys.argv[1] if len(sys.argv) > 1 else os.path.join(os.path.dirname(__file__), "mzpeak_validator", "profiles", "mzpeak-0.9", "fixtures")
    for c in build_all(out): print("wrote", c)
    print("->", out)
