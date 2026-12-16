#!/usr/bin/env python
"""Checks of the SHOULD-level and ordering rules of the metadata tables that the fixtures of
make_fixtures.py cannot express: the streamed primitives (time order, time from scans, row
sequences, list nulls, the parameters-list reader) across batch boundaries, and malformed column
types of every column those rules read, which must give findings, never an exception.
Run: python test_tables-should.py  (exit 0 = pass).
"""
import os, sys, tempfile
import pyarrow as pa
import mzpeak_validator.core as core
import make_fixtures as mf

R = []
def check(label, ok, detail=""):
    R.append(bool(ok))
    print(f"  [{'ok ' if ok else 'FAIL'}] {label}{': ' + str(detail)[:200] if detail and not ok else ''}")

PROFILE = core._load_profile(str(core.PROFILES_ROOT / "mzpeak-0.9"))
MINE = {"representation_disposition", "representation_present", "time_sorted", "time_from_scans", "list_not_null",
        "row_sequence", "precursor_ms_level", "precursor_order", "precursor_chain", "co_isolation_index", "ion_mobility_ramp"}

def apply(d):
    """The rules of this work package on the archive d: (findings, exceptions)."""
    ar, rep, raised = core.Archive(d), core.Report(PROFILE, d), []
    try:
        for rule in PROFILE.rules:
            if rule["primitive"] in MINE:
                params = dict(rule.get("params", {}), _quick=False, _columns_all=PROFILE.columns)
                try:
                    core.PRIMITIVES[rule["primitive"]](ar, rule, rep, params)
                except core.EncryptedColumn:
                    pass
                except Exception as e:            # what run() would report as "rule ... raised ..."
                    raised.append(f"{rule['id']}: {type(e).__name__}: {e}")
    finally:
        ar.cleanup()
    return rep.findings, raised

def hits(findings, rule_id):
    return [f for f in findings if f["ruleId"] == rule_id]

u64 = lambda v: pa.array(v, pa.uint64())

def rich(n=5):
    """base(n) with every table these rules read: precursors (MSn chain), selected ions (co-isolation),
    products, a FAIMS ramp in the scans, wavelength scans, the representation in the parameters list."""
    a = mf.base(n=n, wavelength=True)
    t = a["tables"]
    sm = t["spectra_metadata.parquet"]
    t["spectra_metadata.parquet"] = mf.col(mf.col(sm, "ms_level", pa.array([1, 2, 3] + [1] * (n - 3), pa.uint8())),
                                          "spectra_combination", pa.array(["MS:1000571"] + [None] * (n - 1), pa.string()))
    t["spectra_metadata.parquet"] = mf.col(t["spectra_metadata.parquet"], "parameters",
                                          pa.array([[mf.param("MS:1000128", "profile spectrum")]] * n, mf.PARAMS))
    sc = t["spectra_metadata_scans.parquet"].take(pa.array([0] + list(range(n))))   # spectrum 0: a FAIMS ramp, two scans
    sc = mf.col(sc, "scan_index", u64(range(n + 1)))
    t["spectra_metadata_scans.parquet"] = sc.append_column("ion_mobility_value", pa.array([-45.0, -30.0] + [None] * (n - 1))) \
        .append_column("ion_mobility_type", pa.array(["MS:1003450", "MS:1003451"] + [None] * (n - 1), pa.string()))
    act = pa.StructArray.from_arrays([pa.array(["MS:1000133"] * 4, pa.string())], names=["dissociation_method"])
    files = {"spectra_metadata_precursors.parquet": ("precursors", pa.table({         # 2 <- 1 <- 0, 3 <- (not in the archive)
                 "source_index": u64([1, 2, 2, 3]), "precursor_index": u64([0, 1, 0, None]), "activation": act,
                 "ms_level": pa.array([1, 2, None, None], pa.uint8()),
                 "parameters": pa.array([[], [], [], [mf.param("MS:1000511", "ms level", integer=2)]], mf.PARAMS)})),
             "spectra_metadata_selected_ions.parquet": ("selected_ions", pa.table({
                 "source_index": u64([1, 1, 2, 2]), "precursor_index": u64([0, 0, 1, 0]), "selected_ion_index": u64([0, 1, 2, 3]),
                 "selected_ion_mz": pa.array([400.0, 401.0, 300.0, 400.0])})),
             "spectra_metadata_products.parquet": ("products", pa.table({
                 "source_index": u64([1]), "precursor_index": u64([0]), "product_index": u64([0])})),
             "wavelength_spectra_metadata_scans.parquet": ("scans", pa.table({
                 "source_index": u64([0]), "scan_index": u64([0]), "scan_start_time": pa.array([0.0]),
                 "scan_windows": pa.array([[]], t["spectra_metadata_scans.parquet"].schema.field("scan_windows").type)}))}
    for name, (kind, tbl) in files.items():
        t[name] = tbl
        a["files"][name] = {"entity_type": "wavelength_spectrum" if name.startswith("wavelength") else "spectrum",
                            "data_kind": kind, "column_mapping": []}
    return a

COLUMNS = [pa.array([None], pa.string()), pa.array(["x"]), pa.array([1.5]), pa.array([-3], pa.int32()), pa.array([True]),
           pa.array([[1, 2]], pa.list_(pa.int64())), pa.array([{"a": 1}]), pa.array([b"\x00"], pa.binary()), pa.array([[[1]]]),
           pa.array([7], pa.int64()).dictionary_encode(), pa.array(["MS:1000127"]).dictionary_encode(),
           pa.array([[{"accession": 5}]])]

def main():
    tmp = tempfile.mkdtemp(prefix="mzpeak_tables_should_")
    d = os.path.join(tmp, "a")

    print("== conformant archive with every table: no finding of these rules ==")
    mf.write(rich(), d)
    found, raised = apply(d)
    check("no exception", not raised, raised)
    check("no finding", not [f for f in found if f["level"] in ("error", "warning")], [f["message"] for f in found])

    print("== streaming across batch boundaries (batch size 2) ==")
    keep = core.BATCH_SIZE, core.LIST_BATCH
    core.BATCH_SIZE = core.LIST_BATCH = 2
    try:
        a = rich()
        a["tables"]["spectra_metadata.parquet"] = mf.col(a["tables"]["spectra_metadata.parquet"], "time",
                                                         pa.array([0.0, 0.2, 0.1, 0.3, 0.4]))
        mf.write(a, d)
        found, raised = apply(d)
        w = hits(found, "spectrum_index_time_sorted")
        check("time decrease between two batches -> warning at row 2", w and w[0]["location"].get("row") == 2, w)
        w = hits(found, "spectrum_time_from_scans")
        check("time unsorted: time compared with the range of the scan times, rows 1 and 2 differ",
              w and w[0]["location"].get("row") == 1 and "2 row(s)" in w[0]["message"], w)
        a = rich()
        sc = a["tables"]["spectra_metadata_scans.parquet"]
        a["tables"]["spectra_metadata_scans.parquet"] = mf.col(sc, "scan_index", u64([0, 1, 3, 4, 5, 6]))
        a["tables"]["spectra_metadata_scans.parquet"] = mf.col(a["tables"]["spectra_metadata_scans.parquet"], "scan_windows",
                                                               pa.array([[], [], [], None, [], []], sc.schema.field("scan_windows").type))
        sm = a["tables"]["spectra_metadata.parquet"]
        a["tables"]["spectra_metadata.parquet"] = mf.col(sm, "parameters", pa.array(
            [[mf.param("MS:1000128", "profile spectrum")]] * 4 + [[mf.param(None, "note"), mf.param("MS:1000127", "centroid spectrum")]],
            mf.PARAMS)).drop(["spectrum_representation"])
        mf.write(a, d)
        found, raised = apply(d)
        check("no exception with batch size 2", not raised, raised)
        w = hits(found, "secondary_index_sequence")
        check("scan_index break in the second batch -> row 2", w and w[0]["location"].get("row") == 2, w)
        w = hits(found, "scan_windows_empty_list")
        check("null scan_windows in the second batch -> row 3", w and w[0]["location"].get("row") == 3, w)
        w = hits(found, "centroids_in_peaks_table")
        check("centroid in the parameters list of the third batch -> row 4", w and w[0]["location"].get("row") == 4, w)
        check("every row states its representation", not hits(found, "spectrum_representation_every_row"))
    finally:
        core.BATCH_SIZE, core.LIST_BATCH = keep

    print("== MSn chain several levels deep ==")
    a = rich(6)
    a["tables"]["spectra_metadata_precursors.parquet"] = pa.table({    # 3 <- 2 <- 1 <- 0, spectrum 3 lacks its link to 0
        "source_index": u64([1, 2, 2, 3, 3]), "precursor_index": u64([0, 1, 0, 2, 1]),
        "activation": pa.StructArray.from_arrays([pa.array(["MS:1000133"] * 5, pa.string())], names=["dissociation_method"])})
    mf.write(a, d)
    found, _ = apply(d)
    w = hits(found, "msn_precursor_chain")
    check("MS4 without its link to the MS1 -> one missing link (3 -> 0)", w and "source_index 3" in w[0]["message"]
          and "1 link(s)" in w[0]["message"], w)

    print("== encrypted columns (container.md, Encryption): what cannot be read is not judged ==")
    try:
        import base64, datetime, hashlib, json, pyarrow.parquet as pq, pyarrow.parquet.encryption as pe
        class Kms(pe.KmsClient):
            def __init__(self, cfg): super().__init__()
            def wrap_key(self, key, master): return base64.b64encode(key)
            def unwrap_key(self, wrapped, master): return base64.b64decode(wrapped)
        factory = pe.CryptoFactory(lambda cfg: Kms(cfg))
        def encrypted(a, member, cols):
            mf.write(a, d)
            cfg = pe.EncryptionConfiguration(footer_key="k", plaintext_footer=True, column_keys={"k": cols},
                                             cache_lifetime=datetime.timedelta(minutes=1), data_key_length_bits=128)
            pq.write_table(a["tables"][member], os.path.join(d, member), write_page_index=True,
                           encryption_properties=factory.file_encryption_properties(pe.KmsConnectionConfig(), cfg))
            idx = json.load(open(os.path.join(d, "mzpeak_index.json")))
            for fe in idx["files"]:
                fe["checksum"] = hashlib.sha512(open(os.path.join(d, fe["name"]), "rb").read()).hexdigest()
            json.dump(idx, open(os.path.join(d, "mzpeak_index.json"), "w"))
            return apply(d)
        a = rich()
        sm = "spectra_metadata.parquet"
        a["tables"][sm] = mf.col(a["tables"][sm], "spectrum_representation", pa.array(["MS:1000128", None] + ["MS:1000127"] * 3))
        a["tables"][sm] = mf.col(a["tables"][sm], "parameters", pa.array([[]] * 5, mf.PARAMS))
        found, raised = encrypted(a, sm, ["spectrum_representation"])
        check("encrypted spectrum_representation: no representation finding, no exception",
              not raised and not hits(found, "spectrum_representation_every_row") and not hits(found, "centroids_in_peaks_table"),
              raised + [f["message"] for f in found])
        a = rich()
        pr = "spectra_metadata_precursors.parquet"
        a["tables"][pr] = mf.col(a["tables"][pr], "parameters", pa.array([[]] * 4, mf.PARAMS))
        found, raised = encrypted(a, pr, ["ms_level"])
        check("encrypted ms_level: no precursor_ms_level_when_unlinked", not raised and not hits(found, "precursor_ms_level_when_unlinked"),
              raised + [f["message"] for f in found])
        found, raised = encrypted(rich(), "spectra_metadata_scans.parquet", ["ion_mobility_value"])
        check("encrypted ion_mobility_value: no faims_ramp_scans", not raised and not hits(found, "faims_ramp_scans"),
              raised + [f["message"] for f in found])
    except ImportError:
        print("  (pyarrow built without Parquet encryption: skipped)")

    print("== malformed column types: findings, never an exception ==")
    base = rich()
    problems, n = [], 0
    for name, tbl in base["tables"].items():
        if base["files"][name]["data_kind"] in ("data_arrays", "peaks"):
            continue
        for i, fld in enumerate(tbl.schema):
            variants = [tbl.set_column(i, fld.name, pa.concat_arrays([alt] * tbl.num_rows) if tbl.num_rows else alt.slice(0, 0))
                        for alt in COLUMNS]
            variants += [tbl.remove_column(i), tbl.append_column(fld.name, tbl.column(i))]
            for v in variants:
                a = dict(base); a["tables"] = {**base["tables"], name: v}
                mf.write(a, d)
                n += 1
                problems += [f"{name}.{fld.name}: {r}" for r in apply(d)[1]]
    check(f"{n} mutated archives without an exception", not problems, problems[:5])

    print(f"RESULT: {'PASS' if all(R) else 'FAIL'} ({sum(R)}/{len(R)})")
    return 0 if all(R) else 1

if __name__ == "__main__":
    sys.exit(main())
