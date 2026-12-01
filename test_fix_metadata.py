#!/usr/bin/env python
"""Checks of the metadata package (review 2) that the directory fixtures of make_fixtures.py cannot
express: the cost of hostile OBJECT IDENTIFIERs and of many glob nodes (time-bounded), the IMS version
in imaging archives, content-reference parsing, and the release-dependent severities of cv_terms_exist.
Run: python test_fix_metadata.py  (exit 0 = pass).
"""
import hashlib, os, shutil, struct, sys, tempfile, time
import pyarrow as pa
import mzpeak_validator.core as core
from mzpeak_validator import run
import make_fixtures as mf

R = []
def check(label, ok, detail=""):
    R.append(bool(ok))
    print(f"  [{'ok ' if ok else 'FAIL'}] {label}{': ' + str(detail)[:200] if detail and not ok else ''}")

class Rep:
    def __init__(self): self.findings = []
    def add(self, rule, level, message, location=None, recovery=None, fix=None): self.findings.append((level, message))
    def levels(self): return [lv for lv, _ in self.findings]

class Ar:
    """Only what the index-level primitives read."""
    def __init__(self, metadata): self.index, self._curies = {"files": [], "metadata": metadata}, {}
    def has_file(self, name): return False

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

def cms(digest, extra=(), ctype=None, glob_prefix=None):
    attr = lambda o, v: der(0x30, oid(o), der(0x31, v))
    attrs = [attr("1.2.840.113549.1.9.3", oid("1.2.840.113549.1.7.1")), attr("1.2.840.113549.1.9.4", der(0x04, digest))]
    algid = lambda o: der(0x30, oid(o))
    si = der(0x30, der(0x02, b"\x01"), der(0x80, b"\x01" * 20), algid("2.16.840.1.101.3.4.2.3"),
             der(0xA0, *attrs, *(attr(o, v) for o, v in extra)), algid("1.3.101.112"), der(0x04, b"\x00" * 64))
    sd = der(0x30, der(0x02, b"\x01"), der(0x31, algid("2.16.840.1.101.3.4.2.3")), der(0x30, oid("1.2.840.113549.1.7.1")), der(0x31, si))
    return der(0x30, ctype or oid("1.2.840.113549.1.7.2"), der(0xA0, sd))

def globbed(d, n_globs, prefix):
    """base() + a signature table: one whole-file row per member, then n_globs glob rows with correct digests
    (prefix: the reading with index and "*" hashed first)."""
    a = mf.base()
    mf.write(a, d)
    names = ["spectra_metadata.parquet", "spectra_metadata_scans.parquet", "spectra_data.parquet"]
    sigs, h = [], hashlib.sha512()
    for i, fn in enumerate(names):
        sigs.append(cms(hashlib.sha512(struct.pack("<Q", i) + fn.encode() + open(os.path.join(d, fn), "rb").read()).digest()))
    body = b"".join(sigs); h.update(body)
    for i in range(len(names), len(names) + n_globs):
        dg = hashlib.sha512(struct.pack("<Q", i) + b"*" + body).digest() if prefix else h.copy().digest()
        s = cms(dg); sigs.append(s); body += s if prefix else b""; h.update(s)
    rows = names + ["*"] * n_globs
    a["tables"]["provenance.parquet"] = pa.table({
        "index": pa.array(range(len(rows)), pa.uint64()), "filename": pa.array(rows, pa.string()),
        "offset": pa.array([None] * len(rows), pa.uint64()), "length": pa.array([None] * len(rows), pa.uint64()),
        "signature": pa.array(sigs, pa.binary())})
    a["files"]["provenance.parquet"] = {"entity_type": "provenance", "data_kind": "signature"}
    mf.write(a, d)

def main():
    print("== R075: a hostile OBJECT IDENTIFIER is refused by its length ==")
    long_arc = der(0x06, b"\x81" * 600_000 + b"\x01")
    t0 = time.time()
    try:
        core._cms_signers(cms(b"\x00" * 64, ctype=long_arc)); raised = None
    except ValueError as e:
        raised = str(e)
    check("600 KB one-arc OID: ValueError within 0.5 s", raised and time.time() - t0 < 0.5, (raised, time.time() - t0))
    uuid_attr = ("2.25.329800735698586629295641978511506172918", der(0x0C, b"x"))   # X.667 UUID arc ~2^128
    problems, digests = core._cms_signers(cms(b"\x01" * 64, extra=[uuid_attr]))
    check("a 2.25.<uuid> signed attribute is no problem", problems == [] and digests == [b"\x01" * 64], problems)

    print("== R040: content-reference parsing ==")
    info = {}
    problems, _ = core._cms_signers(cms(b"\x01" * 64, extra=[("1.2.840.113549.1.9.16.2.10", der(0x02, b"\x05"))]), info)
    check("a content-reference that is no ContentReference is a problem, not an exception",
          any("content-reference" in p for p in problems) and not info.get("references"), problems)
    ref = der(0x30, oid("1.2.840.113549.1.7.1"), der(0x04, b"id"), der(0x04, b"\x07" * 64))
    info = {}
    problems, _ = core._cms_signers(cms(b"\x01" * 64, extra=[("1.2.840.113549.1.9.16.2.10", ref)]), info)
    check("a ContentReference yields its originatorSignatureValue and the signature value",
          problems == [] and info.get("references") == [b"\x07" * 64] and info.get("signatures") == [b"\x00" * 64], (problems, info))

    print("== R076: glob digests are linear in the glob count ==")
    tmp = tempfile.mkdtemp(prefix="mzpeak_fixmeta_")
    try:
        d = os.path.join(tmp, "plain"); globbed(d, 8000, prefix=False)
        t0 = time.time(); rep = run(d); dt = time.time() - t0
        prov = [f for f in rep["findings"] if f["ruleId"] == "provenance_signatures" and f["level"] != "info"]
        check(f"8000 plain-reading glob rows: PASS in {dt:.1f} s (< 4 s)", rep["verdict"] == "PASS" and not prov and dt < 4, (dt, prov[:2]))
        d = os.path.join(tmp, "prefixed"); globbed(d, 3000, prefix=True)
        t0 = time.time(); rep = run(d); dt = time.time() - t0
        prov = [f for f in rep["findings"] if f["ruleId"] == "provenance_signatures"]
        capped = [f for f in prov if f["level"] == "info" and "were not compared" in f["message"]]
        check(f"3000 index-reading glob rows: no error, the rest capped as info, {dt:.1f} s (< 6 s)",
              rep["verdict"] == "PASS" and capped and not [f for f in prov if f["level"] != "info"] and dt < 6, (dt, prov[:3]))
        d = os.path.join(tmp, "prefixed_small"); globbed(d, 50, prefix=True)
        rep = run(d)
        check("50 index-reading glob rows: compared, no finding beyond the not-verified info",
              [f["level"] for f in rep["findings"] if f["ruleId"] == "provenance_signatures"] == ["info"], rep["findings"][-3:])
    finally:
        shutil.rmtree(tmp, ignore_errors=True)

    print("== R071: the IMS version is checked in imaging archives ==")
    ims = {"id": "IMS", "version": "1.1.0", "uri": mf.IMS_URI}
    def uri_rel(cvl):
        rep = Rep(); core.p_cv_uri_release(Ar({"imaging": {"enabled": True}, "cv_list": cvl}), {"id": "t", "severity": "warning"},
                                           rep, {"skip_in_imaging": ["IMS"]})
        return rep.levels()
    check("a second IMS entry with a blank version -> warning", uri_rel([ims, {**ims, "version": " "}]) == ["warning"],
          uri_rel([ims, {**ims, "version": " "}]))
    check("the commit uri itself stays imaging_ims_cv_pinned's", uri_rel([ims]) == [])

    print("== R048: cv_terms_exist against the declared release ==")
    prof = core._load_profile(str(core.PROFILES_ROOT / "mzpeak-0.9"))
    cvp = {"_cv": prof.cv, "_cv_obsolete": prof.cv_obsolete, "_cv_versions": {"MS": "4.2.18"}, "_quick": True}
    obs = sorted(a for a in prof.cv_obsolete if a.startswith("MS:"))[0]
    def terms(version, acc):
        md = {"cv_list": [{"id": "MS", "version": version, "uri": "x"}], "run": {"id": "r", "parameters": [{"accession": acc, "name": "x"}]}}
        rep = Rep(); core.p_cv_terms_exist(Ar(md), {"id": "t", "severity": "warning"}, rep, cvp)
        return rep.levels()
    for version, acc, want in (("4.1.186", obs, "info"), ("4.1.186", "MS:9999999", "warning"), ("4.99.0", "MS:9999999", "info"),
                               ("4.99.0", obs, "warning"), ("4.2.18", obs, "warning")):
        check(f"declared {version}, {'obsolete' if acc == obs else 'absent'} term -> {want}", terms(version, acc) == [want], terms(version, acc))

    print(f"RESULT: {'PASS' if all(R) else 'FAIL'} ({sum(R)}/{len(R)})")
    return 0 if all(R) else 1

if __name__ == "__main__":
    sys.exit(main())
