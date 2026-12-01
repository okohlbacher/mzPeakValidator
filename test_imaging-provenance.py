#!/usr/bin/env python
"""Checks of the imaging profile and the provenance table that the directory fixtures of
make_fixtures.py cannot express: the DER / CMS reader on a real OpenSSL signature and on mutated bytes
(findings, never exceptions), the Digest Process in ZIP mode and under --quick, the info findings
(signatures not verified; imaging profile not declared) and malformed provenance tables.
Run: python test_imaging-provenance.py  (exit 0 = pass).
"""
import hashlib, os, random, sys, tempfile, zipfile
import pyarrow as pa, pyarrow.parquet as pq
import mzpeak_validator.core as core
from mzpeak_validator import run
import make_fixtures as mf

# openssl cms -sign -digest <SHA-512 of b"mzPeak"> -md sha512 -nosmimecap -signer ed.crt -inkey ed.key -outform DER
# (OpenSSL 4.1.0, Ed25519, self-signed certificate, issuerAndSerialNumber, signing-time attribute)
REAL = bytes.fromhex(
    "3082029706092a864886f70d010702a082028830820284020101310d300b0609608648016503040203300b06092a864886f70d010701a082"
    "0139308201353081e8a00302010202142896fc7ef735e5b3627125a3b27404fb74d130b9300506032b65703021311f301d06035504030c16"
    "6d7a5065616b207465737420696e737472756d656e74301e170d3236313133303136343333385a170d3336313132373136343333385a3021"
    "311f301d06035504030c166d7a5065616b207465737420696e737472756d656e74302a300506032b657003210055251a1bf699c885d9e705"
    "0a3d50e401b854a28c1d02f15df21f3241f5004b19a3323030301d0603551d0e041604140c485ee0cee3bfbf33850f360999727e7f431033"
    "300f0603551d130101ff040530030101ff300506032b6570034100c2fbdec91272f980a3f5dff30517ecaf8f88bf1befcb82ca2ed3816d33"
    "e5272bc78414e1251d0139431c572da313bb9a2a6b6bad714139153237d4160ea2db0b318201243082012002010130393021311f301d0603"
    "5504030c166d7a5065616b207465737420696e737472756d656e7402142896fc7ef735e5b3627125a3b27404fb74d130b9300b0609608648"
    "016503040203a08189301806092a864886f70d010903310b06092a864886f70d010701301c06092a864886f70d010905310f170d32363131"
    "33303136343333385a304f06092a864886f70d010904314204406563cd103c0657635e91b9082a7db4b00395097b13b359ce776b8b02e312"
    "8432043f83b6e4a842cc712af5eecc212b79a74421d8f5d28e2a506f68af7247b842300506032b65700440f2a15ab9d25b7f2416d7bc54da"
    "3f766a3b7f6185042260b5b169d45a24ee4a9400d03b7187b16bf6277f6039c1abd38542c36c2bfbb6de08c9df9bc24cd70805")

R = []
def check(label, ok, detail=""):
    R.append(bool(ok))
    print(f"  [{'ok ' if ok else 'FAIL'}] {label}{': ' + str(detail)[:200] if detail and not ok else ''}")

def findings(rep, prefix, level=None):
    return [f for f in rep["findings"] if (f["ruleId"] or "").startswith(prefix) and (level is None or f["level"] == level)]

def zipped(d):
    out = d + ".mzpeak"
    with zipfile.ZipFile(out, "w", zipfile.ZIP_STORED) as z:
        for fn in sorted(os.listdir(d)):
            z.write(os.path.join(d, fn), fn)
    return out

def main():
    print("== DER / CMS reader ==")
    problems, digests = core._cms_signers(REAL)
    check("a real OpenSSL Ed25519 CMS signature has no problem", problems == [], problems)
    check("its message-digest attribute is read", digests == [hashlib.sha512(b"mzPeak").digest()], digests)
    hostile = [b"", b"\x30", b"\x30\x80\x00\x00", b"\x30\x84\xff\xff\xff\xff", b"\x1f\x00", b"\x30" * 64,
               b"\x30\x03\x06\x01\x80", REAL[:-1], REAL + b"\x00", b"\x30\x02\x06\x00"]
    rng, bad = random.Random(7), []
    for _ in range(3000):                             # byte flips, truncations, insertions of the real signature
        b = bytearray(REAL)
        for _ in range(rng.randint(1, 4)):
            i = rng.randrange(len(b))
            op = rng.randrange(3)
            if op == 0: b[i] = rng.randrange(256)
            elif op == 1: del b[i:i + rng.randint(1, 40)]
            else: b[i:i] = bytes(rng.randrange(256) for _ in range(rng.randint(1, 4)))
        hostile.append(bytes(b))
    for b in hostile:
        try:
            core._cms_signers(b)
        except (ValueError, IndexError):
            pass
        except Exception as e:                        # anything else would surface as "rule ... raised"
            bad.append(f"{type(e).__name__}: {e} on {b[:24].hex()}")
    check(f"{len(hostile)} malformed DER inputs give ValueError or problems, nothing else", not bad, bad[:3])

    tmp = tempfile.mkdtemp(prefix="mzpeak_imgprov_")
    mf.build_all(tmp)
    ok_dir, changed_dir = os.path.join(tmp, "pass", "provenance_table"), os.path.join(tmp, "fail", "provenance_member_changed")

    print("== provenance: digests, ZIP mode, --quick, info ==")
    rep = run(ok_dir)
    info = [f["message"] for f in findings(rep, "provenance_signatures", "info")]
    check("signed archive: no provenance error or warning",
          not [f for f in findings(rep, "provenance") if f["level"] != "info"], findings(rep, "provenance"))
    check("an info finding says the signatures are NOT verified", any("NOT cryptographically verified" in m for m in info), info)
    rep = run(zipped(ok_dir))
    check("ZIP mode: digests over the stored members match", not findings(rep, "provenance", "error"), findings(rep, "provenance", "error"))
    rep = run(zipped(changed_dir))
    check("ZIP mode: a member changed after signing is an error", findings(rep, "provenance_signatures", "error"))
    rep = run(changed_dir, quick=True)
    check("--quick: small members are still digested", findings(rep, "provenance_signatures", "error"))
    ar = core.Archive(changed_dir)
    try:
        prof = core._load_profile(str(core.PROFILES_ROOT / "mzpeak-0.9"))
        r = core.Report(prof, changed_dir)
        rule = {"id": "provenance_signatures", "primitive": "provenance_signatures", "severity": "error"}
        core.p_provenance_signatures(ar, rule, r, {"_quick": True, "quick_max_bytes": 10})
        msgs = [(f["level"], f["message"]) for f in r.findings]
        check("--quick over quick_max_bytes: members are not digested, an info says so",
              not any(l == "error" for l, _ in msgs) and any("not digested" in m for _, m in msgs), msgs)
    finally:
        ar.cleanup()
    member = open(os.path.join(ok_dir, "spectra_data.parquet"), "rb").read()
    for mode, path in (("directory", ok_dir), ("ZIP", zipped(ok_dir))):
        ar = core.Archive(path)
        try:
            seg = b"".join(core._member_range(ar, "spectra_data.parquet", 5, 1000, block=7))
            whole = b"".join(core._member_range(ar, "spectra_data.parquet", block=1000))
            past = b"".join(core._member_range(ar, "spectra_data.parquet", len(member) - 3, 50))
            check(f"{mode}: _member_range streams a segment, the whole member, and stops at its end",
                  seg == member[5:1005] and whole == member and past == member[-3:], (len(seg), len(whole), len(past)))
        finally:
            ar.cleanup()

    print("== imaging: profile not declared ==")
    rep = run(os.path.join(tmp, "pass", "imaging_profile_not_declared"))
    check("is_imaging without enabled: info that the imaging checks are not applied",
          any("not applied" in f["message"] for f in findings(rep, "imaging_position_columns", "info")))
    check("... and no imaging error or warning", not [f for f in findings(rep, "imaging") if f["level"] != "info"])
    rep = run(os.path.join(tmp, "pass", "valid"))
    check("an archive without imaging metadata gets no imaging finding", not findings(rep, "imaging"))

    print("== malformed provenance tables: findings, never 'raised' ==")
    cols = [pa.array([None], pa.string()), pa.array(["x"]), pa.array([1.5]), pa.array([-3], pa.int32()), pa.array([True]),
            pa.array([[1, 2]], pa.list_(pa.int64())), pa.array([{"a": 1}]), pa.array([b"\x00"], pa.binary()), pa.array([[[1]]])]
    raised, n = [], 0
    prov = pq.read_table(os.path.join(ok_dir, "provenance.parquet"))
    variants = [prov.drop([c]) for c in prov.column_names] + [prov.append_column(c, prov.column(c)) for c in prov.column_names]
    for i, fld in enumerate(prov.schema):
        variants += [prov.set_column(i, fld.name, pa.concat_arrays([alt] * prov.num_rows)) for alt in cols]
    variants.append(prov.set_column(prov.schema.get_field_index("signature"), "signature",
                                    pa.array([b"\x30\x84\xff\xff\xff\xff"] * prov.num_rows, pa.large_binary())))
    for t in variants:
        a = mf.base(); a["tables"]["provenance.parquet"] = t
        a["files"]["provenance.parquet"] = {"entity_type": "provenance", "data_kind": "signature"}
        d = os.path.join(tmp, "m"); mf.write(a, d)
        for quick in (False, True):
            n += 1
            try:
                raised += [f["message"] for f in run(d, quick=quick)["findings"] if " raised " in f["message"]]
            except Exception as e:
                raised.append(f"engine {type(e).__name__}: {e}")
    check(f"{n} runs over malformed provenance tables end without an exception", not raised, raised[:3])

    print(f"RESULT: {'PASS' if all(R) else 'FAIL'} ({sum(R)}/{len(R)})")
    return 0 if all(R) else 1

if __name__ == "__main__":
    sys.exit(main())
