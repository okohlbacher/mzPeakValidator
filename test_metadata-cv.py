#!/usr/bin/env python
"""Checks of the JSON-metadata and CV primitives that the directory fixtures of make_fixtures.py
express only one case at a time: the uri forms cv_list_uri_fixed_release judges (the samples' and
the specification's uris stay silent), the CV-prefix / cv_list-id heuristic of cv_list_declared,
param_names over untrusted JSON, the `@` reference filter of the CvMapping JSON paths, and the
robustness of sdrf_sample_names. Drives the primitives with stub archives (only the index and,
for the SDRF, raw members are read).
Run: python test_metadata-cv.py  (exit 0 = pass).
"""
import sys
import mzpeak_validator.core as core

R = []
def check(label, ok, detail=""):
    R.append(bool(ok))
    print(f"  [{'ok ' if ok else 'FAIL'}] {label}{': ' + str(detail)[:160] if detail and not ok else ''}")

class Rep:
    def __init__(self): self.findings = []
    def add(self, rule, level, message, location=None, recovery=None, fix=None):
        self.findings.append((level, message))
    def levels(self): return [lv for lv, _ in self.findings]

class Ar:
    """Only what the index-level primitives read: the index, raw members, no Parquet tables."""
    def __init__(self, metadata, files=(), members=None):
        self.index = {"files": list(files), "metadata": metadata}
        self.members, self._curies = members or {}, {}
    def has_file(self, name): return False
    def has_member(self, name): return name in self.members
    def member_size(self, name): return len(self.members[name])
    def read_member(self, name, n=None): return self.members[name]

PROFILE = core._load_profile(str(core.PROFILES_ROOT / "mzpeak-0.9"))
CVP = {"_cv": PROFILE.cv, "_cv_isa": PROFILE.cv_isa, "_cv_names": PROFILE.cv_names,
       "_cv_obsolete": PROFILE.cv_obsolete, "_cv_versions": {"MS": "4.2.18", "UO": "2026-01-16", "IMS": "1.1.0"}}

def uri_levels(uri, version, imaging=False, cid="MS"):
    md = {"cv_list": [{"id": cid, "version": version, "uri": uri}]}
    if imaging: md["imaging"] = {"enabled": True}
    rep = Rep(); core.p_cv_uri_release(Ar(md), {"id": "t", "severity": "warning"}, rep, {"skip_in_imaging": ["IMS"]})
    return rep.levels()

def main():
    print("== cv_list_uri_fixed_release: uri forms ==")
    silent = [("https://raw.githubusercontent.com/HUPO-PSI/psi-ms-CV/v4.2.18/psi-ms.obo", "4.2.18"),
              ("http://purl.obolibrary.org/obo/ms/4.2.12/psi-ms.obo", "4.2.12"),          # cv_list.json examples
              ("http://purl.obolibrary.org/obo/ms/4.1.186/psi-ms.obo", "4.1.186"),
              ("http://purl.obolibrary.org/obo/uo/releases/2026-01-16/uo.obo", "2026-01-16"),
              ("https://raw.githubusercontent.com/imzML/imzML/2c28b05ca297430303627d8c7d192cac1a2b1374/imagingMS.obo", "1.1.0"),
              ("http://purl.obolibrary.org/obo/ncit/releases/2024-01-01/ncit.obo", "24.01e"),  # the CV's own version scheme
              ("https://github.com/HUPO-PSI/psi-ms-CV/releases/download/v4.1.30/psi-ms.obo", "v4.1.30"),
              ("http://192.168.0.10/cv/psi-ms.obo", "4.2.18"),                         # digits of a host are no release
              ("http://psidev.cvs.sourceforge.net/viewvc/psidev/psi/psi-ms/mzML/controlledVocabulary/psi-ms.obo", "3.79.0")]
    for uri, ver in silent:
        lv = uri_levels(uri, ver)
        check(f"silent: {uri[-48:]} / {ver}", lv == [], lv)
    warned = [("https://raw.githubusercontent.com/HUPO-PSI/psi-ms-CV/master/psi-ms.obo", "4.2.18"),
              ("https://raw.githubusercontent.com/HUPO-PSI/psi-ms-CV/refs/heads/main/psi-ms.obo", "4.2.18"),
              ("https://github.com/HUPO-PSI/psi-ms-CV/releases/latest/download/psi-ms.obo", "4.2.18"),
              ("https://raw.githubusercontent.com/HUPO-PSI/psi-ms-CV/HEAD/psi-ms.obo", "4.2.18"),
              ("http://purl.obolibrary.org/obo/ms.obo", "4.2.18"),
              ("http://purl.obolibrary.org/obo/ms/psi-ms.obo", "4.2.18"),
              ("https://raw.githubusercontent.com/HUPO-PSI/psi-ms-CV/v4.2.17/psi-ms.obo", "4.2.18"),
              ("http://purl.obolibrary.org/obo/uo/releases/2025-05-05/uo.obo", "2026-01-16"),
              ("", "4.2.18")]
    for uri, ver in warned:
        lv = uri_levels(uri, ver)
        check(f"one warning: {uri[-48:] or '(empty)'} / {ver}", lv == ["warning"], lv)
    check("an empty version -> warning", uri_levels("http://purl.obolibrary.org/obo/ms/4.2.12/psi-ms.obo", "") == ["warning"])
    on_branch = "https://raw.githubusercontent.com/imzML/imzML/refs/heads/master/imagingMS.obo"
    check("IMS on a branch, imaging archive -> left to imaging_ims_cv_pinned", uri_levels(on_branch, "1.1.0", True, "IMS") == [])
    check("IMS on a branch, other archive -> warning", uri_levels(on_branch, "1.1.0", False, "IMS") == ["warning"])
    for bad in ({"id": ["MS"], "version": "1", "uri": "x"}, {"id": "MS", "version": 4, "uri": 7}, "MS", None):
        rep = Rep(); core.p_cv_uri_release(Ar({"cv_list": [bad]}), {"id": "t"}, rep, {})
        check(f"malformed entry {bad!r}: no finding, no exception", rep.findings == [])

    print("== cv_list_declared: a cv_list id that is not the CURIE prefix ==")
    def declared(cvl, unit=None):
        md = {"cv_list": cvl, "file_description": {"contents": [{"accession": "MS:1000579", "name": "MS1 spectrum", "unit": unit}]}}
        rep = Rep(); core.p_cv_list_consistency(Ar(md), {"id": "t", "severity": "error"}, rep, {**CVP, "_quick": True})
        return rep.levels()
    ms = {"version": "4.2.18", "uri": "https://raw.githubusercontent.com/HUPO-PSI/psi-ms-CV/v4.2.18/psi-ms.obo"}
    check("id 'PSI-MS' for MS -> warning (SHOULD)", declared([{"id": "PSI-MS", **ms}]) == ["warning"], declared([{"id": "PSI-MS", **ms}]))
    check("full_name naming the prefix -> warning", declared([{"id": "psims", "full_name": "PSI MS", "version": "1", "uri": "x"}]) == ["warning"])
    check("an unrelated unused entry -> error (MUST)", declared([{"id": "EFO", "version": "3.70.0", "uri": "http://www.ebi.ac.uk/efo/efo.owl"}]) == ["error"])
    check("an entry naming the prefix but used by its own CURIEs -> error",
          declared([{"id": "UO", "full_name": "MS units", "version": "1", "uri": "x"}], unit="UO:0000031") == ["error"])
    check("declared as MS -> no finding", declared([{"id": "MS", **ms}]) == [])

    print("== param_name_matches_cv over untrusted JSON (index only) ==")
    def names(md):
        rep = Rep(); core.p_param_names(Ar(md), {"id": "t", "severity": "warning"}, rep, {**CVP, "_quick": True})
        return rep.levels()
    sw = lambda *ps: {"software_list": [{"id": "s", "version": "1", "parameters": list(ps)}]}
    check("name differs -> warning", names(sw({"accession": "MS:1000615", "name": "ProteoWizard"})) == ["warning"])
    check("case and blanks differ only -> no finding", names(sw({"accession": "MS:1000615", "name": " proteowizard SOFTWARE"})) == [])
    check("a term the snapshot lacks -> cv_terms_exist's, no finding", names(sw({"accession": "MS:1999999", "name": "x"})) == [])
    obs = next(iter(sorted(a for a in PROFILE.cv_obsolete if a.startswith("MS:"))), None)
    check("an obsolete term -> no finding", obs is None or names(sw({"accession": obs, "name": "x"})) == [])
    check("an uncontrolled parameter -> no finding", names(sw({"accession": None, "name": "anything"})) == [])
    check("a non-string name -> no finding", names(sw({"accession": "MS:1000615", "name": 7})) == [])
    check("one finding per (accession, name)", names({**sw({"accession": "MS:1000615", "name": "pwiz"}), "run": {
        "id": "r", "parameters": [{"accession": "MS:1000615", "name": "pwiz"}]}}) == ["warning"])
    deep = {"accession": "MS:1000615", "name": "pwiz"}
    for _ in range(5000): deep = [deep]
    check("5000 levels of nesting -> found, no RecursionError", names({"sample_list": deep}) == ["warning"])
    check("metadata.accession / unknown keys are not params", names({"accession": "MS:1000615", "name": "x",
                                                                    "opt_x": {"accession": "MS:1000615", "name": "y"}}) == [])

    print("== CvMapping JSON paths: the @ reference filter ==")
    walk = lambda root, path: list(core._json_walk(root, core._json_segs(path), root))
    root = {"metadata": {"run": {"default_source_file_id": "b"},
                         "file_description": {"source_files": [{"id": "a"}, {"id": "b"}, {"id": "c"}]}}}
    p = "/metadata/file_description/source_files[id=@metadata.run.default_source_file_id]"
    check("selects the default source file", walk(root, p) == [{"id": "b"}], walk(root, p))
    root["metadata"]["run"]["default_source_file_id"] = "a/b]"                  # an id with path characters
    root["metadata"]["file_description"]["source_files"].append({"id": "a/b]"})
    check("an id with '/' and ']' resolves", walk(root, p) == [{"id": "a/b]"}], walk(root, p))
    root["metadata"]["run"].pop("default_source_file_id")
    check("no reference -> no instance", walk(root, p) == [])
    check("literal filters unchanged", walk({"x": [{"t": "ionsource"}, {"t": "analyzer"}]}, "/x[t=analyzer]") == [{"t": "analyzer"}])

    print("== sdrf_sample_names: robustness ==")
    def sdrf(payload, names, cap=None, sources=("run.raw",)):
        md = {"sample_list": [{"id": f"s{i}", **({"name": n} if n is not None else {})} for i, n in enumerate(names)],
              "file_description": {"source_files": [{"id": s, "name": s} for s in sources]}}
        files = [{"name": "x.tsv", "entity_type": "other", "data_kind": "sdrf"}]
        rep = Rep(); core.p_sdrf_sample_names(Ar(md, files, {"x.tsv": payload}), {"id": "t", "severity": "warning"}, rep,
                                             {"max_bytes": cap} if cap else {})
        return rep.levels()
    tsv = b"source name\tcomment[data file]\nA\trun.raw\nB\tother.raw\n"
    check("name found -> no finding", sdrf(tsv, ["A"]) == [])
    check("name of another run's row -> warning", sdrf(tsv, ["B"]) == ["warning"])
    check("no row names a source file -> the whole column", sdrf(tsv, ["B"], sources=("x.raw",)) == [])
    check("CRLF, BOM, header spacing and case", sdrf(b"\xef\xbb\xbfSource  Name\r\nA \r\n", ["A"]) == [])
    check("a sample without a name is skipped", sdrf(tsv, [None]) == [])
    check("no sample_list -> SDRF not read", sdrf(b"garbage", []) == [])
    check("empty SDRF -> one warning", sdrf(b"", ["A", "B"]) == ["warning"])
    check("binary garbage -> one warning, no exception", sdrf(bytes(range(256)) * 4, ["A"]) == ["warning"])
    check("larger than max_bytes -> info", sdrf(tsv, ["Z"], cap=8) == ["info"])
    rep = Rep(); core.p_sdrf_sample_names(Ar({"sample_list": [{"id": "s", "name": "A"}]},
                                             [{"name": "gone.tsv", "entity_type": "other", "data_kind": "sdrf"}]),
                                          {"id": "t"}, rep, {})
    check("a listed SDRF that is missing -> index_files_present's, no finding", rep.findings == [])
    rep = Rep(); core.p_sdrf_sample_names(Ar({"sample_list": "x", "file_description": 3}, [{"name": 5}]), {"id": "t"}, rep, {})
    check("malformed metadata -> no finding, no exception", rep.findings == [])

    print(f"RESULT: {'PASS' if all(R) else 'FAIL'} ({sum(R)}/{len(R)})")
    return 0 if all(R) else 1

if __name__ == "__main__":
    sys.exit(main())
