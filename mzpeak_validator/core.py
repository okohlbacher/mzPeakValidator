#!/usr/bin/env python3
"""
mzPeakValidator — a first, language-independent-by-design validator for mzPeak.

Loads a versioned *validation profile* (schemas + pinned CV snapshots + a
declarative rule set) and runs it against an mzPeak archive (.mzpeak ZIP or an
unpacked directory). Rules are data; this engine implements the rule-primitive
catalog. See docs/validation-design.md.

Profile selection: --profile wins; else the archive's
`mzpeak_index.json.metadata.version` selects `profiles/mzpeak-<major.minor>`;
else (no/unknown version) the latest known profile is used (with a warning; a
major version newer than every known profile is an error).

Usage (installed console script, or `python -m mzpeak_validator`):
    mzpeak-validate <archive> [--profile DIR] [--profiles-dir DIR]
                    [--json report.json] [--log findings.log] [--quick]

Exit: 0 if no errors, 1 if any error-level finding, 2 on engine failure.
"""
import argparse, bisect, functools, gzip, hashlib, io, json, os, re, shutil, struct, sys, tempfile, threading, zipfile, zlib
from pathlib import Path

try:
    import numpy as np
    import pyarrow as pa
    import pyarrow.parquet as pq
    import pyarrow.compute as pc
    import jsonschema                                           # noqa: F401 — the index and array-index rules
    if int(pa.__version__.split(".")[0]) < 17:                  # string_view, list_view, pre_buffer=False
        raise ImportError(f"pyarrow {pa.__version__} is older than 17")
except Exception as e:                                          # pragma: no cover
    # without them rules would fail one by one and report a conformant archive as broken
    print("ERROR: pyarrow >= 17, numpy and jsonschema are required (pip install mzpeak-validator):", e, file=sys.stderr)
    sys.exit(2)

# Build an offline JSON-Schema validator with a $ref store and a CURIE format checker.
# jsonschema 4.18+ replaced RefResolver with the `referencing` library;
# support both so the code runs on jsonschema 3–4+.

@functools.lru_cache(maxsize=None)
def _ecma_re(p):
    """A JSON Schema `pattern` (ECMA-262) as a compiled Python regex of the same meaning: named groups
    (?<name>...) → (?P<name>...); \\d and \\w are ASCII-only, (?a); and a final `$` matches the end of
    input only (\\Z), not also before a final newline — "0.9.0\\n" is no semantic version."""
    p = re.sub(r'\(\?<([^>=!]+)>', r'(?P<\1>', p)
    p = re.sub(r'(?<!\\)((?:\\\\)*)\$$', r'\1\\Z', p)
    return re.compile("(?a)" + p)

def _ecma_pattern_keyword(validator, pattern, instance, schema):
    """The `pattern` keyword with ECMA-262 semantics (_ecma_re); the message names the schema's own pattern."""
    if validator.is_type(instance, "string") and not _ecma_re(pattern).search(instance):
        yield __import__("jsonschema").ValidationError(f"{instance!r} does not match {pattern!r}")

@functools.lru_cache(maxsize=1)
def _draft7():
    import jsonschema
    return jsonschema.validators.extend(jsonschema.Draft7Validator, {"pattern": _ecma_pattern_keyword})

_CURIE_FC = None
def _get_fc():
    global _CURIE_FC
    if _CURIE_FC is None:
        import jsonschema
        fc = jsonschema.FormatChecker()
        # The built-in "curie" checker uses the strict W3C CURIE spec and rejects valid mzPeak
        # CV terms like "MS:1000514" (numeric local part). Replace it with the permissive
        # namespace:local check that matches the spec's own pattern constraint.
        fc.checkers.pop("curie", None)
        @fc.checks("curie", raises=ValueError)
        def _(v):
            if isinstance(v, str) and not re.fullmatch(r"\S+:\S+", v):
                raise ValueError(v)
            return True
        fc.checkers.pop("date-time", None)
        @fc.checks("date-time", raises=ValueError)
        def _(v):                                   # ms_run.md: RFC 3339, and the UTC offset MUST be there
            if isinstance(v, str):
                if not _RFC3339.match(v):
                    raise ValueError(v)
                import datetime                     # a day the month has (RFC 3339 date-mday; 2026-02-30 is none)
                datetime.date(int(v[:4]) or 2000, int(v[5:7]), int(v[8:10]))   # year 0000 is a leap year too
            return True
        _CURIE_FC = fc
    return _CURIE_FC

_RFC3339 = re.compile(r"(?a)^\d{4}-(0[1-9]|1[0-2])-(0[1-9]|[12]\d|3[01])[Tt ]([01]\d|2[0-3]):[0-5]\d:([0-5]\d|60)(\.\d+)?"
                      r"([Zz]|[+-]([01]\d|2[0-3]):[0-5]\d)\Z")

try:
    import referencing as _ref, referencing.jsonschema as _rjsc
    def _schema_validator(schema, store):
        resources = [(u, _rjsc.DRAFT7.create_resource(s)) for u, s in store.items()]
        return _draft7()(
            schema, registry=_ref.Registry().with_resources(resources),
            format_checker=_get_fc())
except ImportError:                                             # jsonschema < 4.18
    def _schema_validator(schema, store):
        import jsonschema
        return _draft7()(
            schema, resolver=jsonschema.RefResolver("", schema, store=store),
            format_checker=_get_fc())

CATALOG_VERSION = "1.23"
PROFILES_ROOT = Path(__file__).parent / "profiles"
MAX_PER_RULE = 25                       # cap distinct findings per rule, then summarise the remainder
_SUMMARY_RULE = {"id": "archive_summary", "primitive": "archive_summary", "recovery": "none"}
BATCH_SIZE = 1 << 17                    # 131072 rows/batch for streaming reads; ~1 MB per scalar column per batch
LIST_BATCH = 1 << 12                    # rows/batch when list columns are read: a chunk row holds many values

# ------------------------------------------------ ZIP central directory (local and remote)
def _extra_ids(extra):
    """Header ids of the fields of a ZIP extra block."""
    ids, p = set(), 0
    while p + 4 <= len(extra):
        i, n = struct.unpack_from("<HH", extra, p)
        ids.add(i); p += 4 + n
    return ids

def _central_directory(read, size):
    """Parse a ZIP's central directory with `read(start, stop)` (bytes [start, stop) of the archive):
    one model for a local file and a remote one, every entry in order (two entries of one name are
    both kept). Returns (entries, cd_start); each entry has filename (UTF-8 where the bytes are UTF-8,
    else CP437), not_utf8, flag_bits, compress_type, compress_size, file_size, header_offset (actual
    position), name_len, cd (position of the entry's record), version (version needed to extract), CRC
    and unstored (a size or offset field says ZIP64, 0xFFFFFFFF, but no ZIP64 extra field holds the
    value). Data prepended to the ZIP is allowed for, as zipfile does. A ZIP without ZIP64 records whose
    central directory lies 4 GiB or more past its 32-bit offset was written with offsets wrapped at
    4 GiB: each entry's local header is then looked for at its offset plus a multiple of 4 GiB (the
    member that wrapped them is zip_flags' finding). Raises zipfile.BadZipFile when there is no
    readable central directory."""
    import types
    tail_start = max(0, size - 65558)
    tail = read(tail_start, size)
    i = tail.rfind(b"PK\x05\x06")                  # the last end record; trailing padding is tolerated
    while i >= 0 and (len(tail) - i < 22 or i + 22 + struct.unpack_from("<H", tail, i + 20)[0] > len(tail)):
        i = tail.rfind(b"PK\x05\x06", 0, i)
    if i < 0:
        raise zipfile.BadZipFile("no ZIP end of central directory record")
    cd_size, cd_off = struct.unpack_from("<II", tail, i + 12)
    end, wrap = tail_start + i, None
    if end >= 76 and read(end - 20, end - 16) == b"PK\x06\x07":   # ZIP64 locator, record just before it
        rec = read(end - 76, end - 20)
        if rec[:4] == b"PK\x06\x06":
            cd_size, cd_off = struct.unpack_from("<QQ", rec, 40)
            end -= 76
            wrap = 0
    concat = end - cd_size - cd_off                # bytes in front of the ZIP (self-extractor, junk)
    if concat < 0 or cd_off + concat < 0:
        raise zipfile.BadZipFile("the central directory lies outside the file")
    wrap = concat >> 32 if wrap is None else 0     # no ZIP64 record: offsets wrapped this many times at 4 GiB
    cd, entries, pos, wj = read(cd_off + concat, end), [], 0, 0
    while pos + 46 <= len(cd) and cd[pos:pos + 4] == b"PK\x01\x02":
        flags, method = struct.unpack_from("<HH", cd, pos + 8)
        crc, comp, uncomp, n, m, k = struct.unpack_from("<IIIHHH", cd, pos + 16)
        off = struct.unpack_from("<I", cd, pos + 42)[0]
        raw, extra = cd[pos + 46:pos + 46 + n], cd[pos + 46 + n:pos + 46 + n + m]
        want = [f for f, v in (("uncomp", uncomp), ("comp", comp), ("off", off)) if v == 0xFFFFFFFF]
        vals, p = {}, 0                            # ZIP64 extra (0x0001): the 8-byte values, in this order
        while p + 4 <= len(extra):
            eid, esz = struct.unpack_from("<HH", extra, p)
            if eid == 0x0001:
                for j, f in enumerate(want[:esz // 8]):
                    vals[f] = struct.unpack_from("<Q", extra, p + 4 + 8 * j)[0]
                break
            p += 4 + esz
        try:
            name, bad = raw.decode("utf-8"), False
        except UnicodeDecodeError:
            name, bad = raw.decode("cp437"), True
        hdr = vals.get("off", off) + concat
        if wrap:                                   # entries mostly in file order: the wrap count of the last first
            lo = vals.get("off", off) + (concat & 0xFFFFFFFF)
            w = next((w for w in (*range(wj, wrap + 1), *range(wj)) if _local_header_names(read, lo + (w << 32), raw)), None)
            if w is not None:
                wj, hdr = w, lo + (w << 32)
        entries.append(types.SimpleNamespace(
            filename=name, not_utf8=bad, flag_bits=flags, compress_type=method, name_len=n,
            file_size=vals.get("uncomp", uncomp), compress_size=vals.get("comp", comp), version=cd[pos + 6], CRC=crc,
            header_offset=hdr, cd=cd_off + concat + pos, unstored=len(vals) < len(want)))
        pos += 46 + n + m + k
    return entries, cd_off + concat

def _local_header_names(read, at, raw):
    """Is there a local file header at `at` that names `raw` (the entry's name bytes)?"""
    hdr = read(at, at + 30 + len(raw))
    return len(hdr) == 30 + len(raw) and hdr[:4] == b"PK\x03\x04" and hdr[30:] == raw

class _MaskedFile(io.FileIO):
    """A local ZIP file read with some bytes replaced, {position: byte}, where zipfile refuses a whole
    archive for one entry: bit 11 (names in UTF-8) cleared where a name flagged UTF-8 is not UTF-8 (read
    in CP437, zip_flags reports it), and a 'version needed to extract' above 6.3, which zipfile rejects
    although the specification says nothing about it, read as 6.3 (as the remote reader does)."""
    def __init__(self, path, spots):
        super().__init__(path, "rb")
        self._fix, self._spots = spots, sorted(spots)
    def read(self, n=-1):
        at = self.tell()
        data = super().read(n)
        lo, hi = bisect.bisect_left(self._spots, at), bisect.bisect_left(self._spots, at + len(data))
        if lo == hi:
            return data
        b = bytearray(data)
        for s in self._spots[lo:hi]:
            b[s - at] = self._fix[s]
        return bytes(b)

# ------------------------------------------------ remote streaming (S3 + HTTPS)
class RemoteError(Exception):
    """The remote host failed after retries, or cannot serve byte ranges: an engine failure (exit 2),
    never a finding about the archive."""

class _Http:
    """Byte ranges of one URL through HTTP Range requests (stdlib urllib; S3 presigned URLs too).
    Connection errors, timeouts, HTTP 429 and 5xx are retried with backoff; when they persist, or when
    the server ignores Range requests (answers 200 with the whole resource), a RemoteError is raised and
    kept in `failure`, which run() re-raises at the next rule boundary however a reader on the way
    (pyarrow, a rule's own except clause) handled it."""
    TRIES, PAUSE = 4, 0.5

    def __init__(self, url):
        self.url, self.failure = url, None

    def _fail(self, why):
        self.failure = RemoteError(f"{self.url}: {why} — the archive was not validated")
        return self.failure

    def _request(self, rng):
        """(status, Content-Range header, body) of one ranged GET, retried while the failure is transient."""
        import http.client, time, urllib.error, urllib.request
        req = urllib.request.Request(self.url, headers={"Range": f"bytes={rng}", "User-Agent": "mzpeak-validator"})
        why = None
        for attempt in range(self.TRIES):
            if attempt:
                time.sleep(self.PAUSE * 2 ** (attempt - 1))
            try:
                with urllib.request.urlopen(req, timeout=60) as resp:
                    if resp.status != 206:
                        raise self._fail(f"the server answered HTTP {resp.status} to a Range request — it does not "
                                         f"serve byte ranges; download the archive and validate it locally")
                    return 206, resp.headers.get("Content-Range", ""), resp.read()
            except urllib.error.HTTPError as e:
                if e.code == 416:
                    return 416, e.headers.get("Content-Range", ""), b""
                why = f"HTTP {e.code} {e.reason}"
                if e.code != 429 and e.code < 500:
                    break                         # 403, 404, …: not transient
            except (OSError, http.client.HTTPException) as e:   # connection refused / reset, timeout, short body
                why = f"{type(e).__name__}: {e}"
        raise self._fail(f"{why} (bytes {rng}; {attempt + 1} attempt(s))")

    def size(self):
        """Length of the resource, from the Content-Range of a one-byte request."""
        status, cr, _ = self._request("0-0")
        m = re.search(r"/([0-9]+)\s*$", cr)
        if not m:
            raise self._fail(f"no resource length in the Content-Range {cr!r} of a Range request")
        return int(m.group(1))

    def get(self, start, stop):
        """Bytes [start, stop) of the resource; fewer where it ends, b"" past its end."""
        if stop <= start:
            return b""
        status, cr, data = self._request(f"{start}-{stop - 1}")
        if status == 206 and not cr.replace(" ", "").startswith(f"bytes{start}-"):
            raise self._fail(f"the server answered bytes {start}-{stop - 1} with Content-Range {cr!r}")
        return data[:stop - start]

def _join_url(url, name):
    """<url>/<name>: the path of `url` with its trailing slashes dropped, query and fragment kept."""
    import urllib.parse
    p = urllib.parse.urlsplit(url)
    return urllib.parse.urlunsplit(p._replace(path=p.path.rstrip("/") + "/" + name))

def _url_exists(url):
    """Does a ranged GET of `url` answer with content (200, 206, or 416 for an empty resource)?"""
    import http.client, urllib.error, urllib.request
    req = urllib.request.Request(url, headers={"Range": "bytes=0-0", "User-Agent": "mzpeak-validator"})
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            return resp.status in (200, 206)
    except urllib.error.HTTPError as e:
        return e.code == 416
    except (OSError, ValueError, http.client.HTTPException):
        return False

class _RangeFile:
    """Seekable file-like view of a STORED ZIP member, backed by HTTP range requests.
    Works for HTTPS URLs and S3 presigned URLs — the full member is never buffered.
    pyarrow's ParquetFile requires read/seek/tell/closed; each read() issues one
    targeted Range GET so memory is O(read_size), not O(file_size)."""
    def __init__(self, http, data_offset, data_size):
        self._http = http
        self._start, self._size = data_offset, data_size
        # ponytail: thread-local pos lets pyarrow's C++ thread pool issue parallel row-group GETs
        # without seek/read races; each thread maintains its own cursor independently.
        self._tls = threading.local()

    @property
    def _pos(self):
        try: return self._tls.pos
        except AttributeError: self._tls.pos = 0; return 0

    @_pos.setter
    def _pos(self, v): self._tls.pos = v

    def read(self, n=-1):
        if n < 0: n = self._size - self._pos
        if n <= 0 or self._pos >= self._size: return b""
        end = min(self._pos + n, self._size)
        data = self._http.get(self._start + self._pos, self._start + end)
        self._pos += len(data)
        return data

    def seek(self, pos, whence=0):
        if whence == 0: self._pos = pos
        elif whence == 1: self._pos += pos
        elif whence == 2: self._pos = self._size + pos
        self._pos = max(0, min(self._pos, self._size))
        return self._pos

    def tell(self): return self._pos
    def readable(self): return True
    def seekable(self): return True
    def writable(self): return False
    # pyarrow C++ checks obj.closed via PyObject_GetAttrString; if absent it returns True
    # and raises "I/O operation on closed file" before reading a single byte.
    @property
    def closed(self): return False
    def close(self): pass

_SEEK_LOCK = threading.Lock()

def _pread(fd, n, off):
    """Up to n bytes of the open file descriptor fd from offset off. Positional reads keep memory
    O(read): the bytes land in a buffer that is freed after use, not in mapped pages that stay
    resident (an mmap of a 5 GB archive grew the process by the archive's size). A locked
    seek + read where the platform has no os.pread (Windows)."""
    if hasattr(os, "pread"):
        return os.pread(fd, n, off)
    with _SEEK_LOCK:
        os.lseek(fd, off, 0)
        return os.read(fd, n)

class _LocalZipMemberFile:
    """Seekable view of a STORED ZIP member, read with positional reads from the raw ZIP file.
    pyarrow reads the Parquet footer (last few KB) via seek/read without loading the full
    member, and each column chunk with one read when a rule scans it; nothing is extracted.
    Thread-local _pos lets pyarrow's C++ thread pool issue parallel row-group reads safely."""
    def __init__(self, fd, start, size):
        self._fd, self._start, self._size = fd, start, size
        self._tls = threading.local()

    @property
    def _pos(self):
        try: return self._tls.pos
        except AttributeError: self._tls.pos = 0; return 0

    @_pos.setter
    def _pos(self, v): self._tls.pos = v

    def read(self, n=-1):
        if n < 0: n = self._size - self._pos
        n = min(n, self._size - self._pos)
        parts = []
        while n > 0:                              # in pieces of at most 1 GB (pread caps a single call at 2 GB)
            b = _pread(self._fd, min(n, 1 << 30), self._start + self._pos)
            if not b:
                break
            parts.append(b); self._pos += len(b); n -= len(b)
        return parts[0] if len(parts) == 1 else b"".join(parts)

    def seek(self, pos, whence=0):
        if whence == 0: self._pos = pos
        elif whence == 1: self._pos += pos
        elif whence == 2: self._pos = self._size + pos
        self._pos = max(0, min(self._pos, self._size))
        return self._pos

    def tell(self): return self._pos
    def readable(self): return True
    def seekable(self): return True
    def writable(self): return False
    @property
    def closed(self): return False
    def close(self): pass

# ------------------------------------------------------------------------ archive
# Rules address tables by a logical name; the archive names its members freely, so the logical name
# is resolved through the index: files[] entry with this (entity_type, data_kind) -> member name
# (conformance.md: all members are discovered through mzpeak_index.json, never by file name).
ENTITY_TABLE = {"spectrum": "spectra", "chromatogram": "chromatograms", "wavelength_spectrum": "wavelength_spectra"}
KIND_SUFFIX = {"metadata": "_metadata", "scans": "_metadata_scans", "precursors": "_metadata_precursors",
               "selected_ions": "_metadata_selected_ions", "products": "_metadata_products",
               "data_arrays": "_data", "peaks": "_peaks"}
SIGNAL_KINDS = ("data_arrays", "peaks")
_LOGICAL_TABLES = {e + k for e in ENTITY_TABLE.values() for k in KIND_SUFFIX.values()} | {"provenance_signature"}
# data kinds of which an entity_type has at most one member (data-kinds.md); other, proprietary and
# every unrecognised kind are unlimited
SINGLE_KINDS = set(KIND_SUFFIX) | {"signature", "sdrf"}

class Member(str):
    """A member name as files[] gives it. Archive accessors take a logical table name or a member name;
    a Member is never resolved as a logical name, so a member called like another table's logical name
    (`spectra_data` holding the chromatograms) is read as itself (conformance.md: readers MUST NOT
    depend on member names other than mzpeak_index.json)."""

def logical_table(fe):
    """Logical table name of a files[] entry ('spectra_data'), None when it is not a table this
    specification defines (other / proprietary / unrecognised values, which a reader ignores)."""
    if not isinstance(fe, dict): return None
    et, dk = fe.get("entity_type"), fe.get("data_kind")
    if not (isinstance(et, str) and isinstance(dk, str)): return None
    if (et, dk) == ("provenance", "signature"):
        return "provenance_signature"
    return ENTITY_TABLE[et] + KIND_SUFFIX[dk] if et in ENTITY_TABLE and dk in KIND_SUFFIX else None

def _duplicate_columns(fields, prefix=""):
    """Dotted names that occur more than once among the columns of one level (metadata-tables.md:
    Parquet columns MUST be uniquely named). Such a table cannot be addressed by column name."""
    seen, dup = set(), []
    for fld in fields:
        if fld.name in seen:
            dup.append(prefix + fld.name)
        seen.add(fld.name)
        typ = fld.type
        while hasattr(typ, "value_type") and not pa.types.is_dictionary(typ):
            typ = typ.value_type
        if pa.types.is_struct(typ):
            dup += _duplicate_columns(typ, prefix + fld.name + ".")
    return dup

def _open_zip(path):
    """(ZipFile, central directory entries, central directory start) of a local ZIP. Member names are
    read as UTF-8 entry by entry (container.md: names MUST be stored as UTF-8), also where the writer
    left the language-encoding flag unset; a name that is not UTF-8 stays in CP437 and is zip_flags'
    finding — also one flagged UTF-8, which zipfile itself refuses (the flag is masked, _MaskedFile).
    Entries whose offsets wrapped at 4 GiB are read where _central_directory found them."""
    with open(path, "rb") as fh:
        def read(a, b):
            fh.seek(a); return fh.read(max(0, b - a))
        try:
            entries, cd_start = _central_directory(read, os.fstat(fh.fileno()).st_size)
        except struct.error as e:
            raise zipfile.BadZipFile(f"truncated ZIP records ({e})")
        spots = {p: (read(p, p + 1) or b"\0")[0] & 0xF7 for e in entries if e.flag_bits & 0x800 and e.not_utf8
                 for p in (e.cd + 9, e.header_offset + 7)}
        spots.update({e.cd + 6: 63 for e in entries if e.version > 63})
    fh = _MaskedFile(path, spots) if spots else path
    try:
        z = zipfile.ZipFile(fh)
    except BaseException:
        if spots: fh.close()
        raise
    moved = [(zi, e) for zi, e in zip(z.filelist, entries) if e.header_offset != zi.header_offset
             and (e.header_offset - zi.header_offset) % (1 << 32) == 0] if len(z.filelist) == len(entries) else []
    if moved:                                     # offsets wrapped at 4 GiB (zip_flags' finding): zipfile's are wrong
        for zi, e in moved:
            zi.header_offset = e.header_offset
        end = z.start_dir                         # zipfile's overlap guard, recomputed as zipfile computes it
        for zi in sorted(z.filelist, key=lambda zi: -zi.header_offset):
            zi._end_offset, end = end, zi.header_offset
    if spots:
        z._filePassed = 0                         # z.close() closes the masked file too
    for zi in z.filelist:                         # unflagged names: zipfile read CP437; UTF-8 where they are
        if zi.flag_bits & 0x800 or zi.filename.isascii():
            continue
        try:
            name = zi.filename.encode("cp437").decode("utf-8")
        except UnicodeError:
            continue                              # not UTF-8: zip_flags reports it
        z.NameToInfo.pop(zi.filename, None); zi.filename = name; z.NameToInfo[name] = zi
    return z, entries, cd_start

def _logical_leaves(fields, prefix=""):
    """Dotted paths of the leaf columns under Arrow fields, in Parquet leaf order, with list levels
    left out as column_mapping paths leave them ('parameters.accession' for the Parquet leaf
    parameters.list.element.accession, however a writer names its list levels); a map's leaves are
    <name>.key and <name>.value."""
    for f in fields:
        typ = f.type
        while arrow_logical(str(typ)) == "list" and hasattr(typ, "value_type"):
            typ = typ.value_type
        if pa.types.is_struct(typ):
            yield from _logical_leaves(typ, prefix + f.name + ".")
        elif pa.types.is_map(typ):
            yield from _logical_leaves([pa.field("key", typ.key_type), pa.field("value", typ.item_type)], prefix + f.name + ".")
        else:
            yield prefix + f.name

def _leaf_path(pf, dotted):
    """The Parquet path of the one leaf column a dotted path without list levels names
    ('parameters.accession' -> 'parameters.list.element.accession'); None when it names none or
    several, or the Arrow schema does not map one to one onto the Parquet leaves."""
    logical = list(_logical_leaves(pf.schema_arrow))
    if len(logical) != len(pf.schema):
        return None
    hits = [i for i, p in enumerate(logical) if p == dotted]
    return pf.schema.column(hits[0]).path if len(hits) == 1 else None

class EncryptedColumn(Exception):
    """A rule asked for a column that is encrypted (Parquet modular encryption): not readable without its key."""

class DamagedMember(OSError):
    """pyarrow could not decode a member's pages (ArrowInvalid): damaged data, reported as such by run()."""

class _ParquetFile(pq.ParquetFile):
    """pq.ParquetFile whose data reads turn pyarrow's ArrowInvalid (damaged pages, a row split across pages it
    cannot reassemble) into DamagedMember. Only the reads: ArrowInvalid from a rule's own compute stays
    what it is."""
    def iter_batches(self, *a, **k):
        return self._decoded(super().iter_batches(*a, **k))   # a bad argument raises here, as it is

    @staticmethod
    def _decoded(batches):
        try:
            yield from batches
        except pa.ArrowInvalid as e:
            raise DamagedMember(str(e)) from e

    def read_row_group(self, *a, **k):
        try:
            return super().read_row_group(*a, **k)
        except pa.ArrowInvalid as e:
            raise DamagedMember(str(e)) from e

def _encrypted_leaves(footer, row_groups, columns):
    """Indices of the leaf columns whose column chunks carry crypto metadata in any row group of a
    Parquet footer (Thrift compact protocol: FileMetaData.row_groups[*].columns[i], fields 8
    crypto_metadata / 9 encrypted_column_metadata). pyarrow aborts the whole process when asked for
    the metadata of an encrypted column chunk, so this must be known without asking it.
    `row_groups` / `columns` are the counts pyarrow read from the same footer: a footer that parses to
    other counts, repeats a list or holds a type this reader does not know is read differently here
    than by pyarrow, and ValueError says so (IndexError / RecursionError for a truncated or too deeply
    nested one) — the caller then asks pyarrow for no column chunk metadata at all."""
    pos = 0
    def varint():
        nonlocal pos
        v = shift = 0
        while True:
            b = footer[pos]; pos += 1
            v |= (b & 0x7F) << shift; shift += 7
            if not b & 0x80:
                return v
    def list_header():
        nonlocal pos
        b = footer[pos]; pos += 1
        return (b & 0x0F), (varint() if b >> 4 == 15 else b >> 4)
    def fields():
        """(field id, type) of each field of the struct at pos; the caller consumes the value."""
        nonlocal pos
        fid = 0
        while True:
            b = footer[pos]; pos += 1
            if b == 0:
                return
            fid = fid + (b >> 4) if b >> 4 else (lambda z: (z >> 1) ^ -(z & 1))(varint())
            yield fid, b & 0x0F
    def skip(t, in_list=False):
        nonlocal pos
        if t in (1, 2): pos += in_list                 # bool: in the field header, or one byte in a list
        elif t == 3: pos += 1
        elif t in (4, 5, 6): varint()
        elif t == 7: pos += 8
        elif t == 8:
            n = varint(); pos += n                      # not `pos += varint()`: varint moves pos itself
        elif t in (9, 10):
            et, n = list_header()
            for _ in range(n): skip(et, True)
        elif t == 11:
            n = varint()
            if n:
                kv = footer[pos]; pos += 1
                for _ in range(n): skip(kv >> 4, True); skip(kv & 0x0F, True)
        elif t == 12:
            for _, ft in fields(): skip(ft)
        else:
            raise ValueError(f"thrift type {t}")
    def structs(what):
        """The element count of a list of structs at pos."""
        et, n = list_header()
        if n and et != 12:
            raise ValueError(f"{what} is a list of thrift type {et}, not of structs")
        return n
    found, groups, seen = set(), 0, False
    for fid, ft in fields():                           # FileMetaData
        if fid != 4:
            skip(ft); continue
        if ft != 9 or seen:                            # row_groups: one list (a second one would replace the first)
            raise ValueError("row_groups is not one list")
        seen = True
        for _ in range(structs("row_groups")):
            groups += 1; cols = None
            for gid, gt in fields():                   # RowGroup, its fields in any order
                if gid != 1:
                    skip(gt); continue
                if gt != 9 or cols is not None:
                    raise ValueError(f"row group {groups - 1}: columns is not one list")
                cols = structs("columns")
                for i in range(cols):
                    for cid, ct in fields():           # ColumnChunk
                        if cid in (8, 9): found.add(i)
                        skip(ct)
            if cols != columns:
                raise ValueError(f"row group {groups - 1} holds {cols} column chunks, pyarrow reads {columns}")
    if groups != row_groups:
        raise ValueError(f"{groups} row groups, pyarrow reads {row_groups}")
    return found

class Archive:
    """An mzPeak archive (zip or directory) exposing files, parquet schemas and columns."""
    def __init__(self, path):
        self.path = Path(str(path))
        self._is_remote = False          # True only for HTTP/S3 mode
        self._zip = None                 # ZipFile kept open for lazy local-ZIP member access
        self._zip_fd = None              # raw file descriptor of the ZIP: positional reads for _LocalZipMemberFile
        self._inflated = {}              # compressed (non-conformant) member -> its inflated temp file
        self.root = None                 # None = no extracted root (remote OR local-ZIP mode)
        self._pf, self._col, self._tables, self._unreadable, self._encrypted = {}, {}, {}, set(), {}
        self._chunks, self._curies, self._memo, self._footer_unread, self._enc_logical = {}, {}, {}, {}, {}
        self.index, self._index_error, self._index_utf8_error, self._raw_error = None, None, False, None
        self._index_bom = False          # the index begins with a UTF-8 byte order mark (parsed without it)
        self._cd, self._cd_start, self._http = None, None, None   # ZIP central directory (local or remote); remote host
        self._lock = threading.Lock()    # guards cache write-backs only; I/O runs outside
        # Remote streaming mode: no local extraction; range requests per member.
        # s3:// → convert to presigned HTTPS URL via boto3, then same path as http(s)://.
        uri = str(path)
        if uri.startswith("s3://"):
            try:
                import boto3
            except ImportError as exc:
                raise ImportError(f"s3:// URLs require boto3 (pip install 'mzpeak-validator[s3]'): {exc}")
            bucket, _, key = uri[5:].partition("/")
            # Presigned URL valid for 12 h — outlasts any realistic validation run.
            sign = lambda k: boto3.client("s3").generate_presigned_url(
                "get_object", Params={"Bucket": bucket, "Key": k}, ExpiresIn=43200)
            self._init_remote(sign(key), probe=sign(key.rstrip("/") + "/mzpeak_index.json"))
            return
        if uri.startswith(("http://", "https://")):
            self._init_remote(uri)
            return
        try:
            if self.path.is_dir():
                self.root = self.path    # directory mode: members read directly from filesystem
            else:
                # Local ZIP mode: bomb check, then positional reads of the raw file for lazy member
                # access. Stored members are never extracted; _LocalZipMemberFile serves Parquet reads
                # straight from the archive, so only the bytes a rule reads are read (the footer under
                # --quick) and memory stays O(read), not O(archive) as with a memory map.
                # Trade-off: CRC verification is bypassed for Parquet members (member_checksum
                # rehashes them; pyarrow catches structural corruption; truncation raises on the footer).
                try:
                    self._zip, self._cd, self._cd_start = _open_zip(self.path)
                except (zipfile.BadZipFile, ValueError, EOFError, NotImplementedError, OverflowError, struct.error) as e:
                    # empty, truncated, a TAR, a ZIP feature zipfile refuses, …: a finding
                    self._load_index(None, f"{self.path.name} is not a readable ZIP archive ({type(e).__name__}: "
                                           f"{str(e)[:160]}) — an mzPeak archive is a ZIP file or a directory")
                    return
                if self._bomb():
                    return
                self._zip_fd = os.open(self.path, os.O_RDONLY | getattr(os, "O_BINARY", 0))
            # Read the index immediately — it is always tiny and needed for every rule.
            self._load_index(self._read_raw_member("mzpeak_index.json"))
        except BaseException:
            self.cleanup()
            raise

    def _bomb(self):
        """mzPeak MUST store members uncompressed (ratio ~1): a large, highly inflating ZIP is a zip bomb,
        not a conformant file. It is not opened; the refusal is index_files_present's finding."""
        comp = sum(e.compress_size for e in self._cd)
        uncomp = sum(e.file_size for e in self._cd)
        if uncomp > 100_000_000 and comp and uncomp / comp > 50:
            if self._zip is not None:
                self._zip.close()
            self._zip, self._remote_members, self._remote_names = None, {}, []
            self._load_index(None, f"refusing to open: {uncomp} bytes uncompressed vs {comp} compressed "
                                   f"({uncomp / comp:.0f}x) — mzPeak members MUST be stored uncompressed")
            return True
        return False

    def _load_index(self, raw, error=None):
        """Parse mzpeak_index.json. A member that is absent, unreadable, not UTF-8, not JSON or not a JSON
        object leaves index None with the reason in _index_error: index_files_present reports it as a
        finding, the run does not fail on it."""
        if raw is None:
            below = [] if error or self._raw_error else [n for n in self.members() if n.endswith("/mzpeak_index.json")]
            self._index_error = error or self._raw_error or "mzpeak_index.json is missing" + (
                f" at the root of the archive ({below[0]} is below it) — a conformant archive MUST contain "
                f"mzpeak_index.json at its root" if below else "")
        else:
            if raw.startswith(b"\xef\xbb\xbf"):     # index_files_present's finding; the rest is validated all the same
                self._index_bom, raw = True, raw[3:]
            try:
                text = raw.decode("utf-8")
            except UnicodeDecodeError:
                self._index_utf8_error = True
                text = raw.decode("utf-8", errors="replace")
            try:
                self.index = json.loads(text, parse_constant=lambda c: (_ for _ in ()).throw(ValueError(f"{c} is not JSON")))
                if not isinstance(self.index, dict):
                    self.index, self._index_error = None, f"mzpeak_index.json is a JSON {type(self.index).__name__}, not an object"
            except (ValueError, RecursionError) as e:
                self._index_error = f"mzpeak_index.json is not valid JSON ({str(e)[:200] or 'nested too deeply'})"
        self._map_tables()

    def _map_tables(self):
        """logical table name -> member name, from the index (first entry of a pair wins; a second
        one is index_files_present's finding)."""
        self._tables = {}
        files = self.index.get("files") if isinstance(self.index, dict) else None
        for fe in files if isinstance(files, list) else []:
            t = logical_table(fe)
            if t and isinstance(fe.get("name"), str):
                self._tables.setdefault(t, fe["name"])

    def members(self):
        """Names of every member of the archive (directory entries excluded; a name a ZIP holds twice
        is listed twice); none for a file that is not a readable ZIP."""
        if self._is_remote:
            return [n for n in self._remote_names if not n.endswith("/")]
        if self._zip is not None:
            return [n for n in self._zip.namelist() if not n.endswith("/")]
        if self.root is None:
            return []
        return sorted(p.relative_to(self.root).as_posix() for p in self.root.rglob("*") if p.is_file())

    def zip_unreadable(self, name):
        """Why the ZIP entry `name` cannot be read at all — ZIP encryption (zip_flags' finding) or, remotely,
        a compression method other than stored / deflate (members_stored'); None otherwise."""
        try:
            e = self._remote_members[name] if self._is_remote else self._zip.getinfo(name) if self._zip else None
        except KeyError:
            e = None
        if e is None:
            return None
        if e.flag_bits & 0x1 or e.compress_type == 99:
            return "the member is encrypted with ZIP encryption"
        if self._is_remote and e.compress_type not in (zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED):
            return f"the member uses ZIP compression method {e.compress_type}"
        return None

    def _raw(self, start, stop):
        """Bytes [start, stop) of the ZIP file itself, headers included."""
        if self._http is not None:
            return self._http.get(start, stop)
        with open(self.path, "rb") as fh:
            fh.seek(start)
            return fh.read(max(0, stop - start))

    def _in_zip(self, name):
        """Is `name` a member of the local ZIP? A dict lookup: namelist() builds a list per call, which
        made every lookup O(members) and a run over 20,000 members quadratic."""
        return isinstance(name, str) and name in self._zip.NameToInfo

    def _read_raw_member(self, name):
        """Raw bytes of a member, read in __init__ before the mode branches exist (the index); None when
        it is absent or cannot be read, with the reason in _raw_error."""
        try:
            if self._zip is not None:
                if not self._in_zip(name):
                    return None
                if self.zip_unreadable(name):          # ZIP encryption (container.md: MUST NOT be used)
                    self._raw_error = f"{name} is encrypted with ZIP encryption, which MUST NOT be used"
                    return None
                return self.read_member(name)            # inflated no further than its declared size
            if self.root is not None:
                p = self.root / name
                if p.exists() and not p.is_file():
                    self._raw_error = f"{name} is not a file"
                    return None
                return p.read_bytes() if p.is_file() else None
        except (zipfile.BadZipFile, NotImplementedError, RuntimeError, ValueError, EOFError, OSError, zlib.error) as e:
            self._raw_error = f"{name} cannot be read — a damaged archive? ({type(e).__name__}: {str(e)[:160]})"
        return None

    def _init_remote(self, url, probe=None):
        """Set up remote streaming mode (HTTPS or S3 presigned URL): enumerate the ZIP central
        directory via HTTP range requests, read mzpeak_index.json into memory; Parquet members
        are accessed via _RangeFile without downloading the full archive. A resource that is not a
        ZIP is a finding, as locally — unless `probe` (default <url>/mzpeak_index.json) answers: then it
        is an unpacked prefix, which is not read (RemoteError); a host that fails is a RemoteError
        (engine failure)."""
        self._is_remote = True
        self._http = _Http(url)
        self._remote_offsets = {}    # fn -> absolute data offset, lazily filled (one 30-byte GET)
        self._remote_members, self._remote_names = {}, []
        self.root = None             # sentinel: remote mode has no local root
        try:
            self._cd, self._cd_start = _central_directory(self._http.get, self._http.size())
        except (zipfile.BadZipFile, struct.error) as e:
            # container.md:112-116: a URL that is no ZIP may be an unpacked prefix; probe <prefix>/mzpeak_index.json
            # ponytail: remote unpacked prefixes are not read — "not validated" (exit 2), never a verdict on them
            if _url_exists(probe or _join_url(url, "mzpeak_index.json")):
                raise RemoteError(f"{url} is an unpacked mzPeak prefix (its mzpeak_index.json answers); remote unpacked "
                                  f"archives are not supported — download the directory and validate it locally; "
                                  f"the archive was not validated")
            self._load_index(None, f"{url} is not a readable ZIP archive ({type(e).__name__}: {str(e)[:160]}), and "
                                   f"no mzpeak_index.json answers below it as an unpacked prefix")
            return
        self._remote_names = [e.filename for e in self._cd]
        self._remote_members = {e.filename: e for e in self._cd}   # a name held twice: the last entry, as zipfile
        if self._bomb():
            return
        name = "mzpeak_index.json"
        if name in self._remote_members and self.zip_unreadable(name):
            self._raw_error = f"{name} cannot be read: {self.zip_unreadable(name)} (see zip_member_flags / members_stored)"
        elif name in self._remote_members:
            try:
                self._load_index(self.read_member(name))
                return
            except (ValueError, zlib.error) as e:
                self._raw_error = f"{name} cannot be read ({type(e).__name__}: {str(e)[:160]})"
        self._load_index(None)

    def _remote_data_offset(self, fn, zi):
        """Absolute byte offset of member data (past the local file header). Cached per member —
        costs one 30-byte range request the first time a Parquet file is opened."""
        off = self._remote_offsets.get(fn)
        if off is not None:
            return off
        start = zi.header_offset
        raw = self._http.get(start, start + 30)
        if len(raw) < 30 or raw[:4] != b"PK\x03\x04":
            raise ValueError(f"no local file header for remote member {fn!r} at byte {start}")
        # Local file header: sig(4) ver(2) flags(2) method(2) time(2) date(2)
        #   crc32(4) comp_size(4) uncomp_size(4) fname_len(2) extra_len(2)
        fname_len, extra_len = struct.unpack_from("<HH", raw, 26)
        with self._lock:
            self._remote_offsets.setdefault(fn, start + 30 + fname_len + extra_len)
        return self._remote_offsets[fn]

    def cleanup(self):
        self._pf, self._col = {}, {}
        for obj in [self._zip, *self._inflated.values()]:
            if obj is not None:
                try: obj.close()
                except Exception: pass
        if self._zip_fd is not None:
            try: os.close(self._zip_fd)
            except OSError: pass
            self._zip_fd = None

    def _contained(self, rel):
        """Resolve an archive-relative path, refusing escapes (absolute, '..', symlink) — names come
        from the untrusted index, so a member must not be able to address files outside the archive."""
        if not rel:
            return None
        if self.root is None:       # remote or local-ZIP mode — trust membership check instead
            return None
        try:
            root = self.root.resolve()
            full = (self.root / rel).resolve()
            full.relative_to(root)
        except (ValueError, OSError):            # escapes the root, NUL byte, lone surrogate, …
            return None
        return full

    def _is_file(self, rel):
        if self._is_remote:         # remote mode
            return bool(rel) and rel in self._remote_members
        if self._zip is not None:   # local-ZIP mode
            return bool(rel) and self._in_zip(rel)
        full = self._contained(rel) # directory mode
        return full is not None and full.is_file()

    def _fname(self, name):
        """The member a rule's table name stands for: the logical name of a table ('spectra_data')
        resolves through the index to the spectrum/data_arrays member, whatever it is called; any
        other name is a member name already. Never guessed from file names (conformance.md). A Member is
        a member name even where it equals a logical name (a member may be called `chromatograms_data`)."""
        if isinstance(name, Member):
            return name
        if name in _LOGICAL_TABLES:
            return Member(self._tables.get(name, "\0" + name))   # not in the index: names no member
        return Member(name)

    def has_file(self, name):
        """Is `name` a present table that opens as Parquet? A member that is present but does not
        open is index_files_present's one finding; every other rule treats the table as absent."""
        fn = self._fname(name)
        if fn in self._unreadable or not self._is_file(fn) or self.zip_unreadable(fn):
            return False
        try:
            ok = not _duplicate_columns(self.pf(fn).schema_arrow)
        except Exception:
            ok = False
        if not ok:
            self._unreadable.add(fn)
        return ok

    def has_member(self, name):
        """Is `name` a present, archive-contained raw member (not parquet-resolved)?"""
        if self._is_remote:         return name in self._remote_members
        if self._zip is not None:   return self._in_zip(name)
        return self._is_file(name)

    def read_member(self, name, n=None):
        """Raw bytes of an archive-contained member (first `n` bytes if given)."""
        if self._is_remote:         # remote mode: stored members as they are, deflated ones inflated
            if name not in self._remote_members:
                raise ValueError(f"refusing to read member outside the archive: {name!r}")
            data = b"".join(self.iter_member(name))
            return data if n is None else data[:n]
        if self._zip is not None:   # local-ZIP mode
            if not self._in_zip(name):
                raise ValueError(f"refusing to read member outside the archive: {name!r}")
            with self._zip.open(name) as fh:     # the first n bytes only, not the whole member; read(size), not
                return fh.read(self._zip.getinfo(name).file_size if n is None else n)   # read(): that inflates up to 2 GB
        full = self._contained(name) # directory mode
        if full is None:
            raise ValueError(f"refusing to read member outside the archive: {name!r}")
        with open(full, "rb") as fh:
            return fh.read() if n is None else fh.read(n)

    def member_size(self, name):
        """Byte length of an archive-contained member (its data, excluding ZIP headers)."""
        if self._is_remote:         return self._remote_members[name].file_size
        if self._zip is not None:   return self._zip.getinfo(name).file_size
        return self._contained(name).stat().st_size

    def iter_member(self, name, block=8 << 20):
        """Stream a member's bytes in blocks, so a multi-GB member is hashed without holding it in RAM.
        Remotely as zipfile reads a local one: no further than the declared size (a deflated member that
        inflates beyond it is cut there, not inflated without bound) and checked against its CRC-32."""
        if not self.has_member(name):
            raise ValueError(f"refusing to read member outside the archive: {name!r}")
        if self._is_remote:
            zi, why = self._remote_members[name], self.zip_unreadable(name)
            if why:
                raise ValueError(f"{name}: {why}")
            fh = _RangeFile(self._http, self._remote_data_offset(name, zi), zi.compress_size)
            inflate = zlib.decompressobj(-15) if zi.compress_type == zipfile.ZIP_DEFLATED else None
            left, crc = zi.file_size, 0
            try:
                for raw in iter(lambda: fh.read(block), b""):
                    while raw and left > 0:
                        out = inflate.decompress(raw, min(left, block)) if inflate else raw[:left]
                        raw = inflate.unconsumed_tail if inflate else b""
                        if not out:
                            break
                        left -= len(out); crc = zlib.crc32(out, crc)
                        yield out
                    if left <= 0 or (inflate and inflate.eof):
                        break
            finally:
                fh.close()
            if crc != zi.CRC:
                raise ValueError(f"{name}: bad CRC-32 — a damaged ZIP member")
            return
        elif self._zip is not None:
            fh = self._zip.open(name)
        else:
            fh = open(self._contained(name), "rb")
        try:
            yield from iter(lambda: fh.read(block), b"")
        finally:
            fh.close()

    def _local_data_offset(self, fn):
        """Byte offset where a STORED member's data begins in the raw ZIP file (past the 30-byte
        local file header, its name and its extra field)."""
        zi = self._zip.getinfo(fn)
        hdr = _pread(self._zip_fd, 30, zi.header_offset)
        if len(hdr) < 30 or hdr[:4] != b"PK\x03\x04":       # the central directory points nowhere: damaged
            raise ValueError(f"no local file header for member {fn!r} at byte {zi.header_offset}")
        fname_len, extra_len = struct.unpack_from("<HH", hdr, 26)
        return zi.header_offset + 30 + fname_len + extra_len

    def _source(self, fn):
        """A member as something pq.ParquetFile opens: a path, or a seekable file object."""
        if self._is_remote:             # remote mode: range-request backed
            zi = self._remote_members[fn]
            if zi.compress_type != zipfile.ZIP_STORED:  # compressed member (non-conformant): in memory, as locally
                return io.BytesIO(self.read_member(fn))
            return _RangeFile(self._http, self._remote_data_offset(fn, zi), zi.file_size)
        if self._zip is not None:       # local-ZIP mode: positional reads, footer-lazy
            zi = self._zip.getinfo(fn)
            if zi.compress_type == zipfile.ZIP_STORED:
                return _LocalZipMemberFile(self._zip_fd, self._local_data_offset(fn), zi.file_size)
            # a compressed member (non-conformant, members_stored says so) is inflated once, in blocks,
            # into an unnamed temp file: its stored bytes are not Parquet, and RAM holds no copy of it
            tf = self._inflated.get(fn)
            if tf is None:
                tf = tempfile.TemporaryFile()
                with self._zip.open(fn) as src:
                    shutil.copyfileobj(src, tf, 8 << 20)
                tf.flush()                        # read back below with positional reads of its descriptor
                with self._lock:
                    kept = self._inflated.setdefault(fn, tf)
                if kept is not tf:
                    tf.close(); tf = kept
            return _LocalZipMemberFile(tf.fileno(), 0, zi.file_size)
        return self.root / fn           # directory mode: read from filesystem

    def pf(self, name):
        fn = self._fname(name)
        pf_ = self._pf.get(fn)          # fast path — no lock; CPython dict.get is GIL-safe
        if pf_ is not None:
            return pf_
        # Slow path: I/O runs outside the lock so concurrent prefetch threads go parallel.
        # Two threads may both create a ParquetFile for the same fn; setdefault keeps the first.
        # pre_buffer off: pyarrow's pre-buffer cache keeps every column chunk a scan has read until
        # the ParquetFile is dropped — a whole 5 GB signal table by the end of one scan.
        fresh = _ParquetFile(self._source(fn), pre_buffer=False)
        with self._lock:
            self._pf.setdefault(fn, fresh)
        return self._pf[fn]

    def _footer_bytes(self, fn):
        """The Thrift FileMetaData of a member's Parquet footer, read without pyarrow."""
        src = self._source(fn)
        fh = open(src, "rb") if isinstance(src, Path) else src
        try:
            size = fh.seek(0, 2)
            fh.seek(-8, 2)
            n = struct.unpack("<I", fh.read(4))[0]
            if n > size - 8:
                raise ValueError(f"footer length {n} exceeds the member")
            fh.seek(-8 - n, 2)
            return fh.read(n)
        finally:
            if isinstance(src, Path): fh.close()

    def encrypted(self, name):
        """Dotted Parquet paths of the encrypted leaf columns of a table (Parquet modular encryption
        with a plaintext footer, container.md); empty for an ordinary table. Their metadata and
        values cannot be read without the key and must not be asked of pyarrow (see _encrypted_leaves).
        A footer this reader cannot follow as pyarrow does is noted in _footer_unread: then chunks()
        asks pyarrow for no column chunk metadata of the table at all."""
        fn = self._fname(name)
        if fn not in self._encrypted:
            leaves = set()
            try:
                md, schema = self.pf(fn).metadata, self.pf(fn).schema
            except Exception:
                md = None               # not a readable Parquet footer: index_files_present's finding
            logical = set()
            if md is not None:
                try:
                    idx = _encrypted_leaves(self._footer_bytes(fn), md.num_row_groups, md.num_columns)
                    leaves = {schema.column(i).path for i in idx}
                    names = list(_logical_leaves(self.pf(fn).schema_arrow))
                    logical = {names[i] for i in idx} if len(names) == md.num_columns else \
                        {re.sub(r"\.list\.(element|item)", "", leaf) for leaf in leaves}
                except Exception as e:  # never guess "unencrypted": one wrong guess aborts the process
                    self._footer_unread[fn] = f"{type(e).__name__}: {str(e)[:120]}"
            self._encrypted[fn], self._enc_logical[fn] = leaves, logical
        return self._encrypted[fn]

    def _readable(self, name, cols):
        """Raise EncryptedColumn when one of the dotted columns `cols` of a table is, or holds, an encrypted leaf."""
        if not self.encrypted(name):
            return
        plain = self._enc_logical[self._fname(name)]
        for d in cols:
            if any(leaf == d or leaf.startswith(d + ".") or d.startswith(leaf + ".") for leaf in plain):
                raise EncryptedColumn(f"{self._fname(name)}: column {d} is encrypted")

    def chunks(self, name):
        """Column chunk metadata of every row group of a table, encrypted columns left out."""
        fn = self._fname(name)
        if fn not in self._chunks:
            md, enc = self.pf(fn).metadata, self.encrypted(fn)
            if fn in self._footer_unread:       # any of them could be encrypted: none is asked for
                # ponytail: the table's page index and statistics go unchecked; a Thrift reader that follows
                # every footer pyarrow reads would lift that
                self._chunks[fn] = []
                return []
            if enc:
                schema = self.pf(fn).schema
                keep = [c for c in range(md.num_columns) if schema.column(c).path not in enc]
            else:
                keep = range(md.num_columns)
            self._chunks[fn] = [md.row_group(r).column(c) for r in range(md.num_row_groups) for c in keep]
        return self._chunks[fn]

    def num_rows(self, name):
        return self.pf(name).metadata.num_rows

    def memo(self, key, compute):
        """compute() once per archive and key: a value derived from a data scan that several rules
        read (the points per entity of a chunked table cost a full decode of its list columns).
        ponytail: kept for the whole run, O(entities) per value (two int64 arrays: ~160 MB at 10^7 entities)."""
        if key not in self._memo:
            self._memo[key] = compute()
        return self._memo[key]

    def footer(self, name, key):
        v = (self.pf(name).metadata.metadata or {}).get(key.encode())
        return v.decode(errors="replace") if v is not None else None

    def fields(self, name):
        """Flat name -> arrow type string, walking two levels of struct."""
        out = {}
        for top in self.pf(name).schema_arrow:
            if pa.types.is_struct(top.type):
                for sub in top.type:
                    out[f"{top.name}.{sub.name}"] = str(sub.type)
            else:
                out[top.name] = str(top.type)
        for leaf in self.encrypted(name):               # unreadable without the key: absent for the rules
            for k in [k for k in out if leaf == k or leaf.startswith(k + ".")]:
                del out[k]
        return out

    def column(self, name, dotted):
        """Load a (<= 2-level) column as a flat pyarrow Array, cached per member and column until the
        rule that asked for it ends (run() drops the cache after each rule outside --medium). Only that
        column is read: one member of a struct alone, not its siblings (the signal lists beside it).
        Thread-safe: I/O runs outside the lock; two threads racing on the same column may
        both read it, but setdefault keeps exactly one copy and the duplicate is discarded."""
        key = (self._fname(name), dotted)
        result = self._col.get(key)
        if result is not None:
            return result
        self._readable(name, [dotted])
        top, _, sub = dotted.partition(".")
        # iter_batches, not read(): pyarrow 17's read() fails on a table with any encrypted column
        parts = [b.column(top) for b in self.pf(name).iter_batches(batch_size=BATCH_SIZE, columns=[dotted])]
        col = pa.concat_arrays(parts) if parts else pa.array([], self.pf(name).schema_arrow.field(top).type)
        col = _plain(col.field(sub) if sub else col)
        with self._lock:
            return self._col.setdefault(key, col)

    def iter_batches(self, name, *dotted_cols, batch_size=None):
        """Stream the requested columns as fixed-size row batches.
        Each yield is a tuple of pyarrow Arrays, one per requested dotted column.
        In --medium mode (ar._medium=True) the full columns are loaded via column() (cached),
        so multiple DATA_SCAN primitives targeting the same file pay the I/O cost only once."""
        if not dotted_cols:
            return
        self._readable(name, dotted_cols)
        if getattr(self, "_medium", False):
            # Medium mode: serve from the column cache — zero redundant reads across primitives.
            arrs = [self.column(name, d) for d in dotted_cols]          # plain already (column())
            n = len(arrs[0]) if arrs else 0
            bs = batch_size or BATCH_SIZE
            for start in range(0, n, bs):
                end = min(start + bs, n)
                yield tuple(a[start:end] for a in arrs)
            return
        for batch in self.pf(name).iter_batches(
                batch_size=batch_size or BATCH_SIZE, columns=list(dotted_cols),
                use_threads=True):
            yield tuple(_plain(
                batch.column(d.split(".", 1)[0]).field(d.split(".", 1)[1])
                if "." in d else batch.column(d))
                for d in dotted_cols
            )

def _plain_type(typ):
    """typ with its view and dictionary layers replaced by the plain type of the same logical class
    (string_view -> large_string, binary_view -> large_binary, list_view -> large_list,
    dictionary<values=T> -> T), at every nesting level. pyarrow's compute kernels lack some of
    these (is_in on string_view) or mishandle them (unique turns a null string_view into '')."""
    if pa.types.is_dictionary(typ):
        return _plain_type(typ.value_type)
    if typ == pa.string_view():
        return pa.large_string()
    if typ == pa.binary_view():
        return pa.large_binary()
    if pa.types.is_list_view(typ) or pa.types.is_large_list_view(typ) or pa.types.is_large_list(typ):
        return pa.large_list(typ.value_field.with_type(_plain_type(typ.value_type)))
    if pa.types.is_list(typ):
        return pa.list_(typ.value_field.with_type(_plain_type(typ.value_type)))
    if pa.types.is_fixed_size_list(typ):
        return pa.list_(typ.value_field.with_type(_plain_type(typ.value_type)), typ.list_size)
    if pa.types.is_struct(typ):
        return pa.struct([f.with_type(_plain_type(f.type)) for f in typ])
    return typ

def _plain(arr):
    """arr in the plain types (_plain_type; a list comes back as a large_list): what every data-reading
    helper hands a rule, a no-op for plain types. Built level by level, not cast: pyarrow casts a list
    view to a list wrongly when its views are not in order (they come back empty, 26.0), so a list is
    rebuilt from its lengths and values."""
    t = arr.type
    if _plain_type(t) == t:
        return arr
    mask = pc.is_null(arr) if arr.null_count else None
    if pa.types.is_dictionary(t):
        return _plain(arr.dictionary_decode())
    if pa.types.is_struct(t):
        kids = [_plain(arr.field(i)) for i in range(t.num_fields)]
        return pa.StructArray.from_arrays(kids, fields=[t.field(i).with_type(k.type) for i, k in enumerate(kids)], mask=mask)
    if pa.types.is_list_view(t) or pa.types.is_large_list_view(t) or pa.types.is_list(t) or pa.types.is_large_list(t):
        sizes = pc.fill_null(pc.list_value_length(arr), 0).cast(pa.int64())      # (slices and null slots included)
        offsets = pa.concat_arrays([pa.array([0], pa.int64()), pc.cumulative_sum(sizes)])
        values = _plain(pc.list_flatten(arr))
        return pa.LargeListArray.from_arrays(offsets, values, type=pa.large_list(t.value_field.with_type(values.type)), mask=mask)
    return arr.cast(_plain_type(t))

def arrow_logical(tystr):
    """Logical type class of an Arrow type string. The large_ and _view variants of list, string and
    binary are one type each (parquet.md), and dictionary encoding is transparent."""
    s = tystr.lower()
    if s.startswith("dictionary<values="):
        s = s[len("dictionary<values="):]
    for prefix, name in (("large_", ""), ("fixed_size_", "")):
        if s.startswith(prefix):
            s = s[len(prefix):]
    for name in ("list", "struct", "double", "string", "binary", "bool", "uint", "int"):
        if s.startswith(name):
            return name
    if s.startswith(("float", "halffloat")): return "float"
    if s.startswith("utf8"): return "string"
    return s

def type_ok(got, want):
    return want == got or (want == "integer" and got in ("int", "uint"))

def type_matches(got, want):
    """`want` is a single logical type or a list of accepted ones (e.g. ['double','float'])."""
    wants = want if isinstance(want, list) else [want]
    return any(type_ok(got, w) for w in wants)

def has(ar, name, dotted):
    return ar.has_file(name) and dotted in ar.fields(name)

def _fmt_bytes(n):
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024 or unit == "GB":
            return f"{n:.1f} {unit}" if unit != "B" else f"{n} B"
        n /= 1024

def _archive_info(ar, progress_cb=None):
    """Collect Parquet footer metadata (rows, sizes, encodings). Footer-only — always fast. It runs
    outside the rules, so a member whose footer pyarrow reads but cannot describe is left out here
    (its rules report it) instead of ending the run."""
    result = []
    for fe in _files(ar):
        fn = Member(fe["name"])
        if not ((logical_table(fe) or fn.endswith(".parquet")) and ar.has_member(fn)) or ar.zip_unreadable(fn):
            continue                        # non-Parquet members (vendor files, images, …) are not tables
        try:
            result.append(_member_info(ar, fe, fn, progress_cb))
        except Exception:
            continue
    return result

def _member_info(ar, fe, fn, progress_cb):
    name = fn[:-8] if fn.endswith(".parquet") else fn
    if progress_cb:
        progress_cb({"n": 0, "total": None, "rule": f"reading {name}"})
    meta = ar.pf(fn).metadata
    leaf_counts, facet_data = {}, {}
    for i in range(meta.num_columns):   # schema is static across row groups
        top = ar.pf(fn).schema.column(i).path.split(".")[0]
        leaf_counts[top] = leaf_counts.get(top, 0) + 1
    for cc in ar.chunks(fn):
        d = facet_data.setdefault(cc.path_in_schema.split(".")[0],
                                  {"encodings": set(), "compression": cc.compression,
                                   "compressed_bytes": 0, "uncompressed_bytes": 0})
        for e in (cc.encodings or []):
            d["encodings"].add(str(e).split(".")[-1])
        d["compressed_bytes"] += cc.total_compressed_size
        d["uncompressed_bytes"] += cc.total_uncompressed_size
    return {
        "name": name,
        "entity_type": fe.get("entity_type"),
        "data_kind": fe.get("data_kind"),
        "rows": meta.num_rows,
        "row_groups": meta.num_row_groups,
        "file_bytes": ar.member_size(fn),
        "compressed_bytes": sum(v["compressed_bytes"] for v in facet_data.values()),
        "uncompressed_bytes": sum(v["uncompressed_bytes"] for v in facet_data.values()),
        "facets": [
            {"name": top,
             "leaf_columns": leaf_counts.get(top, 0),
             "compression": d["compression"],
             "encodings": sorted(d["encodings"]),
             "compressed_bytes": d["compressed_bytes"],
             "uncompressed_bytes": d["uncompressed_bytes"]}
            for top, d in facet_data.items()
        ],
    }

# --------------------------------------------------------------- profile resolution
def _vkey(v):
    return [int(x[:18]) for x in re.findall(r"[0-9]+", str(v))] or [0]

def discover_profiles(root):
    return {d.name[len("mzpeak-"):]: d for d in Path(root).glob("mzpeak-*")
            if d.is_dir() and (d / "profile.json").is_file()}

def _dict(v):
    return v if isinstance(v, dict) else {}

def declared_version(archive):
    v = _dict((archive.index or {}).get("metadata")).get("version")
    return v if isinstance(v, str) else None

def resolve_profile(archive, root, explicit=None):
    """Return (profile_dir, note, level). explicit > declared version > latest known. index-file.md,
    Format Versioning: a validator applies the rules of metadata.version, and a major version above
    what it knows is an error; the archive is then still checked against the latest profile. A profile
    forced with --profile is applied as it is, and a declared version it does not match is named: an
    error for a greater major version, a warning otherwise."""
    if explicit:
        v = declared_version(archive)
        try:
            key = str(json.loads((Path(explicit) / "profile.json").read_text())["mzpeak_spec"]["version"])
        except Exception:
            return Path(explicit), None, None     # no readable manifest: Profile() says so
        dk, pk = _vkey(v)[:2], _vkey(key)[:2]
        if v is None or dk == pk:
            return Path(explicit), None, None
        return Path(explicit), (f"metadata.version {v!r} is not the version {key} of the profile forced by --profile"
                                + (" — an incompatible major version" if dk[0] > pk[0] else "")), \
            "error" if dk[0] > pk[0] else "warning"
    profs = discover_profiles(root)
    if not profs:
        raise FileNotFoundError(f"no profiles found under {root}")
    latest = profs[max(profs, key=_vkey)]
    used = f"mzpeak-{latest.name[len('mzpeak-'):]}"
    v = declared_version(archive)
    if archive.index is None:                   # no usable index: index_files_present says so
        return latest, None, None
    if v is None:
        return latest, f"no mzpeak version declared in metadata.version; validated against the latest profile ({used})", "warning"
    vk = _vkey(v)[:2]
    for key, prof_dir in profs.items():         # profiles are keyed major.minor; "0.9.0" selects mzpeak-0.9
        if _vkey(key)[:2] == vk:
            return prof_dir, None, None
    if vk[0] > max(_vkey(k)[0] for k in profs):
        return latest, (f"metadata.version {v!r} has a major version this validator does not know — an "
                        f"incompatible version; validated against {used} all the same"), "error"
    return latest, f"metadata.version {v!r} has no profile; validated against the latest ({used})", "warning"

class Profile:
    def __init__(self, root):
        self.root = Path(root)
        self.manifest = json.loads((self.root / "profile.json").read_text())
        self.rules = []
        for rf in sorted((self.root / "rules").glob("*.rules.json")):
            self.rules += json.loads(rf.read_text())["rules"]
        self.columns = {}
        for cf in sorted((self.root / "schema" / "tables").glob("*.columns.json")):
            spec = json.loads(cf.read_text())
            for t in [spec["file"]] + spec.get("also", []):
                self.columns[t] = spec
        self.json_schemas = {}
        jdir = self.root / "schema" / "json"
        if jdir.is_dir():
            for jf in sorted(jdir.glob("*.json")):
                self.json_schemas[jf.stem] = json.loads(jf.read_text())
        # Map remote HUPO-PSI schema URLs to local bundled copies so $ref resolution
        # works offline with any jsonschema version (see _schema_validator).
        _base = "https://raw.githubusercontent.com/HUPO-PSI/mzPeak-specification/refs/heads/main/schema/"
        self._json_schema_store = {_base + stem + ".json": s for stem, s in self.json_schemas.items()}
        self.cv = self._load_cv()                 # also sets self.cv_isa (is_a graph)
        self.mappings = {art["path"]: json.loads((self.root / art["path"]).read_text())
                         for art in self.manifest.get("artifacts", []) if art.get("role") == "cv_mapping"}

    def _load_cv(self):
        cv, isa = {}, {}                          # isa: merged child_acc -> {parent_acc} for allow_children
        self.cv_obsolete = set()                  # obsolete terms: absent from cv[] but reported as obsolete, not unknown
        self.cv_names = {}                        # accession -> the term's `name:` (param_names)
        self.cv_types = {}                        # acc -> {has_value_type targets}: xsd:double, MS:1003813 (list of doubles), …
        for art in self.manifest.get("artifacts", []):
            if art.get("role") != "cv":
                continue
            p = self.root / art["path"]
            opener = gzip.open if str(p).endswith(".gz") else open
            accs, cur, obs = set(), None, False
            with opener(p, "rt", encoding="utf-8", errors="replace") as fh:
                for line in fh:
                    if line.startswith("[Term]"):
                        if cur: (self.cv_obsolete if obs else accs).add(cur)
                        cur, obs = None, False
                    elif line.startswith("id:"):
                        cur = line[3:].strip()
                    elif line.startswith("name:") and cur:
                        self.cv_names[cur] = _obo_unescape(line[5:].strip())   # 'X\!Tandem' in the OBO text is X!Tandem
                    elif line.startswith("is_a:") and cur:
                        toks = line[5:].split("!")[0].split()      # "is_a: MS:1000044 ! dissociation method"
                        if toks:
                            isa.setdefault(cur, set()).add(toks[0])
                    elif line.startswith("is_obsolete:") and "true" in line:
                        obs = True
                    elif line.startswith("relationship: has_value_type") and cur:
                        toks = line[28:].split("!")[0].split()
                        if toks:
                            self.cv_types.setdefault(cur, set()).add(toks[0])
            if cur: (self.cv_obsolete if obs else accs).add(cur)
            cv[art["id"]] = accs
        self.cv_isa = isa
        return cv

_OBO_ESCAPES = {"n": "\n", "t": "\t", "W": " "}

def _obo_unescape(v):
    """An OBO tag value with its escapes decoded (OBO 1.2 / 1.4: \\n, \\t, \\W; a backslash before any
    other character is that character, as in 'X\\!Tandem')."""
    return re.sub(r"\\(.)", lambda m: _OBO_ESCAPES.get(m[1], m[1]), v)

# --------------------------------------------------------------------------- report
class Report:
    """Collects findings, collating exact duplicates (count++) and capping per-rule volume."""
    def __init__(self, profile, archive_path):
        self.findings = []
        self._seen = {}            # (ruleId, level, message) -> finding (dedup identical messages)
        self._n = {}               # ruleId -> distinct findings kept
        self._dropped = {}         # ruleId -> distinct findings suppressed past the cap
        self._lock = threading.Lock()
        self.profile = profile.manifest.get("profile_id")
        self.cv_versions = {a["id"]: a.get("version") for a in profile.manifest.get("artifacts", [])
                            if a.get("role") == "cv"}
        self.archive = str(archive_path)
        self.archive_info = None   # filled by run() via _archive_info()

    def add(self, rule, level, message, location=None, recovery=None, fix=None):
        with self._lock:
            rid = rule.get("id")
            key = (rid, level, message)
            dup = self._seen.get(key)
            if dup is not None:                       # identical message already reported -> just count it
                dup["count"] += 1
                return
            if self._n.get(rid, 0) >= MAX_PER_RULE:   # too many distinct findings from one rule -> summarise later
                self._dropped[rid] = self._dropped.get(rid, 0) + 1
                return
            f = {"ruleId": rid, "primitive": rule.get("primitive"), "level": level, "message": message,
                 "location": location or {}, "recovery": recovery if recovery is not None else rule.get("recovery", "none"),
                 "fix": fix if fix is not None else rule.get("fix"), "count": 1}
            self.findings.append(f); self._seen[key] = f
            self._n[rid] = self._n.get(rid, 0) + 1

    def to_dict(self):
        for rid, n in self._dropped.items():
            self.findings.append({"ruleId": rid, "primitive": "collation", "level": "info", "count": 1,
                                  "message": f"+{n} further distinct finding(s) from rule '{rid}' suppressed "
                                             f"(cap {MAX_PER_RULE}); fix the reported ones and re-run", "location": {}, "recovery": "none"})
        errs = sum(f["level"] == "error" for f in self.findings)
        warns = sum(f["level"] == "warning" for f in self.findings)
        return {"verdict": "FAIL" if errs else "PASS", "archive": self.archive, "profile": self.profile,
                "rule_primitive_catalog": CATALOG_VERSION, "cv": self.cv_versions,
                "summary": {"errors": errs, "warnings": warns},
                "archive_info": self.archive_info, "findings": self.findings}

# ----------------------------------------------------------------------- primitives
def _files(ar):
    """The usable files[] entries of the index: objects with a string `name`. The index is untrusted
    input; an entry of another shape is index_files_present's and the index schema's finding, and
    every other rule works on these."""
    files = ar.index.get("files") if isinstance(ar.index, dict) else None
    return [fe for fe in files if isinstance(fe, dict) and isinstance(fe.get("name"), str)] if isinstance(files, list) else []

def _tables_of(ar, kinds=None):
    """(logical name, member name, files[] entry) of each table this specification defines that the
    index lists and that opens as Parquet; `kinds` narrows to some data kinds. A member that is
    missing or unreadable is index_files_present's finding and is left out here."""
    seen = set()
    for fe in _files(ar):
        t, name = logical_table(fe), fe.get("name")
        if not t or t in seen or (kinds is not None and fe["data_kind"] not in kinds):
            continue
        if not (isinstance(name, str) and ar.has_file(Member(name))):
            continue
        seen.add(t)
        yield t, Member(name), fe

def _imaging(ar):
    """imaging.md: an archive is an imaging archive when metadata.imaging.enabled is true."""
    return _dig(ar.index or {}, "metadata.imaging.enabled") is True

def p_index_files_present(ar, rule, rep, params):
    """index-file.md / conformance.md: the index is UTF-8 JSON with a files[] list; every listed
    member is present; each entity_type has at most one member of each data_kind
    (data-kinds.md: `other`, `proprietary` and unrecognised data kinds are unlimited; the rule holds for
    every entity_type value — `other` and unrecognised ones included, each value on its own — except
    `proprietary`, which entity-types.md leaves "entirely the purview of the writer"); and every member
    that is a table of this specification opens as Parquet with uniquely named columns and UTF-8 column
    paths in its footer. A member of a Parquet data kind (metadata, scans, precursors, selected_ions,
    products, data_arrays, peaks, signature) under another entity_type opens as Parquet too: an error for
    `other` / `provenance` / the entity types of this specification, a warning for an unrecognised one
    (treated as `other`, entity-types.md:16), never for `proprietary`. Members of kind other / proprietary /
    sdrf or of unrecognised kinds are implementation-defined and need not be Parquet: they are not opened.
    One member described by several files[] entries is info (archive member names are members_listed's).
    An index that begins with a UTF-8 byte order mark is an error, and is validated without it.
    Encrypted Parquet (container.md, Encryption) is no error: an encrypted footer (PARE at both ends and
    a footer length that fits the member) or encrypted columns get an info finding and are left out of
    the checks that would need the key. A ZIP-encrypted member is not opened (zip_flags' finding)."""
    if getattr(ar, "_index_utf8_error", False):
        rep.add(rule, "error", "mzpeak_index.json is not valid UTF-8 (the index MUST be serialized as UTF-8)")
    if getattr(ar, "_index_bom", False):
        rep.add(rule, "error", "mzpeak_index.json begins with a UTF-8 byte order mark — no part of a JSON text "
                "(RFC 8259, a normative reference: implementations MUST NOT add one); the index was validated without it")
    if ar.index is None:
        rep.add(rule, "error", ar._index_error or "mzpeak_index.json missing or unreadable"); return
    files = ar.index.get("files")
    if not isinstance(files, list):
        rep.add(rule, "error", "mzpeak_index.json 'files' is missing or not a list"); return
    seen, tables = {}, {}
    for fe in files:
        if not isinstance(fe, dict):
            rep.add(rule, "error", f"index 'files' entry is not an object: {fe!r}"); continue
        name = fe.get("name") or ""
        if not isinstance(name, str) or not name:
            rep.add(rule, "error", f"index 'files' entry has no usable name: {fe!r}"); continue
        seen[name] = seen.get(name, 0) + 1
        if seen[name] == 2:                       # no MUST forbids it (conformance.md:12 is about archive members)
            rep.add(rule, "info", f"{name} is described by more than one files[] entry", {"file": name})
        if not ar.has_member(name):
            rep.add(rule, "error", f"index lists missing file: {name}", {"file": name}); continue
        et, dk = fe.get("entity_type"), fe.get("data_kind")
        if isinstance(et, str) and et != "proprietary" and isinstance(dk, str) and dk in SINGLE_KINDS:
            first = tables.setdefault((et, dk), name)
            if first != name:
                rep.add(rule, "error", f"{name}: a second {et}/{dk} member (after {first}) — each entity_type "
                        f"MUST have at most one instance of each data_kind", {"file": name})
        parquet = isinstance(et, str) and et != "proprietary" and dk in (*KIND_SUFFIX, "signature")
        if not (logical_table(fe) or parquet) or ar.zip_unreadable(name):
            continue                              # not a table here, or ZIP-encrypted: zip_member_flags says so
        name = Member(name)
        try:
            dup = _duplicate_columns(ar.pf(name).schema_arrow)
        except Exception as e:
            if _encrypted_footer(ar, name):       # Parquet modular encryption, encrypted footer (container.md)
                rep.add(rule, "info", f"{name}: Parquet file with an encrypted footer — it cannot be opened "
                        f"without its key and was not validated beyond its checksum", {"file": name})
            elif logical_table(fe):
                rep.add(rule, "error", f"cannot open {name} as Parquet: {e}", {"file": name})
            else:                                 # conformance.md:24 "Reference only present, valid Parquet files"
                known = et in (*ENTITY_TABLE, "provenance", "other")
                rep.add(rule, "error" if known else "warning", f"cannot open {name} as Parquet: {e} — data_kind {dk} is "
                        f"a Parquet table (data-kinds.md)" + ("" if known else f"; the unrecognised entity_type {et!r} "
                        f"is treated as other (entity-types.md:16)"), {"file": name})
            continue
        if not logical_table(fe):
            continue                              # not a table of this specification: opening it is all
        if dup:
            rep.add(rule, "error", f"{name}: more than one column named {', '.join(repr(d) for d in dup[:4])} — "
                    f"Parquet columns MUST be uniquely named; the table is not checked further", {"file": name})
            continue
        try:
            for cc in ar.chunks(name):
                cc.path_in_schema
        except UnicodeDecodeError as e:           # Thrift strings are UTF-8: pyarrow reads such a footer, not its paths
            rep.add(rule, "error", f"{name}: a column path in its Parquet footer is not UTF-8 ({e}) — not a valid "
                    f"Parquet file", {"file": name})
            continue
        enc = sorted(ar.encrypted(name))
        if name in ar._footer_unread:
            rep.add(rule, "info", f"{name}: its Parquet footer could not be inspected for encrypted column chunks "
                    f"({ar._footer_unread[name]}) — its column chunk metadata (statistics, page index) was not read",
                    {"file": name})
        if enc:
            rep.add(rule, "info", f"{name}: {len(enc)} encrypted column(s) ({', '.join(enc[:4])}"
                    f"{', …' if len(enc) > 4 else ''}) — not readable without the key and not validated",
                    {"file": name})

def _encrypted_footer(ar, name):
    """Is the member a Parquet file with an encrypted footer: magic PARE at both ends, and the footer
    length before the tail magic fits the member (a file that merely starts with PARE is not one)?"""
    try:
        src = ar._source(name)
        fh = open(src, "rb") if isinstance(src, Path) else src
        try:
            head = fh.read(4); size = fh.seek(0, 2); fh.seek(-8, 2); tail = fh.read(8)
        finally:
            if isinstance(src, Path): fh.close()
    except Exception:                             # a member zipfile cannot inflate (damaged, method, CRC): no Parquet
        return False
    return head == tail[4:] == b"PARE" and 0 < struct.unpack("<I", tail[:4])[0] <= size - 12

def p_members_listed(ar, rule, rep, params):
    """index-file.md: every member of the archive other than mzpeak_index.json MUST be listed in
    files[]; conformance.md: file names within the archive MUST be unique (a ZIP can hold two members
    of one name)."""
    if not isinstance(ar.index, dict):
        return
    sev = rule.get("severity", "error")
    names = ar.members()                          # an unpacked directory's dot-files too (conformance.md:
    listed = {fe.get("name") for fe in _files(ar)}   # "The same requirements apply to an unpacked archive")
    for n in sorted(set(names) - listed - {"mzpeak_index.json"}):
        host = n.rsplit("/", 1)[-1] == ".DS_Store" or n.rsplit("/", 1)[-1].startswith("._")
        rep.add(rule, sev, f"{n}: member is not listed in mzpeak_index.json files[] — every member other "
                f"than the index MUST be listed" + (" (a file the host's file browser wrote: remove it)" if host else ""),
                {"file": n})
    counts = {}
    for n in names:
        counts[n] = counts.get(n, 0) + 1
    for n in sorted(n for n, c in counts.items() if c > 1):
        rep.add(rule, sev, f"{n}: the archive holds {counts[n]} members of this name — file names within "
                f"the archive MUST be unique", {"file": n})

def _entry_mappings(entry):
    """The usable column_mapping entries of a files[] entry: objects with a string `path`; an
    `accession` that is no string counts as none. Other shapes are the index schema's finding."""
    mappings = entry.get("column_mapping")
    return [{**m, "accession": m.get("accession") if isinstance(m.get("accession"), str) else None}
            for m in (mappings if isinstance(mappings, list) else [])
            if isinstance(m, dict) and isinstance(m.get("path"), str) and m["path"]]

def _column_mappings(ar, f):
    """The usable column_mapping entries in the files[] entry of table `f` — the index names the
    member by file name, so `f` is resolved first; [] when the entry or its block is absent."""
    fname = ar._fname(f)
    return _entry_mappings(next((fe for fe in _files(ar) if fe["name"] == fname), {}))

def _is_list(typ):
    """Any Arrow list type: list, large_list, fixed_size_list and the view variants (parquet.md)."""
    return arrow_logical(str(typ)) == "list" and hasattr(typ, "value_type")

def _unwrap(typ):
    """The element type under any list levels."""
    while _is_list(typ):
        typ = typ.value_type
    return typ

_PARAM_SHAPE = {"value": "struct", "accession": "string", "name": "string", "unit": "string"}
_PARAM_VALUE_SHAPE = {"integer": "int", "float": "double", "string": "string", "boolean": "bool"}

def _param_struct_ok(item):
    """Is `item` the param struct metadata-tables.md fixes — {value: {integer: int64, float: double, string,
    boolean}, accession, name, unit}?"""
    if item is None or not pa.types.is_struct(item) or {c.name: arrow_logical(str(c.type)) for c in item} != _PARAM_SHAPE:
        return False
    value = item.field("value").type
    if {c.name: arrow_logical(str(c.type)) for c in value} != _PARAM_VALUE_SHAPE:
        return False
    integer = value.field("integer").type
    integer = integer.value_type if pa.types.is_dictionary(integer) else integer
    return pa.types.is_int64(integer)                            # `optional int64 integer` (metadata-tables.md:111)

def _param_item(typ):
    """The entry struct of a `parameters` column of the shape metadata-tables.md fixes — one list level
    over the param struct (_param_struct_ok) — else None."""
    item = typ.value_type if _is_list(typ) else None
    return item if _param_struct_ok(item) else None

def _check_parameters_shape(rule, rep, f, path, typ):
    """metadata-tables.md, The parameters list: a list (one level) of {value{integer: int64, float: double,
    string, boolean}, accession, name, unit}."""
    if _param_item(typ) is None:
        rep.add(rule, "error", f"{f}: '{path}' is {typ}, not the parameters list this specification defines — "
                f"a list of {{value: {{integer: int64, float: double, string, boolean}}, accession, name, unit}}",
                {"file": f, "column": path})

_AUX_SHAPE = {"data": "list", "name": "struct", "data_type": "string", "compression": "string", "items": "int"}
_AUX_OPTIONAL = {"unit": "string", "parameters": "list", "data_processing_id": "string"}

def _check_auxiliary_shape(rule, rep, f, typ):
    """auxiliary-arrays.md:75-93 / schema/auxiliary_array.json: a list of {data: list<uint8> (one list
    level, :129-130), name: param (the param struct of the parameters list), data_type, compression,
    items, [unit], [parameters], [data_processing_id]}."""
    item = typ.value_type if _is_list(typ) else None             # one list level of structs
    got = {c.name: arrow_logical(str(c.type)) for c in item} if item is not None and pa.types.is_struct(item) else None
    ok = got is not None
    if ok:
        want = {**_AUX_SHAPE, **{k: v for k, v in _AUX_OPTIONAL.items() if k in got}}
        got["items"] = "int" if got.get("items") in ("int", "uint") else got.get("items")
        data = item.field("data").type
        ok = got == want and _is_list(data) and data.value_type == pa.uint8() and _param_struct_ok(item.field("name").type)
    if not ok:
        rep.add(rule, "error", f"{f}: 'auxiliary_arrays' is {str(typ)[:160]}, not the list of auxiliary arrays this "
                f"specification defines — {{data: list<uint8>, name, data_type, compression, items, [unit], "
                f"[parameters], [data_processing_id]}}", {"file": f, "column": "auxiliary_arrays"})
    elif "parameters" in got:                                    # auxiliary-arrays.md, Parquet Schema: a parameters list
        _check_parameters_shape(rule, rep, f, "auxiliary_arrays.parameters", item.field("parameters").type)

def _check_columns(rule, rep, f, fields, defined, mapped, prefix, closed, params=None):
    """One nesting level of a table against its column spec (see p_columns_present). A column the chapter
    does not list is not defined, even when it names a child of a term the table MAY or MUST supply:
    metadata-tables.md, Example 4 writes such a child as opt_calibration_spectrum with a mapping."""
    names = set()
    for fld in fields:
        path, cs = prefix + fld.name, defined.get(fld.name)
        loc = {"file": f, "column": path}
        names.add(fld.name)
        if fld.name == "parameters":
            _check_parameters_shape(rule, rep, f, path, fld.type)
            continue
        if fld.name == "auxiliary_arrays" and not prefix and "auxiliary_arrays" in defined:
            _check_auxiliary_shape(rule, rep, f, fld.type)   # defined for the metadata kind only (auxiliary-arrays.md)
            continue
        if cs is None:
            # index-file.md:631-635: a newer minor metadata.version MAY define the column (then it needs neither
            # opt_ nor a mapping); this profile cannot tell, so an unprefixed one is a warning there
            newer = (params or {}).get("_newer_minor") and not fld.name.startswith("opt_")
            lvl, why = ("warning", f" (unless metadata.version {params['_newer_minor']}, newer than this profile, "
                                   f"defines it)") if newer else ("error", "")
            if closed and not fld.name.startswith("opt_"):
                rep.add(rule, lvl, f"{f}: column '{path}' is not one this specification defines for the "
                        f"table and does not start with 'opt_' — a writer MUST prefix such a column with opt_{why}", loc)
            inner = _unwrap(fld.type)             # any list levels, as a mapping path leaves them out
            if closed is not False and path not in mapped and pa.types.is_struct(inner) and any(m.startswith(path + ".") for m in mapped):
                # a group of its own: its leaves are the columns (metadata-tables.md:184-186, Example 5) and
                # each needs a mapping unless the group itself has one — at any depth (parquet.md:9-10)
                _check_columns(rule, rep, f, inner, {}, mapped, path + ".", closed=None, params=params)
            elif closed is not False and path not in mapped:
                rep.add(rule, lvl, f"{f}: column '{path}' is not one this specification defines and has no "
                        f"column_mapping entry in the files[] entry of the table — it MUST have one{why}", loc)
            canonical = next((n for n, c in defined.items() if c.get("accession") and c["accession"] == mapped.get(path)), None)
            if closed and canonical:
                rep.add(rule, "warning", f"{f}: column '{path}' carries {mapped[path]}, which this table defines as "
                        f"'{prefix}{canonical}' — writers SHOULD use the canonical name", loc)
            continue
        got, want = arrow_logical(str(fld.type)), cs.get("type")
        if want and not type_matches(got, want):
            exp = " or ".join(want) if isinstance(want, list) else want
            rep.add(rule, "error", f"{f}.{path}: type {got} != expected {exp}", loc, recovery="rederive")
        inner = fld.type.value_type if _is_list(fld.type) else fld.type   # a group: a struct or ONE list level of structs
        if "columns" in cs and not pa.types.is_struct(inner):
            rep.add(rule, "error", f"{f}.{path}: {fld.type} — this column is a group of named columns", loc)
        if "columns" in cs and pa.types.is_struct(inner):
            _check_columns(rule, rep, f, inner, cs["columns"], mapped, path + ".", closed, params)
    for col, cs in defined.items():
        if cs.get("required") and col not in names:
            rep.add(rule, "error", f"{f}: required column '{prefix}{col}' absent", {"file": f, "column": prefix + col})

def p_columns_present(ar, rule, rep, params):
    """A table against its column spec (schema/tables/<table>.columns.json): required columns exist;
    a defined column has its logical type (large_/dictionary variants are the same type); a column
    the specification does not define starts with `opt_` and has a column_mapping entry
    (metadata-tables.md, Column naming / Column mapping) when the spec is `closed`; every
    `parameters` column has the specification's shape. Groups (`columns` inside a column spec) are
    structs or lists of structs and are checked the same way. Schema + index only."""
    f, spec = params["file"], params.get("_columns")
    if not (ar.has_file(f) and spec):
        return
    mapped = {m["path"]: m["accession"] for m in _column_mappings(ar, f)}
    _check_columns(rule, rep, f, ar.pf(f).schema_arrow, spec.get("columns", {}), mapped, "", spec.get("closed", False), params)

def p_key_column_first(ar, rule, rep, params):
    """metadata-tables.md: the first column of a `metadata` table MUST be `index`, the first column of
    every other metadata kind MUST be `source_index`; both are integers. Schema-only."""
    sev = rule.get("severity", "error")
    for t, name, fe in _tables_of(ar, set(KIND_SUFFIX) - set(SIGNAL_KINDS)):
        if fe["entity_type"] not in ENTITY_TABLE: continue
        want = "index" if fe["data_kind"] == "metadata" else "source_index"
        schema = ar.pf(name).schema_arrow
        first = schema[0] if len(schema) else None
        if first is None or first.name != want:
            rep.add(rule, sev, f"{name}: first column is {first.name if first is not None else 'absent'!r}; the "
                    f"first column of a {fe['data_kind']} table MUST be '{want}'", {"file": name, "column": want})
        elif not pa.types.is_integer(first.type):
            rep.add(rule, sev, f"{name}.{want}: type {first.type}, MUST be an integer", {"file": name, "column": want})

def p_entity_keys(ar, rule, rep, params):
    """Key integrity of every entity (metadata-tables.md; conformance.md: every non-null foreign key
    resolves to an existing key): the `index` of a metadata table is non-null and increments by 1 from
    row to row (metadata-tables.md:7-8 MUST) — that it starts at 0 is a keyword-less definition
    (spectra.md:93 "the ascending 0-based index"), a warning; `source_index` of every other metadata
    table and the entity index of every signal table are non-null and name an existing `index`; a non-null `precursor_index` of a precursors,
    selected_ions or products table names one too. DATA_SCAN."""
    sev = rule.get("severity", "error")
    tables = list(_tables_of(ar))
    for ent in ENTITY_TABLE:
        mine = [(n, fe["data_kind"]) for t, n, fe in tables if fe["entity_type"] == ent]
        meta = next((n for n, kind in mine if kind == "metadata"), None)
        keys = n = None
        if meta and "index" in ar.pf(meta).schema_arrow.names and pa.types.is_integer(ar.pf(meta).schema_arrow.field("index").type):
            col = ar.column(meta, "index")
            if col.null_count:
                rep.add(rule, sev, f"{meta}.index: {col.null_count} null value(s) — index MUST NOT be null",
                        {"file": meta, "column": "index"})
            v = pc.drop_null(col).to_numpy(zero_copy_only=False).astype(np.int64)
            bad = np.nonzero(np.diff(v) != 1)[0]
            if len(bad):
                i = int(bad[0]) + 1
                rep.add(rule, sev, f"{meta}.index does not increment by 1: row {i} holds {int(v[i])} after "
                        f"{int(v[i - 1])} — it MUST be unique, sorted and incremented by 1 for each new entity",
                        {"file": meta, "column": "index", "row": i}, recovery="rebuild")
            if len(v) and v[0] != 0:
                rep.add(rule, "warning", f"{meta}.index starts at {int(v[0])}, not 0 — the index is defined as the "
                        f"ascending 0-based index", {"file": meta, "column": "index", "row": 0}, recovery="rebuild")
            # numpy, not a set of Python ints: 8 bytes per entity; a run v[0]..v[-1] is a range test, else a sorted search
            keys = np.sort(v) if len(bad) else None
            n = len(v)
        for name, kind in mine:
            if kind == "metadata":
                continue
            fields = ar.fields(name)
            if kind in SIGNAL_KINDS:
                cols = [(c, False) for c in (f"point.{ent}_index", f"chunk.{ent}_index") if c in fields]
            else:
                cols = [(c, c == "precursor_index") for c in ("source_index", "precursor_index")
                        if c in fields and (c == "source_index" or kind in ("precursors", "selected_ions", "products"))]
            for c, nullable in cols:
                if arrow_logical(fields[c]) not in ("int", "uint"):
                    continue                      # not an integer key: key_column_first / array_index say so
                parts, nulls, seen = [], 0, 0
                for (arr,) in ar.iter_batches(name, c):
                    nulls += arr.null_count
                    vals = arr.drop_null().cast(pa.int64(), safe=False).to_numpy(zero_copy_only=False)
                    seen += len(vals)
                    if n is None or not len(vals):
                        continue
                    if keys is None:              # the index is v[0]..v[-1], step 1
                        miss = vals[(vals < v[0]) | (vals > v[-1])] if n else vals
                    else:
                        miss = vals[keys[np.minimum(np.searchsorted(keys, vals), n - 1)] != vals] if n else vals
                    if len(miss):
                        parts.append(np.unique(miss))   # distinct missing values only, not the whole column
                loc = {"file": name, "column": c}
                if nulls and not nullable:
                    rep.add(rule, sev, f"{name}.{c}: {nulls} null value(s) — it MUST NOT be null", loc)
                if not seen:
                    continue
                if n is None and ar._tables.get(ENTITY_TABLE[ent] + "_metadata"):
                    continue                      # listed but unreadable (encrypted footer): index_files_present says so
                if n is None:
                    rep.add(rule, sev, f"{name}.{c} refers to {ent} index values, but the archive has no "
                            f"{ent}/metadata table with an integer 'index' column to resolve them", loc)
                    continue
                missing = np.unique(np.concatenate(parts)).tolist() if parts else []
                if missing:
                    rep.add(rule, sev, f"{name}.{c}: {len(missing)} value(s) name no {meta}.index "
                            f"(e.g. {missing[:3]})", loc)

_ABSENT = object()

def _json_source(ar, params):
    """Return (json_value, where) for a json_schema rule, or (_ABSENT, where) when not present.
    Sources: {index:true} -> whole index; {index_path:'a.b'} -> dotted path into the index;
    {file, footer_key} -> a JSON blob from a Parquet footer key/value pair."""
    if params.get("index"):
        return (ar.index, "mzpeak_index.json") if ar.index is not None else (_ABSENT, "mzpeak_index.json")
    ip = params.get("index_path")
    if ip:
        v = _dig(ar.index or {}, ip)
        return (v, f"mzpeak_index.json:{ip}") if v is not None else (_ABSENT, f"mzpeak_index.json:{ip}")
    f, key = params.get("file"), params.get("footer_key")
    where = f"{f}:{key}"
    if not (f and key and ar.has_file(f)):
        return _ABSENT, where
    raw = ar.footer(f, key)
    if raw is None:
        return _ABSENT, where
    try:
        return json.loads(raw), where
    except (ValueError, TypeError, RecursionError) as e:
        return ("__BADJSON__", e), where    # signal: present but unparseable

def p_json_schema(ar, rule, rep, params):
    """Validate a JSON document (the index, a sub-path of it, or a footer metadata blob) against a
    bundled JSON Schema. Self-gates: a footer blob that is absent is not flagged here (presence is a
    SHOULD; required-presence is enforced by dedicated rules)."""
    schema = params.get("_schema")
    if schema is None:
        return                                  # schema not bundled in this profile -> skip
    doc, where = _json_source(ar, params)
    if doc is _ABSENT:
        return
    if isinstance(doc, tuple) and doc[0] == "__BADJSON__":
        rep.add(rule, "error", f"{where}: not valid JSON ({doc[1]})", {"file": params.get('file', '')}); return
    try:
        import jsonschema
        store = params.get("_schema_store", {})
        validator = _schema_validator(schema, store)
        errs = sorted(validator.iter_errors(doc), key=lambda e: list(map(str, e.path)))
    except Exception as e:                       # broken profile bundle — treat as engine error
        rep.add(rule, "error", f"{where}: JSON-Schema validation failed ({type(e).__name__}: {e})",
                {"file": params.get('file', '')}); return
    sev = rule.get("severity", "error")
    for e in errs:
        loc = "/".join(str(p) for p in e.path) or "(root)"
        rep.add(rule, sev, f"{where}: schema violation at {loc}: {e.message}",
                {"file": params.get("file", ""), "column": loc})

def p_footer_count_equals_rows(ar, rule, rep, params):
    f, key = params["file"], params["footer_key"]
    if not ar.has_file(f): return
    v = ar.footer(f, key)
    if v is None:
        return                        # the specification defines no footer counters: an absent key is no finding
    try:
        iv = int(v)
    except (TypeError, ValueError):
        rep.add(rule, rule.get("severity", "warning"), f"{f}: footer {key}={v!r} is not an integer", {"file": f}); return
    # count_column counts the non-null entries of a column.
    # distinct_column (mutually exclusive) instead counts DISTINCT non-null values — the per-file
    # entity count of a data facet where the same index repeats across points/chunks.
    # max_index_column (also exclusive) takes one past the largest non-null value, 0 when there is
    # none: the index bound mzPeakConverter stamps on data facets (issue #1 D1), which a reader can
    # iterate to although the indices in the file are sparse.
    col, dcol = params.get("count_column"), params.get("distinct_column")
    mcol = params.get("max_index_column")
    if mcol and has(ar, f, mcol):
        if params.get("_quick") or arrow_logical(ar.fields(f)[mcol]) not in ("int", "uint"):
            return                    # an entity index that is no integer: array_index_valid's finding
        top = None
        for (arr,) in ar.iter_batches(f, mcol):
            m = pc.max(arr).as_py()
            if m is not None and (top is None or m > top):
                top = m
        actual, what = (0 if top is None else top + 1), f"max {mcol} + 1"
    elif dcol and has(ar, f, dcol):
        if params.get("_quick"):
            return
        uniq = set()
        for (arr,) in ar.iter_batches(f, dcol):
            uniq.update(x for x in pc.unique(arr).to_pylist() if x is not None)
        actual, what = len(uniq), f"distinct {dcol}"
    elif col and has(ar, f, col):
        # Under --quick we can't count non-nulls without reading data, and falling back to
        # num_rows would false-FAIL packed PASEF archives (rows >> spectra). Skip instead.
        if params.get("_quick"):
            return
        # Stream to count non-nulls; avoids loading the full column into RAM.
        nonnull = sum(len(arr) - arr.null_count for (arr,) in ar.iter_batches(f, col))
        actual, what = nonnull, f"non-null {col}"
    elif dcol or mcol:
        return                        # distinct/max-index rules gate on their column; no num_rows fallback
    else:
        actual, what = ar.num_rows(f), "parquet rows"
    if iv != actual:                  # the specification defines no footer counters: never an error
        rep.add(rule, rule.get("severity", "info"), f"{f}: footer {key}={iv} != {what}={actual}",
                {"file": f}, recovery="rederive")

def p_footer_count_implies_rows(ar, rule, rep, params):
    """Footer counters must not contradict the file's row presence (mzPeakConverter#1): the
    reference writer stamps the RUN-WIDE spectrum/point counters on every facet, so a
    centroid-only run declares hundreds of thousands of spectra on an empty spectra_data and a
    footer-planned reader queries every one; the converse (rows > 0, count 0) hides a populated
    facet. Semantics-neutral — it does not decide run-total vs per-file counting, only flags the
    one state no reader can use. Footer-only -> runs under --quick. An ABSENT key is skipped
    silently (writers legitimately omit these keys on some facets); a non-integer value is a finding at
    the rule's severity (warning: advisory)."""
    f = params["file"]
    if not ar.has_file(f): return
    sev = rule.get("severity", "warning")
    rows = ar.num_rows(f)
    for key in params.get("footer_keys", []):
        v = ar.footer(f, key)
        if v is None: continue
        try:
            iv = int(v)
        except (TypeError, ValueError):
            rep.add(rule, rule.get("severity", "warning"), f"{f}: footer {key}={v!r} is not an integer", {"file": f}); continue
        if iv > 0 and rows == 0:
            rep.add(rule, sev, f"{f}: footer {key}={iv} but the file has 0 rows — a footer-planned "
                    f"reader would plan {iv} reads against an empty table", {"file": f}, recovery="rederive")
        elif rows > 0 and iv == 0:
            rep.add(rule, sev, f"{f}: footer {key}=0 but the file has {rows} rows — a footer-planned "
                    f"reader would treat this populated facet as empty", {"file": f}, recovery="rederive")

def p_footer_equals_points_in_file(ar, rule, rep, params):
    """Advisory (the specification defines no footer counters): the footer point counter of a signal
    table equals the points stored in THIS table (params: file, footer_key, entity). An absent key
    is no finding. Point layout: rows, footer-only. Chunked layout: summed lengths of a per-point
    list column (a data scan, skipped under --quick); not checkable when the table has none."""
    f, key = params["file"], params["footer_key"]
    if not ar.has_file(f): return
    v = ar.footer(f, key)
    if v is None: return
    try:
        iv = int(v)
    except (TypeError, ValueError):
        rep.add(rule, rule.get("severity", "warning"), f"{f}: footer {key}={v!r} is not an integer", {"file": f}); return
    if any(k.startswith("point.") for k in ar.fields(f)):
        actual = ar.num_rows(f)
    elif params.get("_quick"):
        return
    else:
        per = ar.memo(("points", ar._fname(f), params["entity"]), lambda: _points_per_entity(ar, f, params["entity"]))
        if per is None: return
        actual = int(per[1].sum())
    if iv != actual:
        rep.add(rule, rule.get("severity", "warning"), f"{f}: footer {key}={iv} != {actual} points stored in this "
                f"table", {"file": f}, recovery="rederive")

def p_count_implies_rows(ar, rule, rep, params):
    """Cross-file aggregate consistency: if the sum of a count column > 0, the corresponding data
    file must have rows; and if the data file has rows, the count column must have a positive sum.
    Catches the case where counts claim data exists but the data facet is empty (or vice-versa) —
    a conforming reader uses the counts for read-planning and will get nothing from an empty facet.
    No-ops if the count file or count column is absent."""
    count_file, count_col = params["count_file"], params["count_column"]
    data_file = params["data_file"]
    if not has(ar, count_file, count_col) or arrow_logical(ar.fields(count_file)[count_col]) not in ("int", "uint"): return
    count_sum = 0
    for (arr,) in ar.iter_batches(count_file, count_col):
        s = pc.sum(arr).as_py()
        if s is not None: count_sum += s
    if not ar.has_file(data_file) and ar.has_member(ar._fname(data_file)):
        return                                    # present but unreadable (e.g. encrypted): cannot be judged
    data_rows = ar.num_rows(data_file) if ar.has_file(data_file) else 0
    sev = rule.get("severity", "error")
    if count_sum > 0 and data_rows == 0:
        rep.add(rule, sev,
                f"{count_file}.{count_col} sums to {count_sum} but {data_file} has 0 rows; "
                f"a conforming reader will skip {data_file} and find nothing",
                {"file": data_file, "count_sum": count_sum}, recovery="none")
    elif data_rows > 0 and count_sum == 0:
        rep.add(rule, sev,
                f"{data_file} has {data_rows} rows but {count_file}.{count_col} is entirely "
                f"null or zero; a conforming reader will not read {data_file}",
                {"file": data_file, "data_rows": data_rows}, recovery="none")

_CHUNK_FORMATS = {"chunk_start", "chunk_end", "chunk_values", "chunk_encoding", "chunk_secondary", "chunk_transform"}
_CHUNK_ONCE = ("chunk_start", "chunk_end", "chunk_encoding", "chunk_values")
_NULL_MARKING = ("MS:1003901", "MS:1003902")      # zero intensity point trimming [interpolation]

def _array_index(ar, name, entity):
    """(array index document or None, footer key) of a signal table; None when absent or not JSON."""
    key = f"{entity}_array_index"
    try:
        return json.loads(ar.footer(name, key) or "null"), key
    except (ValueError, RecursionError):          # not JSON, or nested deeper than the parser goes
        return None, key

# binary data types (MS:1000518) -> (value class, bit width) of the Arrow values they describe
_DATA_TYPES = {"MS:1000519": ("int", 32), "MS:1000521": ("float", 32), "MS:1000522": ("int", 64),
               "MS:1000523": ("float", 64), "MS:1001479": ("string", 0)}

def _value_class(typ):
    """(class, bit width) of the values of an Arrow type, list levels and dictionary encoding unwrapped:
    int (bool as a 1-bit int), float, string, or the type's own name."""
    typ = _unwrap(typ)
    typ = typ.value_type if pa.types.is_dictionary(typ) else typ
    if pa.types.is_boolean(typ):
        return "int", 1
    if pa.types.is_integer(typ) or pa.types.is_floating(typ):
        return ("int" if pa.types.is_integer(typ) else "float"), typ.bit_width
    return ("string", 0) if arrow_logical(str(typ)) == "string" else (str(typ), 0)

def _type_fits(data_type, typ):
    """Does the PSI-MS binary data type `data_type` describe the values of Arrow type `typ`? Unknown
    terms fit (their ancestry is checked elsewhere).
    ponytail: 8/16-bit integers and 16-bit floats have no PSI-MS term, so either term of their class fits."""
    want = _DATA_TYPES.get(data_type)
    if want is None:
        return True
    cls, width = _value_class(typ)
    return cls == want[0] and (width == want[1] or width < 32)

def _cv_release_unknown(ar, code, params):
    """True when the pinned snapshot of CV `code` cannot stand for the release the archive declares
    (declared newer, versions not comparable, or none declared): a term the snapshot lacks is then
    unverifiable rather than wrong. PSI-MS and UO never delete a term, they obsolete it."""
    pinned = (params.get("_cv_versions") or {}).get(code)
    cvl = _dig(ar.index or {}, "metadata.cv_list")
    v = next((e.get("version") for e in (cvl if isinstance(cvl, list) else [])
              if isinstance(e, dict) and e.get("id") == code), None)
    if not (pinned and isinstance(v, str) and v):
        return True
    dk, pk = _vkey(v), _vkey(pinned)
    return len(dk) != len(pk) or dk > pk

_AI_TEXT = ("buffer_format", "context", "data_type", "array_type", "array_name", "unit", "transform",
            "data_processing_id", "buffer_priority")

def _ai_entries(doc):
    """The usable entries of an array index document: objects with a string `path`; a text field
    (buffer_format, CURIEs, ...) that is present but no string counts as null. Other shapes are the
    schema's finding (array_index_valid)."""
    entries = doc.get("entries") if isinstance(doc, dict) else None
    return [{**e, "buffer_format": None, **{k: e[k] if isinstance(e[k], str) else None for k in _AI_TEXT if k in e}}
            for e in (entries if isinstance(entries, list) else [])
            if isinstance(e, dict) and isinstance(e.get("path"), str)]

def _rank(e):
    """The integer sorting_rank of an array-index entry, else None: an integer of any size, or an integral
    float (JSON Schema counts 2.0 as an integer). No float() of a huge integer (OverflowError)."""
    r = e.get("sorting_rank")
    if isinstance(r, bool):
        return None
    return r if isinstance(r, int) else int(r) if isinstance(r, float) and r.is_integer() else None

def p_array_index(ar, rule, rep, params):
    """signal-data.md / point-layout.md / chunked-layout.md / conformance.md, for every data_arrays
    and peaks table: the Parquet key-value metadata carries the array index under
    <entity_type>_array_index, valid against schema/array_index.json; its `prefix` names the layout
    (`point` or `chunk`) and the table has that group; every entry's path names a column under it and
    every column under it has an entry; all entries are of one layout family (all `point`, or all
    `chunk_*`; `index` entries belong to both); the entity index <entity_type>_index is the first
    column, an unsigned 64-bit integer, with buffer_format `index`, array_type MS:1003870 and
    data_type MS:1000522; a chunked table has exactly one chunk_start, chunk_end, chunk_encoding and
    chunk_values entry, the first three copying its identity (signal-data.md:131-133; a differing
    buffer_priority is a warning, sorting_rank is not copied: rank 1 is the one main axis); any other
    column MAY be an index array too (one value per entity: signal_order's); every entry's context is
    the table's entity_type, and each column has one
    entry whose whole path resolves; data_type / array_type / unit descend from MS:1000518 /
    MS:1000513 / UO:0000000 (a term the pinned snapshot lacks is an error when the archive declares
    that release or an older one, else cv_terms_exist's warning); data_type describes the stored
    values (chunked-layout.md: "the type in the array index MUST be the decoded array's real type");
    a time array (MS:1000595) is in minutes (UO:0000031) and a parallel time column (buffer_format
    index) a float64 (signal-data.md, Parallel time index); a data_processing_id names a data
    processing method of the index; a transform is a CURIE, one that names no transformation (no
    PSI-MS term under MS:1000572 or MS:1003901) a warning (conformance.md:56); an opaque transform (a descendant of
    MS:1000572 other than MS:1000576) is declared in neither the point layout nor on a chunked column
    other than chunk_transform (the physical type of a chunk_transform column and the identity of the
    axis's Numpress / grid entry are chunk_transform_columns'); MS:1003902 is not declared on
    chromatograms (an error) or wavelength spectra (a warning: wavelength-spectra.md points to null
    marking); a null-marked spectrum table has the model column in its metadata table (a warning:
    spectra.md lets the model be null). Footer + schema only; the nulls themselves are signal_order's."""
    sev = rule.get("severity", "error")
    schema, store = params.get("_schema"), params.get("_schema_store", {})
    isa, cv = params.get("_cv_isa", {}), params.get("_cv") or {}
    obsolete = params.get("_cv_obsolete") or set()
    known = lambda a: any(a in accs for accs in cv.values())
    methods = {v for v, _ in _index_ids(ar, {**params, "_schema": params.get("_index_schema")})[0].get("data_processing_method", [])
               if isinstance(v, str)}
    for t, name, fe in _tables_of(ar, SIGNAL_KINDS):
        ent, loc = fe["entity_type"], {"file": name}
        key = f"{ent}_array_index"
        raw = ar.footer(name, key)
        if raw is None:
            rep.add(rule, sev, f"{name}: no '{key}' in the Parquet key-value metadata — a signal table MUST "
                    f"carry its array index", loc)
            continue
        try:
            doc = json.loads(raw)
        except (ValueError, RecursionError) as e:
            rep.add(rule, sev, f"{name}:{key}: not valid JSON ({str(e)[:200] or 'nested too deeply'})", loc); continue
        if schema is not None:
            try:
                errs = sorted(_schema_validator(schema, store).iter_errors(doc), key=lambda e: list(map(str, e.path)))
            except RecursionError:                # untrusted JSON nested deeper than the validator recurses
                errs = []
                rep.add(rule, sev, f"{name}:{key}: nested too deeply to be the array index this specification defines", loc)
            for e in errs:
                rep.add(rule, sev, f"{name}:{key}: schema violation at "
                        f"{'/'.join(str(p) for p in e.path) or '(root)'}: {e.message[:300]}", loc)
        if not isinstance(doc, dict):
            continue
        prefix = doc.get("prefix") if isinstance(doc.get("prefix"), str) else None
        entries = _ai_entries(doc)
        if prefix not in ("point", "chunk"):
            rep.add(rule, sev, f"{name}:{key}: prefix {prefix!r} is no signal layout of this specification "
                    f"('point' or 'chunk')", loc)
            continue
        arrow = ar.pf(name).schema_arrow
        root = arrow.field(prefix).type if prefix in arrow.names else None
        if root is None or not pa.types.is_struct(root):
            rep.add(rule, sev, f"{name}: the array index declares the '{prefix}' layout but the table has no "
                    f"'{prefix}' group (top-level columns: {arrow.names})", loc)
            continue
        others = [n for n in arrow.names if n != prefix]
        if others:
            rep.add(rule, sev, f"{name}: top-level column(s) {others} beside the '{prefix}' group — a signal table uses "
                    f"exactly one layout, and every array is nested under its group", loc)
        children = [c.name for c in root]
        fmts = {e.get("buffer_format") for e in entries} - {"index", None}
        stray = sorted(fmts - ({"point"} if prefix == "point" else _CHUNK_FORMATS))
        if stray:
            rep.add(rule, sev, f"{name}:{key}: buffer_format {stray} in a '{prefix}' layout — the entries of a "
                    f"table are all 'point' or all 'chunk_*', the two MUST NOT be mixed", loc)
        by_column, first_at = {}, {}
        for i, e in enumerate(entries):
            path = e["path"]
            r = e.get("sorting_rank")
            if isinstance(r, (int, float)) and not isinstance(r, bool) and r <= 0 and e.get("array_type") != "MS:1003870":
                rep.add(rule, sev, f"{name}:{key}: entries/{i} ({path}) has sorting_rank {r if len(str(r)) < 25 else str(r)[:8] + f'... ({len(str(r))} characters)'} — rank 0 is the entity index", loc)
            head, _, rest = path.partition(".")
            col = rest.split(".")[0]
            if head != prefix or col not in children or _resolve_path(arrow, path) is None:
                rep.add(rule, sev, f"{name}:{key}: entries/{i}/path {path!r} names no column under '{prefix}'", loc)
            elif col in first_at:                 # array_index.json: "one entry per Parquet column"
                rep.add(rule, sev, f"{name}:{key}: entries/{i} ({path}) describes {prefix}.{col} again, after "
                        f"entries/{first_at[col]} — the array index has one entry per column", loc)
            else:
                by_column[col], first_at[col] = e, i
            ctx = e.get("context")
            if isinstance(ctx, str) and ctx != ent:   # array_index.json: "The entity type this array belongs to"
                rep.add(rule, sev, f"{name}:{key}: entries/{i} ({path}) has context {ctx!r} in the array index of "
                        f"a {ent} table — the context is the entity type the array belongs to", loc)
            for field, parent, cvs in (("data_type", "MS:1000518", ("MS",)), ("array_type", "MS:1000513", ("MS",)),
                                       ("unit", "UO:0000000", ("UO", "MS"))):
                v = e.get(field)
                if not isinstance(v, str):
                    continue
                code = v.split(":", 1)[0]
                if code not in cvs:
                    rep.add(rule, sev, f"{name}:{key}: entries/{i}/{field} {v!r} is no {' or '.join(cvs)} term — it "
                            f"must descend from {parent}", loc)
                elif known(v) and (v == parent or not _is_descendant(isa, v, parent)):
                    rep.add(rule, sev, f"{name}:{key}: entries/{i}/{field} {v!r} does not descend from {parent}"
                            + (" (it is that parent term itself)" if v == parent else ""), loc)
                elif not known(v) and code in cv and v not in obsolete and not _cv_release_unknown(ar, code, params):
                    rep.add(rule, sev, f"{name}:{key}: entries/{i}/{field} {v!r} is no term of the {code} release the "
                            f"archive declares, so it does not descend from {parent}", loc)
            if e.get("array_type") == "MS:1000595" and e.get("unit") != "UO:0000031":
                rep.add(rule, sev, f"{name}:{key}: entries/{i} ({path}) is a time array with unit "
                        f"{e.get('unit')!r} — time is expressed in minutes (UO:0000031)", loc)
            dp, tr = e.get("data_processing_id"), e.get("transform")
            if isinstance(dp, str) and dp not in methods:
                rep.add(rule, sev, f"{name}:{key}: entries/{i}/data_processing_id {dp!r} names no data processing "
                        f"method of this archive", loc)
            if isinstance(tr, str):
                opaque = tr not in _NULL_MARKING + ("MS:1000576",) and known(tr) and _is_descendant(isa, tr, "MS:1000572")
                if not CURIE.match(tr):           # array_index.json: "denoted as a CURIE from the PSI-MS controlled vocabulary"
                    rep.add(rule, sev, f"{name}:{key}: entries/{i} ({path}) declares the transform {tr!r}, which is "
                            f"no CURIE", loc)
                elif opaque and prefix == "point":
                    rep.add(rule, sev, f"{name}:{key}: entries/{i} ({path}) declares the transform {tr} in the point "
                            f"layout — point data MUST be stored as it is, without an obscuring transformation", loc)
                elif opaque and e["buffer_format"] != "chunk_transform" and not (
                        e["buffer_format"] == "chunk_values" and tr in _CHUNK_ENCODINGS):   # those name a chunk encoding, not judged
                    rep.add(rule, sev, f"{name}:{key}: entries/{i} ({path}) is a {e['buffer_format']} column with the "
                            f"opaque transform {tr} — a transformed array is stored in a chunk_transform column, and "
                            f"the untransformed entry is left without a transform", loc)
                elif not tr.startswith("MS:") or (known(tr) and not any(_is_descendant(isa, tr, t) for t in ("MS:1000572", "MS:1003901"))):
                    # a term the pinned snapshot lacks is cv_terms_exist's warning
                    rep.add(rule, "warning", f"{name}:{key}: entries/{i} ({path}) declares the transform {tr}, which names "
                            f"no transformation (no PSI-MS term under MS:1000572 binary data compression type or MS:1003901 "
                            f"zero intensity point trimming) — a conformant reader reports an unknown transform as an error", loc)
                # signal-data.md, Null marking: MUST NOT be applied to chromatograms or wavelength spectra; MS:1003901
                # alone only reads nulls as 0 (Null semantics: it MAY be used independently), and
                # wavelength-spectra.md itself points to null marking, so there it is a warning
                if tr == "MS:1003902" and ent in ("chromatogram", "wavelength_spectrum"):
                    rep.add(rule, "warning" if ent == "wavelength_spectrum" else sev, f"{name}:{key}: entries/{i} ({path}) "
                            f"declares the null-marking transform {tr} on a {ent} — null marking MUST NOT be applied to "
                            f"chromatograms or wavelength spectra", loc)
        for c in children:
            if c not in by_column:
                rep.add(rule, sev, f"{name}: column {prefix}.{c} has no array index entry — there MUST be one "
                        f"for each column", {"file": name, "column": f"{prefix}.{c}"})
        idx = f"{ent}_index"
        iloc = {"file": name, "column": f"{prefix}.{idx}"}
        if not children or children[0] != idx:
            rep.add(rule, sev, f"{name}: the first column under '{prefix}' is "
                    f"{children[0] if children else 'absent'!r} — it MUST be the entity index '{idx}'", iloc)
        elif root[0].type != pa.uint64():
            rep.add(rule, sev, f"{name}: {prefix}.{idx} is {root[0].type} — the entity index MUST be an unsigned "
                    f"64-bit integer", iloc)
        e = by_column.get(idx)
        if e is not None:
            got = {k: e.get(k) for k in ("buffer_format", "array_type", "data_type")}
            want = {"buffer_format": "index", "array_type": "MS:1003870", "data_type": "MS:1000522"}
            if got != want:
                rep.add(rule, sev, f"{name}:{key}: the entry of {prefix}.{idx} has {got}; the entity index has {want}", iloc)
        if prefix == "chunk":
            for bf in _CHUNK_ONCE:
                n = sum(e.get("buffer_format") == bf for e in entries)
                if n != 1:
                    rep.add(rule, sev, f"{name}:{key}: {n} entries with buffer_format '{bf}' — a chunked table "
                            f"MUST have exactly one", loc)
        # the physical shape a buffer format implies; chunk_start / chunk_end / chunk_encoding copy the
        # identity of the chunk_values entry; an opaque column names its transform (chunked-layout.md)
        types = {c.name: arrow_logical(str(c.type)) for c in root}
        values_e = next((e for e in entries if e["buffer_format"] == "chunk_values"), None)
        ident = ("context", "array_type", "array_name", "data_type", "unit", "data_processing_id")
        shapes = {"chunk_start": ("int", "uint", "float", "double"), "chunk_end": ("int", "uint", "float", "double"),
                  "chunk_values": ("list",), "chunk_secondary": ("list",), "chunk_transform": ("list", "struct"),
                  "point": ("int", "uint", "float", "double", "bool", "string")}
        ctypes = {c.name: c.type for c in root}
        for i, e in enumerate(entries):
            col = e["path"].partition(".")[2]
            if by_column.get(col) is not e:
                continue                          # names no column, or a second entry of one: reported above
            bf, got, dt = e["buffer_format"], types.get(col), e.get("data_type")
            if got and bf in shapes and got not in shapes[bf]:
                rep.add(rule, sev, f"{name}:{key}: entries/{i} ({e['path']}) is a {bf} column but holds {got} values "
                        f"(expected {' or '.join(shapes[bf])})", loc)
            elif bf in ("chunk_values", "chunk_secondary") and _is_list(ctypes[col]) and _is_list(ctypes[col].value_type):
                rep.add(rule, sev, f"{name}:{key}: entries/{i} ({e['path']}) is a {bf} column of nested lists "
                        f"({ctypes[col]}) — a chunk holds one list of the array's values (chunked-layout.md, Column "
                        f"naming rules; the chunked layout has a single chunking dimension)", loc)
            elif bf == "index" and e.get("array_type") == "MS:1000595" and (got != "double" or dt != "MS:1000523"):
                rep.add(rule, sev, f"{name}:{key}: entries/{i} ({e['path']}) is a parallel time column of {ctypes[col]} "
                        f"with data_type {dt!r} — it MUST be stored as a scalar float64 (MS:1000523)", loc)
            elif bf in ("point", "chunk_start", "chunk_end", "chunk_values", "chunk_secondary") and not _type_fits(dt, ctypes[col]):
                rep.add(rule, sev, f"{name}:{key}: entries/{i} ({e['path']}) declares data_type {dt} but stores "
                        f"{_unwrap(ctypes[col])} values — the type in the array index is the array's real type", loc)
            if bf == "chunk_transform" and not e.get("transform"):
                rep.add(rule, sev, f"{name}:{key}: entries/{i} ({e['path']}) is a chunk_transform column without a "
                        f"transform — the entry MUST name it", loc)
            if values_e is not None and bf in ("chunk_start", "chunk_end", "chunk_encoding"):
                diff = [k for k in ident if e.get(k) != values_e.get(k)]
                if diff:
                    rep.add(rule, sev, f"{name}:{key}: entries/{i} ({e['path']}) differs from the chunk_values entry in "
                            f"{diff} — the {bf} entry of the chunked axis copies those fields of chunk_values", loc)
                if e.get("buffer_priority") != values_e.get("buffer_priority"):   # copied too; the sentence has no keyword
                    rep.add(rule, "warning", f"{name}:{key}: entries/{i} ({e['path']}) has buffer_priority "
                            f"{e.get('buffer_priority')!r}, the chunk_values entry {values_e.get('buffer_priority')!r} — the "
                            f"{bf} entry copies all fields of chunk_values except path, transform and buffer_format", loc)
        if ent == "spectrum" and any(e.get("transform") == "MS:1003902" for e in by_column.values()):
            meta = "spectra_metadata"
            if ar.has_file(meta) and not any(c.startswith("polynomial_delta_coordinate_interpolation") for c in ar.pf(meta).schema_arrow.names):
                rep.add(rule, "warning", f"{name}: the array index declares MS:1003902 (null-marking interpolation) but "
                        f"{ar._fname(meta)} has no polynomial_delta_coordinate_interpolation_parameters column for "
                        f"the model of each entry (signal-data.md: it MUST be stored; spectra.md: it MAY be null)", loc)

def _np(arr):
    """(values, valid mask) of an Arrow numeric array as numpy; nulls hold 0. Unsigned integers stay
    unsigned (uint64), so values above 2^63 do not wrap."""
    valid = ~pc.is_null(arr).to_numpy(zero_copy_only=False)
    if pa.types.is_dictionary(arr.type):
        arr = arr.dictionary_decode()
    if pa.types.is_integer(arr.type):
        arr = arr.cast(pa.uint64() if pa.types.is_unsigned_integer(arr.type) else pa.int64(), safe=False)
    elif pa.types.is_boolean(arr.type):
        arr = arr.cast(pa.int8())
    return pc.fill_null(arr, 0).to_numpy(zero_copy_only=False), valid

# chunk encodings this specification defines; the last two store the axis in a chunk_transform
# column and leave chunk_values empty (chunked-layout.md, Chunk encodings)
_CHUNK_ENCODINGS = ("MS:1000576", "MS:1003089", "MS:1002312", "MS:1003826")
_ENCODED_ELSEWHERE = ("MS:1002312", "MS:1003826")

def _check_chunk_encodings(ar, rule, rep, sev, name, entries, fields, declared):
    """The chunk_encoding column holds a CURIE in every row; an encoding the specification does not
    define is a warning (a conformant reader reports it as an error); rows encoded with MS-Numpress
    linear or the grid encoding have an empty chunk_values list (MS-Numpress linear: "MUST be an empty
    list", so a null one is reported too; the grid text states no MUST for it), and the array index
    declares a chunk_transform entry with that transform (`declared`: every entry, an encrypted
    column's too). chunk_values is read only when such rows exist, LIST_BATCH rows at a time."""
    path = lambda bf: next((e["path"] for e in entries if e.get("buffer_format") == bf and e.get("path") in fields), None)
    enc, vals = path("chunk_encoding"), path("chunk_values")
    if not enc or arrow_logical(fields[enc]) != "string":
        if enc:
            rep.add(rule, sev, f"{name}: {enc} is {fields[enc]} — chunk_encoding always holds a CURIE string",
                    {"file": name, "column": enc})
        return
    seen, nulls, filled, offset, first = set(), 0, 0, 0, None
    for (e,) in ar.iter_batches(name, enc):
        e = e.cast(pa.string())
        nulls += e.null_count
        seen.update(pc.unique(e.drop_null()).to_pylist())
    if vals and arrow_logical(fields[vals]) == "list" and seen.intersection(_ENCODED_ELSEWHERE):
        for e, v in ar.iter_batches(name, enc, vals, batch_size=LIST_BATCH):
            e = e.cast(pa.string())
            elsewhere = pc.fill_null(pc.is_in(e, value_set=pa.array(_ENCODED_ELSEWHERE)), False).to_numpy(zero_copy_only=False)
            numpress = pc.fill_null(pc.equal(e, "MS:1002312"), False).to_numpy(zero_copy_only=False)
            bad = (elsewhere & (pc.fill_null(pc.list_value_length(v), 0).to_numpy(zero_copy_only=False) > 0)) \
                | (numpress & pc.is_null(v).to_numpy(zero_copy_only=False))
            if bad.any() and first is None:
                first = offset + int(np.argmax(bad))
            filled += int(bad.sum()); offset += len(e)
    loc = {"file": name, "column": enc}
    if nulls:
        rep.add(rule, sev, f"{name}: {enc} is null in {nulls} row(s) — every chunk states how its values are encoded", loc)
    for v in sorted(seen):
        if not CURIE.match(v):
            rep.add(rule, sev, f"{name}: {enc} holds {v!r}, not a CURIE", loc)
        elif v not in _CHUNK_ENCODINGS:
            rep.add(rule, "warning", f"{name}: {enc} holds {v}, a chunk encoding this specification does not "
                    f"define — a conformant reader reports an unknown encoding as an error", loc)
        elif v in _ENCODED_ELSEWHERE and not any(e.get("buffer_format") == "chunk_transform" and e.get("transform") == v
                                                 for e in declared):
            rep.add(rule, sev, f"{name}: chunks are encoded with {v} but the array index has no chunk_transform "
                    f"entry with that transform for the column that holds them", loc)
    if filled:
        rep.add(rule, sev, f"{name}: {filled} chunk(s) encoded with {' / '.join(_ENCODED_ELSEWHERE)} have a non-empty "
                f"(or, MS-Numpress linear, a null) {vals}, first at row {first} — it MUST be an empty list there",
                {"file": name, "row": first})

def _runs(g):
    """(bounds, run of each element) of the runs of equal values of g: bounds holds each run's start and len(g)."""
    off = np.append(np.flatnonzero(np.concatenate(([True], g[1:] != g[:-1]))), len(g)) if len(g) else np.zeros(1, np.int64)
    return off, np.repeat(np.arange(len(off) - 1), np.diff(off))

def _entity_windows(ar, name, cols):
    """`cols` (the first an integer key) streamed as numpy lists [key, values, valid, values, valid, ...,
    row numbers] that hold whole runs of equal key only: the run still open at the end of a batch goes
    on in the next one. Rows with a null key are left out.
    ponytail: a run is held whole (one entity's points, a few MB)."""
    carry, offset = None, 0
    for arrs in ar.iter_batches(name, *cols):
        g, gok = _np(arrs[0])
        cur = [g] + [v for a in arrs[1:] for v in _np(a)] + [np.arange(offset, offset + len(g))]
        offset += len(g)
        cur = [c[gok] for c in cur]
        if carry is not None:
            cur = [np.concatenate((c, d)) for c, d in zip(carry, cur)]
        g = cur[0]
        other = np.flatnonzero(g != g[-1]) if len(g) else []
        cut = int(other[-1]) + 1 if len(other) else 0
        carry = [c[cut:] for c in cur]
        if cut:
            yield [c[:cut] for c in cur]
    if carry is not None and len(carry[0]):
        yield carry

def _tally(t, mask, ids):
    """Add the True of `mask` to t = [count, first id]."""
    k = int(mask.sum())
    if k:
        t[1] = t[1] if t[0] else int(ids[int(np.argmax(mask))])
        t[0] += k

def _run3(z, r, n):
    """Per array (r: the array of each element, n arrays): three True of z in a row within it."""
    out = np.zeros(n, bool)
    if len(z) > 2:
        out[r[2:][z[2:] & z[1:-1] & z[:-2] & (r[2:] == r[:-2])]] = True
    return out

def _null_pairs(n, off):
    """signal-data.md:412-414 over arrays laid end to end (null mask n, array bounds off): per array, True
    when it holds an unpaired null that is neither its first nor its last null, a null pair at its start
    or end (a region bounded by nulls that holds no value), or only one or two nulls. Runs of three or
    more are the run check's. An unpaired null that is the first or last null passes wherever it sits
    (the prose; the find_pairs example rejects one away from the array's ends)."""
    ln = np.diff(off)
    bad = np.zeros(len(ln), bool)
    if not n.any():
        return bad
    r = np.repeat(np.arange(len(ln)), ln)
    head, tail = np.zeros(len(n), bool), np.zeros(len(n), bool)
    head[off[:-1][ln > 0]] = True; tail[off[1:][ln > 0] - 1] = True
    S = np.flatnonzero(n & ~(np.concatenate(([False], n[:-1])) & ~head))
    E = np.flatnonzero(n & ~(np.concatenate((n[1:], [False])) & ~tail))
    L, a = E - S + 1, r[S]
    first, last = np.concatenate(([True], a[1:] != a[:-1])), np.concatenate((a[1:] != a[:-1], [True]))
    at_start, at_end = S == off[a], E == off[a + 1] - 1
    bad[a[((L == 1) & ~first & ~last) | ((L == 2) & (at_start | at_end)) | (at_start & at_end & (L < 3))]] = True
    return bad

def _null_marking_point(ar, rule, rep, sev, name, ent, idx, axis_e, entries, fields, note):
    """Point layout, per entity (signal-data.md, Null marking / Decoding null pairs / Null semantics): an
    entity whose rank-1 axis is null in some rows and set in others is null-marked; the axis entry then
    MUST carry MS:1003902 (and null marking MUST NOT be applied to chromatograms). Its nulls pair up
    (:412-414): an unpaired null only as the entity's first or last null, no pair at its start or end, no
    run of three or more, and, when the table has no other array of the axis's type, no entity of one or
    two nulls only. In a table whose axis declares MS:1003902, an intensity array (MS:1000515) with values
    in a null-marked entity MUST carry MS:1003901 (:509-510) and holds no three stored zeros in a row there
    (:291 "If null marking is used zero run stripping MUST be used"; a stripped run keeps two zeros);
    three in a row once its nulls are read as 0 (MS:1003901, or a null axis: :504-510) is a warning, as
    the stripping example (:264-266) lets a null break a run. An array null throughout an entity is one
    that entity does not use (of several arrays of one type only one SHOULD be non-null). Nothing is read
    when the footer statistics count no null in the axis. Streamed per entity; an unsorted index splits
    an entity, and each run is judged alone. Returns the number of null-marked entities."""
    axis, marked = axis_e["path"], axis_e.get("transform") == "MS:1003902"
    st = [c for c in ar.chunks(name) if c.path_in_schema == axis]
    if len(st) == ar.pf(name).metadata.num_row_groups and all(
            c.is_stats_set and c.statistics.has_null_count and not c.statistics.null_count for c in st):
        return 0
    ints = [e for e in entries if marked and e["buffer_format"] == "point" and e.get("array_type") == "MS:1000515"
            and arrow_logical(fields[e["path"]]) in ("double", "float", "int", "uint")]
    alt = any(e["path"] != axis and e["buffer_format"] == "point" and e.get("array_type") == axis_e.get("array_type")
              for e in entries)
    nm, pairs = [0, None], [0, None]
    notr, stored, read0 = ([[0, None] for _ in ints] for _ in range(3))
    for w in _entity_windows(ar, name, [idx, axis] + [e["path"] for e in ints]):
        g, n, rows = w[0], ~w[2], w[-1]
        off, r = _runs(g)
        A, ids = len(off) - 1, g[off[:-1]]
        hv, hn = np.bincount(r[~n], minlength=A) > 0, np.bincount(r[n], minlength=A) > 0
        partial = hv & hn
        judged = partial if alt else hn
        _tally(nm, partial, ids)
        _tally(pairs, _null_pairs(n, off) & judged, ids)
        if len(n) > 2:
            note("nulls", n[2:] & n[1:-1] & n[:-2] & (r[2:] == r[:-2]) & judged[r[2:]], rows[2:],
                 f"{axis} holds a run of three or more nulls, which null marking MUST NOT produce")
        for j, e in enumerate(ints):
            x, ok, t1901 = w[3 + 2 * j], w[4 + 2 * j], e.get("transform") == "MS:1003901"
            used = partial & (np.bincount(r[ok], minlength=A) > 0)
            if not t1901:
                _tally(notr[j], used, ids)
            z = ok & (x == 0)
            s3 = _run3(z, r, A) & used
            _tally(stored[j], s3, ids)
            _tally(read0[j], _run3(z | (~ok & (n | t1901)), r, A) & used & ~s3, ids)
    entr = lambda k: f"{k} null-marked entr{'y' if k == 1 else 'ies'}"
    loc = {"file": name, "column": axis}
    if nm[0] and not marked:
        rep.add(rule, sev, f"{name}: {axis} holds nulls within {nm[0]} entr{'y' if nm[0] == 1 else 'ies'} (null marking) but "
                f"its array index entry declares the transform {axis_e.get('transform')!r} — " + ("null marking MUST NOT be "
                "applied to chromatograms" if ent == "chromatogram" else "a null-marked sorting array MUST carry MS:1003902"), loc)
    if pairs[0]:
        rep.add(rule, sev, f"{name}: {axis} holds an unpaired null that is neither the first nor the last null of its entry, "
                f"a null pair at the start or end of the entry, or only nulls, in {pairs[0]} entr{'y' if pairs[0] == 1 else 'ies'} "
                f"(e.g. {ent} {pairs[1]}) — unpaired nulls MAY appear only as the first or last null of an array, and writers "
                f"MUST NOT emit a region bounded by nulls that contains no non-null values", loc)
    for e, a, b, c in zip(ints, notr, stored, read0):
        l = {"file": name, "column": e["path"]}
        if a[0]:
            rep.add(rule, sev, f"{name}: {e['path']} holds values within {entr(a[0])} but declares the transform "
                    f"{e.get('transform')!r} — a null-marked intensity array MUST carry MS:1003901", l)
        if b[0]:
            rep.add(rule, sev, f"{name}: {e['path']} holds three or more zeros in a row within {entr(b[0])} (e.g. {ent} "
                    f"{b[1]}) — if null marking is used zero run stripping MUST be used", l)
        if c[0]:
            rep.add(rule, "warning", f"{name}: {e['path']} holds three or more zeros in a row within {entr(c[0])} (e.g. {ent} "
                    f"{c[1]}) once its nulls are read as 0 — if null marking is used zero run stripping MUST be used (a "
                    f"warning: the stripping example of signal-data.md lets a null break a run)", l)
    return nm[0]

def _null_marking_chunk(ar, rule, rep, sev, name, ent, entries, fields):
    """Chunked layout: the same statements per chunk (signal-data.md:415-416, each chunk's value array is
    decodable on its own). A chunk whose chunk_values list holds nulls and values is null-marked: the
    chunk_values entry MUST carry MS:1003902; the nulls of a chunk's value array (chunk_start in front
    unless the list opens with a null and a value; MS:1000576 / MS:1003089 rows) pair up as in the point
    layout (runs of three are chunk_contents'). In a table that declares MS:1003902, an intensity
    chunk_secondary list with values in such a chunk MUST carry MS:1003901 and holds no three stored zeros
    in a row (three once its nulls are read as 0, with MS:1003901: a warning). Read only when the footer
    counts nulls in the chunk_values leaf (an empty list counts there too) or has no count. Returns the
    number of null-marked chunks.
    ponytail: per chunk, not per entity — a zero run split by a chunk boundary passes."""
    ve = next((e for e in entries if e["buffer_format"] == "chunk_values" and arrow_logical(fields[e["path"]]) == "list"), None)
    if ve is None:
        return 0
    nulls = {c.path_in_schema.split(".list.")[0] for c in ar.chunks(name)
             if not (c.is_stats_set and c.statistics.has_null_count) or c.statistics.null_count}
    if ve["path"] not in nulls:
        return 0
    marked = ve.get("transform") == "MS:1003902"
    group = ar.pf(name).schema_arrow.field("chunk").type
    ints = [e for e in entries if marked and e["buffer_format"] == "chunk_secondary" and e.get("array_type") == "MS:1000515"
            and arrow_logical(fields[e["path"]]) == "list"
            and _value_class(group.field(e["path"].split(".", 1)[1]).type)[0] in ("int", "float")]
    enc = next((e["path"] for e in entries if e["buffer_format"] == "chunk_encoding"
                and arrow_logical(fields[e["path"]]) == "string"), None)
    cols = [ve["path"]] + ([enc] if enc else []) + [e["path"] for e in ints]
    nm, pairs, offset = [0, None], [0, None], 0
    notr, stored, read0 = ([[0, None] for _ in ints] for _ in range(3))
    for arrs in ar.iter_batches(name, *cols, batch_size=LIST_BATCH):
        R = len(arrs[0]); rows = np.arange(offset, offset + R); offset += R
        ln = pc.fill_null(pc.list_value_length(arrs[0]), 0).to_numpy(zero_copy_only=False).astype(np.int64)
        ok = pc.is_valid(pc.list_flatten(arrs[0])).to_numpy(zero_copy_only=False)
        off = np.concatenate(([0], np.cumsum(ln)))
        r = np.repeat(np.arange(R), ln)
        part = (np.bincount(r[~ok], minlength=R) > 0) & (np.bincount(r[ok], minlength=R) > 0)
        _tally(nm, part, rows)
        if enc:
            codes = arrs[1].cast(pa.string()).to_numpy(zero_copy_only=False)
            okp = np.append(ok, [False, False])
            pre = ~((ln >= 2) & ~okp[off[:-1]] & okp[off[:-1] + 1])
            _tally(pairs, _null_pairs(np.insert(~ok, off[:-1][pre], False), np.concatenate(([0], np.cumsum(ln + pre))))
                   & ((codes == "MS:1000576") | (codes == "MS:1003089")), rows)
        for j, (e, a) in enumerate(zip(ints, arrs[2 if enc else 1:])):
            v, iok, ioff = _list_flat(a)
            ir, t1901 = np.repeat(np.arange(R), np.diff(ioff)), e.get("transform") == "MS:1003901"
            used = part & (np.bincount(ir[iok], minlength=R) > 0)
            if not t1901:
                _tally(notr[j], used, rows)
            z = iok & (v == 0)
            s3 = _run3(z, ir, R) & used
            _tally(stored[j], s3, rows)
            if t1901:
                _tally(read0[j], _run3(z | ~iok, ir, R) & used & ~s3, rows)
    loc = {"file": name, "column": ve["path"]}
    if nm[0] and not marked:
        rep.add(rule, sev, f"{name}: {ve['path']} holds nulls in {nm[0]} chunk(s) (null marking) but its array "
                f"index entry declares the transform {ve.get('transform')!r} — " + ("null marking MUST NOT be applied "
                "to chromatograms" if ent == "chromatogram" else "a null-marked sorting array MUST carry MS:1003902"), loc)
    if pairs[0]:
        rep.add(rule, sev, f"{name}: the value array of {pairs[0]} chunk(s) (first at row {pairs[1]}; chunk_start in front) "
                f"holds an unpaired null that is neither its first nor its last null, a null pair at its start or end, or only "
                f"nulls — unpaired nulls MAY appear only as the first or last null of an array, and writers MUST NOT emit a "
                f"region bounded by nulls that contains no non-null values, in each chunk's value array as well", loc)
    for e, a, b, c in zip(ints, notr, stored, read0):
        l = {"file": name, "column": e["path"]}
        if a[0]:
            rep.add(rule, sev, f"{name}: {e['path']} holds values in {a[0]} null-marked chunk(s) but declares the transform "
                    f"{e.get('transform')!r} — a null-marked intensity array MUST carry MS:1003901", l)
        if b[0]:
            rep.add(rule, sev, f"{name}: {e['path']} holds three or more zeros in a row in {b[0]} null-marked chunk(s) (first "
                    f"at row {b[1]}) — if null marking is used zero run stripping MUST be used", l)
        if c[0]:
            rep.add(rule, "warning", f"{name}: {e['path']} holds three or more zeros in a row in {c[0]} null-marked chunk(s) "
                    f"(first at row {c[1]}) once its nulls are read as 0 — if null marking is used zero run stripping MUST be "
                    f"used (a warning: the stripping example of signal-data.md lets a null break a run)", l)
    return nm[0]

def _trimming_recorded(ar, rule, rep, name, ent, arrays, isa):
    """signal-data.md:217-220 zero run stripping "SHOULD be marked in the data processing method using the
    MS:1003901 term", and :291 null marking implies it: a table with null-marked entries warns when no data
    processing method its axis and intensity arrays resolve to (data_processing.md:81: the array index
    entry's data_processing_id, else the entity's metadata row's, else the run's default) carries
    MS:1003901 or a child.
    ponytail: the union of the methods the arrays may resolve to — an entity that overrides a method
    carrying the term with one that does not passes."""
    dpl = _dig(ar.index or {}, "metadata.data_processing_method_list")
    lst = lambda v: v if isinstance(v, list) else []
    marked = {d.get("id") for d in lst(dpl) if isinstance(d, dict) for m in lst(d.get("methods")) if isinstance(m, dict)
              for p in lst(m.get("parameters")) if isinstance(p, dict) and isinstance(p.get("accession"), str)
              and _is_descendant(isa, p["accession"], "MS:1003901")}
    ids = {e.get("data_processing_id") for e in arrays}
    if None in ids:
        ids.add(_dig(ar.index or {}, "metadata.run.default_data_processing_id"))
        meta = f"{ENTITY_TABLE.get(ent, '')}_metadata"
        if has(ar, meta, "data_processing_id") and arrow_logical(ar.fields(meta)["data_processing_id"]) == "string":
            for (c,) in ar.iter_batches(meta, "data_processing_id"):
                ids.update(pc.unique(c.cast(pa.string()).drop_null()).to_pylist())
    ids.discard(None)
    if not ids & marked:
        rep.add(rule, "warning", f"{name}: entries are null-marked, but no data processing method they resolve to "
                f"({', '.join(sorted(map(str, ids))) or 'none'}) carries MS:1003901 (zero intensity point trimming) — null "
                f"marking implies zero run stripping, which SHOULD be marked in the data processing method with MS:1003901",
                {"file": name})

def _close(a, b):
    """Elementwise as math.isclose(a, b, rel_tol=1e-6, abs_tol=1e-12): an infinity is close to itself only, NaN to nothing."""
    with np.errstate(invalid="ignore", over="ignore"):
        d = np.abs(a - b)
        return (a == b) | (np.isfinite(d) & (d <= np.maximum(1e-6 * np.maximum(np.abs(a), np.abs(b)), 1e-12)))

def _index_column(ar, rule, rep, sev, name, ent, idx, e):
    """An index array (buffer_format index) other than the entity index holds one value per entity:
    signal-data.md:119 "The index value is the same across the entire entry for a single entity" (no
    keyword): a warning in both layouts. The parallel time column (array_type MS:1000595) "MUST
    store the first scan start time associated with that entity" (:187-189): one value per entity (an
    error in both layouts), equal (math.isclose, rel_tol 1e-6) to the entity's first or earliest
    scan_start_time in its scans table, or, without one, to the metadata table's `time`; an entity the
    reference table does not time is not compared. Streamed per entity; the reference times are
    O(entities) numpy. A column that is not numeric is not checked (info)."""
    path, fields = e["path"], ar.fields(name)
    loc = {"file": name, "column": path}
    if arrow_logical(fields[path]) not in ("double", "float", "int", "uint", "bool"):
        rep.add(rule, "info", f"{name}: {path} (buffer_format index) holds {fields[path]} values; whether it holds one value "
                f"per entity is not checked", loc)
        return
    time, ref, table = e.get("array_type") == "MS:1000595", None, ENTITY_TABLE.get(ent, "")
    if time:
        ref = next(((t, k, c) for t, k, c in ((f"{table}_metadata_scans", "source_index", "scan_start_time"),
                                              (f"{table}_metadata", "index", "time"))
                    if has(ar, t, k) and has(ar, t, c) and arrow_logical(ar.fields(t)[k]) in ("int", "uint")
                    and arrow_logical(ar.fields(t)[c]) in ("double", "float", "int", "uint")), None)
    if ref is not None:
        parts = []
        for k, v, vok, _ in _entity_windows(ar, ref[0], [ref[1], ref[2]]):
            k, v = k[vok], v[vok].astype(np.float64)
            if len(k):
                o = _runs(k)[0][:-1]
                parts.append((k[o], v[o], np.minimum.reduceat(v, o)))
        if parts:
            rid, rfirst, rleast = (np.concatenate([p[i] for p in parts]) for i in range(3))
            if (rid[1:] <= rid[:-1]).any():       # an unsorted source_index: one first / least time per id
                o = np.argsort(rid, kind="stable"); rid, rfirst, rleast = rid[o], rfirst[o], rleast[o]
                u = np.flatnonzero(np.concatenate(([True], rid[1:] != rid[:-1])))
                rid, rfirst, rleast = rid[u], rfirst[u], np.minimum.reduceat(rleast, u)
            gdt = np.uint64 if arrow_logical(fields[idx]) == "uint" else np.int64
            if rid.dtype != gdt:                  # keys the entity index cannot hold match nothing
                m = rid >= 0 if gdt is np.uint64 else rid <= np.iinfo(np.int64).max
                rid, rfirst, rleast = rid[m].astype(gdt), rfirst[m], rleast[m]
            ref = ref if len(rid) else None
        else:
            ref = None
    varies, wrong = [0, None], [0, None, None, None]
    for g, x, ok, _ in _entity_windows(ar, name, [idx, path]):
        off, r = _runs(g)
        A, ids = len(off) - 1, g[off[:-1]]
        neq = x[1:] != x[:-1]
        if x.dtype.kind == "f":
            neq &= ~(np.isnan(x[1:]) & np.isnan(x[:-1]))
        v = np.zeros(A, bool)
        v[r[1:][(r[1:] == r[:-1]) & ((ok[1:] != ok[:-1]) | (ok[1:] & ok[:-1] & neq))]] = True
        _tally(varies, v, ids)
        if ref is not None:
            pos = np.minimum(np.searchsorted(rid, ids), len(rid) - 1)
            xf, okf = x[off[:-1]].astype(np.float64), ok[off[:-1]]
            bad = (rid[pos] == ids) & ~v & ~(okf & (_close(xf, rfirst[pos]) | _close(xf, rleast[pos])))
            if bad.any() and not wrong[0]:
                k = int(np.argmax(bad))
                wrong[1:] = [int(ids[k]), float(xf[k]) if okf[k] else None, float(rfirst[pos[k]])]
            wrong[0] += int(bad.sum())
    n_ = lambda k: f"{k} {ent} entr{'y' if k == 1 else 'ies'}"
    if varies[0] and time:
        rep.add(rule, sev, f"{name}: {path} varies within {n_(varies[0])} (e.g. {ent} {varies[1]}) — the parallel time column "
                f"holds one value, the entity's first scan start time, across its whole entry", loc)
    elif varies[0]:
        rep.add(rule, "warning", f"{name}: {path} (buffer_format index) varies within {n_(varies[0])} (e.g. {ent} "
                f"{varies[1]}) — an index array holds the same value across the entire entry of an entity", loc)
    if wrong[0]:
        rep.add(rule, sev, f"{name}: {path} differs from the first scan start time of {n_(wrong[0])}; {ent} {wrong[1]} holds "
                f"{wrong[2]}, {ar._fname(ref[0])}.{ref[2]} gives {wrong[3]} — the column MUST store the entity's first scan "
                f"start time", loc)

def _chunk_ranked(ar, rule, rep, name, idx, entries, declared, fields, note):
    """Chunked layout, conformance.md:69-70, for the chunk_secondary lists with a sorting rank >= 1: per
    point, each is non-decreasing within runs of equal values of the entity index and of the arrays of
    strictly lower rank (another ranked list, or the main axis when chunk_values has a lower rank).
    Ties of the main axis are read exactly from the stored values (MS:1000576: equal values, MS:1003089:
    a difference of 0); a tie spans neither a null nor a chunk (chunk_end < the next chunk_start). In
    chunks of another encoding (lossy MS-Numpress / grid, or unknown) the lists ranked above the axis are
    not checked (info). A list ranked above one that cannot be read is not checked; a list that is not
    numeric is not ordered (info). DATA_SCAN, LIST_BATCH rows at a time; nothing is read without a
    ranked list.
    ponytail: a chunk whose ranked lists differ in length from each other or from the axis is skipped
    (signal_order / chunk_contents report the lengths)."""
    group = ar.pf(name).schema_arrow.field("chunk").type
    num = lambda p: p in fields and arrow_logical(fields[p]) == "list" and \
        _value_class(group.field(p.split(".", 1)[1]).type)[0] in ("int", "float")
    decl = [e for e in declared if e.get("buffer_format") in ("chunk_values", "chunk_secondary", "chunk_transform")
            and (_rank(e) or 0) >= 1]
    ranked = sorted((_rank(e), e["path"]) for e in decl if e["buffer_format"] == "chunk_secondary" and e["path"] in fields)
    for r_, p in ranked:
        if not num(p):
            rep.add(rule, "info", f"{name}: {p} has sorting rank {r_} but holds {fields[p]} values; its order is not checked",
                    {"file": name, "column": p})
    one = lambda bf: next((e["path"] for e in entries if e["buffer_format"] == bf), None)
    ve, se, ee = next((e for e in decl if e["buffer_format"] == "chunk_values"), None), one("chunk_start"), one("chunk_encoding")
    usable = ve is not None and num(ve["path"]) and se and ee and arrow_logical(fields[ee]) == "string" \
        and arrow_logical(fields[se]) in ("double", "float", "int", "uint")
    seen = {p for _, p in ranked if num(p)} | ({ve["path"]} if usable else set())
    gap = min((_rank(e) for e in decl if e["path"] not in seen), default=None)
    ranked = [(r_, p) for r_, p in ranked if num(p) and (gap is None or r_ <= gap)]
    if not ranked:
        return
    ra = _rank(ve) if usable else None
    axis = ra is not None and any(r_ > ra for r_, _ in ranked)
    cols = [idx] + ([ve["path"], se, ee] if axis else []) + [p for _, p in ranked]
    rk = [0] + ([ra] if axis else []) + [r_ for r_, _ in ranked]
    names, K, k0 = [idx] + ([ve["path"]] if axis else []) + [p for _, p in ranked], len(rk), 2 if axis else 1
    above = [i for i, (r_, _) in enumerate(ranked) if axis and r_ > ra]
    lower = [[0] + [j for j in range(1, K) if rk[j] < rk[k]] + [k] for k in range(K)]
    take = lambda a, p: a[p] if len(a) else np.zeros(len(p), a.dtype)
    carry, offset, base, skipped = {}, 0, 0, 0
    for arrs in ar.iter_batches(name, *cols, batch_size=LIST_BATCH):
        R = len(arrs[0]); rows = np.arange(offset, offset + R); offset += R
        g, gok = _np(arrs[0])
        lists = [_list_flat(a) for a in arrs[k0 + (2 if axis else 0):]]
        lens = np.vstack([np.diff(o) for _, _, o in lists])
        L = lens.max(axis=0)
        if axis:
            v, ok, off = _list_flat(arrs[1])
            s, s_ok = _np(arrs[2])
            codes = arrs[3].cast(pa.string()).to_numpy(zero_copy_only=False)
            known, delta = (codes == "MS:1000576") | (codes == "MS:1003089"), codes == "MS:1003089"
            ln = np.diff(off); okp = np.append(ok, [False, False])
            pre = ~((ln >= 2) & ~okp[off[:-1]] & okp[off[:-1] + 1])   # chunk_start in front (chunked-layout.md:146-149)
            x = np.insert(v.astype(np.float64), off[:-1][pre], s[pre].astype(np.float64))
            okx = np.insert(ok, off[:-1][pre], s_ok[pre])
            n = ln + pre
            offx = np.concatenate(([0], np.cumsum(n)))
            head = np.zeros(len(x), bool); head[offx[:-1][n > 0]] = True
            follows = okx & np.concatenate(([False], okx[:-1])) & ~head
            tie = follows & np.where(np.repeat(delta, n), x == 0, x == np.concatenate(([np.nan], x[:-1])))
            aid = base + np.cumsum(~tie); base = int(aid[-1]) if len(aid) else base
            skipped += int((~known & gok & (lens[above] > 0).any(axis=0)).sum())
            L = np.where(known, n, L)
        Ls = np.where(gok & ((lens == L) | (lens == 0)).all(axis=0), L, 0)
        rr = np.repeat(np.arange(R), Ls)
        within = np.arange(len(rr)) - np.repeat(np.cumsum(Ls) - Ls, Ls)
        cv, cok = [g[rr]], [np.ones(len(rr), bool)]
        if axis:
            px = np.where(known[rr], offx[rr] + within, 0)
            cv.append(aid[px]); cok.append(known[rr] & okx[px])
        for (lv, lok, lo), ll in zip(lists, lens):
            use = ll[rr] == Ls[rr]
            p = np.where(use, lo[rr] + within, 0)
            cv.append(take(lv, p)); cok.append(use & take(lok, p))
        rws = rows[rr]
        for k in range(k0, K):
            if cv[k].dtype.kind == "f":                 # counted per chunk
                u = np.unique(rws[cok[k] & np.isnan(cv[k])])
                note(f"nan {names[k]}", np.ones(len(u), bool), u, f"{names[k]} holds NaN, which has no place in a sorted order")
            ix = np.flatnonzero(np.logical_and.reduce([cok[j] for j in lower[k]]))
            cur, r = [cv[j][ix] for j in lower[k]], rws[ix]
            if k in carry and len(ix):
                cur = [np.concatenate(([c], u)) for c, u in zip(carry[k][0], cur)]; r = np.concatenate(([carry[k][1]], r))
            if len(ix):
                carry[k] = ([cv[j][ix[-1]] for j in lower[k]], int(rws[ix[-1]]))
            if len(r) > 1:
                same = np.logical_and.reduce([c[1:] == c[:-1] for c in cur[:-1]])
                u = np.unique(r[1:][same & (cur[-1][1:] < cur[-1][:-1])])
                note(names[k], np.ones(len(u), bool), u, f"{names[k]} (sorting rank {rk[k]}) decreases within an entity")
    if skipped:
        rep.add(rule, "info", f"{name}: {skipped} chunk(s) encode the main axis with neither MS:1000576 nor MS:1003089; the order "
                f"of {', '.join(names[k0 + i] for i in above)} within ties of the axis is not checked there", {"file": name})

def p_signal_order(ar, rule, rep, params):
    """conformance.md, Semantic, for every data_arrays and peaks table, with the columns the array
    index names: the entity index is stored in ascending order (so the rows of an entity are
    contiguous); each array with sorting rank n >= 1 is non-decreasing within runs of equal values of
    the arrays of lower rank (arrays of one rank are each checked against the lower ranks only; one
    ranked above an array that cannot be read is not checked) — point columns here, ranked
    chunk_secondary lists in _chunk_ranked; in the chunked layout a chunk has numeric, non-null bounds
    with chunk_start <= chunk_end, and the chunks of an entity ascend without overlap (chunk_end < the
    next chunk_start). NaN in a ranked array or a bound is reported. Nulls (null marking) are skipped
    by the order checks; null marking itself is checked per entity / chunk (_null_marking_point /
    _null_marking_chunk: transforms, null pairs, runs of three nulls, zero runs; _trimming_recorded:
    MS:1003901 in the data processing method, a warning); so are parallel per-point list columns of a
    chunk that differ in length, chunk_encoding values that do not fit the row (_check_chunk_encodings)
    and index columns that vary within an entity or a parallel time column that does not hold its
    entity's first scan start time (_index_column). A ranked array that is not numeric is not ordered
    here (info). DATA_SCAN. What is inside the chunk lists (decoded values) is chunk_contents' part."""
    sev = rule.get("severity", "error")
    for t, name, fe in _tables_of(ar, SIGNAL_KINDS):
        ent = fe["entity_type"]
        doc, _ = _array_index(ar, name, ent)
        if not (isinstance(doc, dict) and isinstance(doc.get("prefix"), str) and doc["prefix"] in ("point", "chunk")):
            continue                              # absent or malformed: array_index's finding
        prefix, fields = doc["prefix"], ar.fields(name)
        idx = f"{prefix}.{ent}_index"
        declared = _ai_entries(doc)
        entries = [e for e in declared if e["path"] in fields]
        if arrow_logical(fields.get(idx, "")) not in ("int", "uint"):
            continue                              # no usable entity index: array_index's finding
        scalar = lambda p: arrow_logical(fields[p]) in ("double", "float", "int", "uint")
        rk = [0]                                  # sorting rank of each column of `cols`
        if prefix == "point":
            ranked = sorted((_rank(e), e["path"]) for e in entries if e.get("buffer_format") == "point" and (_rank(e) or 0) >= 1)
            for r_, p in ranked:
                if not scalar(p):
                    rep.add(rule, "info", f"{name}: {p} has sorting rank {r_} but holds {fields[p]} values; its "
                            f"order is not checked", {"file": name, "column": p})
            gap = min((_rank(e) for e in declared if e.get("buffer_format") == "point" and (_rank(e) or 0) >= 1
                       and not (e["path"] in fields and scalar(e["path"]))), default=None)   # encrypted or not numeric
            ranked = [(r_, p) for r_, p in ranked if scalar(p) and (gap is None or r_ <= gap)]
            cols, rk = [idx] + [p for _, p in ranked], [0] + [r_ for r_, _ in ranked]
        else:
            se = [next((e["path"] for e in entries if e.get("buffer_format") == bf and scalar(e["path"])), None)
                  for bf in ("chunk_start", "chunk_end")]
            cols = [idx] + ([p for p in se] if all(se) else [])
        bad = {}                                  # what -> [count, first row, text]
        def note(what, mask, rows, text):
            n = int(mask.sum())
            if n:
                b = bad.setdefault(what, [0, int(rows[int(np.argmax(mask))]), text])
                b[0] += n
        axis_e = next((e for e in entries if prefix == "point" and len(cols) > 1 and e["path"] == cols[1]
                       and rk[1] == 1), None)
        nm = 0
        if axis_e is not None:
            nm = _null_marking_point(ar, rule, rep, sev, name, ent, idx, axis_e, entries, fields, note)
        elif prefix == "chunk":
            nm = _null_marking_chunk(ar, rule, rep, sev, name, ent, entries, fields)
            axis_e = next((e for e in entries if e["buffer_format"] == "chunk_values"), None)
        if nm and ent == "spectrum":
            _trimming_recorded(ar, rule, rep, name, ent, [axis_e] + [e for e in entries if e.get("array_type") == "MS:1000515"
                               and e["buffer_format"] in ("point", "chunk_secondary")], params.get("_cv_isa", {}))
        # the columns column k is ordered within: the entity index and the arrays of strictly lower rank
        lower = [list(range(k + 1)) if prefix == "chunk" or k == 0 else
                 [0] + [j for j in range(1, len(cols)) if rk[j] < rk[k]] + [k] for k in range(len(cols))]
        carry, offset = {}, 0                     # carry: per check, the last row that took part
        for arrs in ar.iter_batches(name, *cols):
            vals, valid = zip(*(_np(a) for a in arrs))
            rows = np.arange(offset, offset + len(vals[0])); offset += len(vals[0])
            def lane(k, keep):
                """Columns lower[k] restricted to rows `keep`, with the previous batch's last such row in front."""
                ix = np.nonzero(keep)[0]
                cur = [vals[j][ix] for j in lower[k]]
                r = rows[ix]
                if k in carry and len(ix):
                    cur = [np.concatenate(([c], v)) for c, v in zip(carry[k][0], cur)]
                    r = np.concatenate(([carry[k][1]], r))
                if len(ix):
                    carry[k] = ([vals[j][ix[-1]] for j in lower[k]], int(rows[ix[-1]]))
                return cur, r
            (g,), r = lane(0, valid[0])
            if len(g) > 1:
                note("index", g[1:] < g[:-1], r[1:], f"{idx} is not stored in ascending order")
            for k in range(1, len(cols)):
                if np.issubdtype(vals[k].dtype, np.floating):
                    note(f"nan{k}", valid[k] & np.isnan(vals[k]), rows, f"{cols[k]} holds NaN, which has no place in a sorted order")
            if prefix == "point":
                for k in range(1, len(cols)):
                    cur, r = lane(k, np.logical_and.reduce([valid[j] for j in lower[k]]))
                    if len(r) > 1:
                        same = np.logical_and.reduce([c[1:] == c[:-1] for c in cur[:-1]])
                        note(cols[k], same & (cur[-1][1:] < cur[-1][:-1]), r[1:],
                             f"{cols[k]} (sorting rank {rk[k]}) decreases within an entity")
            elif len(cols) == 3:
                # chunked-layout.md: chunk_start "MUST equal the first coordinate in the chunk" (the nearest
                # non-null one when the chunk starts on a null), so a chunk's bounds are never null
                note("nullbounds", valid[0] & ~(valid[1] & valid[2]), rows, f"{cols[1]} or {cols[2]} is null — a chunk's "
                     f"bounds are its first and last coordinates")
                own = valid[0] & valid[1] & valid[2]
                note("bounds", own & (vals[1] > vals[2]), rows, f"{cols[1]} > {cols[2]}")
                (g, s, e), r = lane(2, own)
                if len(r) > 1:
                    note("chunks", (g[1:] == g[:-1]) & (s[1:] <= e[:-1]), r[1:],
                         f"chunks of an entity overlap or do not ascend ({cols[1]} <= the previous {cols[2]})")
        for e in entries:                         # signal-data.md:119, :187-189
            if e["buffer_format"] == "index" and e["path"] != idx:
                _index_column(ar, rule, rep, sev, name, ent, idx, e)
        if prefix == "chunk":
            _check_chunk_encodings(ar, rule, rep, sev, name, entries, fields, declared)
            _chunk_ranked(ar, rule, rep, name, idx, entries, declared, fields, note)
        lists = _secondary_lists(ar, name, ent) if prefix == "chunk" else []
        scan = _chunk_scan(ar, name, ent) if len(lists) > 1 else None
        if scan is not None and scan["lists_differ"][0]:   # read with the decoded chunks: the lists are read once
            note("lengths", np.ones(scan["lists_differ"][0], bool), [scan["lists_differ"][1]],
                 f"the parallel arrays {lists} of a chunk differ in length")
        elif scan is None and len(lists) > 1:     # parallel arrays of an entity have equal length
            offset = 0
            for arrs in ar.iter_batches(name, *lists, batch_size=LIST_BATCH):
                # a null or empty list is an array this chunk does not use (signal-data.md: of several arrays
                # of one type only one SHOULD be non-null; values may sit in a chunk_transform column)
                lens = np.vstack([pc.fill_null(pc.list_value_length(a), 0).to_numpy(zero_copy_only=False) for a in arrs])
                used = np.where(lens > 0, lens, lens.max(axis=0))
                note("lengths", used.min(axis=0) != lens.max(axis=0), np.arange(offset, offset + lens.shape[1]),
                     f"the parallel arrays {lists} of a chunk differ in length")
                offset += lens.shape[1]
        for what, (n, row, text) in bad.items():
            rep.add(rule, sev, f"{name}: {text}: {n} row(s), first at row {row}", {"file": name, "row": row},
                    recovery="none" if what in ("lengths", "nulls") else "reorder_pair")

def p_array_conventions(ar, rule, rep, params):
    """signal-data.md, Buffer priority and naming / Parallel time index; wavelength-spectra.md. Per
    data_arrays / peaks table, for its arrays (point, chunk_values and chunk_secondary entries; chunk
    bounds and chunk_transform columns are left out): an array without buffer_priority (the prose: an
    instance that is not primary MUST be secondary; schema/array_index.json leaves the field optional);
    two primary arrays of one array type (the most common version SHOULD be primary, the others
    secondary); a primary array of a type with a recommended short name (params.short_names:
    array_type -> column name; the chunked axis is <name>_chunk_values) under another name; a parallel
    time column not named <entity_type>_time; an array type none of whose point / chunk_values /
    chunk_secondary / chunk_transform entries is primary (a transformed column may be the primary one,
    chunked-layout.md:439-440); a second index array (MS:1003870) beside the entity index (only one
    array of a type SHOULD be non-null); an opaque-bytes chunk_transform column not named
    <array_name>_<transform_name>_bytes (chunked-layout.md:426-428: the stem opens with the short name
    or a column name of its array type, the transform name is not checked). Outside --quick, for an array type with several point /
    chunk_secondary columns: rows in which two of them hold a value ("only one SHOULD be non-null for
    any given entry") and columns without any value ("The null-only versions SHOULD be skipped"); for an
    array type with several chunk_transform columns: chunks in which two of them hold a non-empty,
    non-null value (chunked-layout.md, Opaque transforms and the array index).
    ponytail: one value per row, not per entity — two arrays of one type filled in different rows of
    one entity pass. Warnings."""
    sev, short = rule.get("severity", "warning"), params.get("short_names") or {}
    for t, name, fe in _tables_of(ar, SIGNAL_KINDS):
        ent = fe["entity_type"]
        doc, key = _array_index(ar, name, ent)
        if not (isinstance(doc, dict) and doc.get("prefix") in ("point", "chunk")):
            continue                              # absent or malformed: array_index_valid's finding
        prefix, fields, loc = doc["prefix"], ar.fields(name), {"file": name}
        entries = [e for e in _ai_entries(doc) if e["path"] in fields]
        arrays = [e for e in entries if e["buffer_format"] in ("point", "chunk_values", "chunk_secondary")]
        by_type = {}
        for e in arrays:
            by_type.setdefault(e.get("array_type"), []).append(e)
            col, want = e["path"].partition(".")[2], short.get(e.get("array_type"))
            want = f"{want}_chunk_values" if want and e["buffer_format"] == "chunk_values" else want
            if "buffer_priority" not in e:
                rep.add(rule, sev, f"{name}:{key}: {e['path']} has no buffer_priority — an array that is not primary "
                        f"MUST be secondary", loc)
            elif e["buffer_priority"] == "primary" and want and col != want:
                rep.add(rule, sev, f"{name}: the primary {e.get('array_type')} array is stored as {e['path']} — the "
                        f"primary array of a type SHOULD receive the short name '{want}'", loc)
        for at, es in by_type.items():
            prim = [e["path"] for e in es if e.get("buffer_priority") == "primary"]
            if len(prim) > 1:
                rep.add(rule, sev, f"{name}: {len(prim)} primary arrays of type {at} ({', '.join(prim)}) — the most "
                        f"common version of an array type SHOULD be primary, the others secondary", loc)
        # an array type without a primary instance; a transformed column may be the primary one (chunked-layout.md:439-440)
        typed = [e for e in _ai_entries(doc) if e["buffer_format"] in ("point", "chunk_values", "chunk_secondary", "chunk_transform")]
        for at in sorted({e.get("array_type") for e in typed} - {None} - {e.get("array_type") for e in typed
                                                                          if e.get("buffer_priority") == "primary"}):
            rep.add(rule, sev, f"{name}: no array of type {at} has buffer_priority 'primary' — the most common version of "
                    f"an array type SHOULD be primary", loc)
        group = ar.pf(name).schema_arrow.field(prefix).type if prefix in ar.pf(name).schema_arrow.names else None
        for e in entries:
            col = e["path"].partition(".")[2]
            if e["buffer_format"] == "index" and e.get("array_type") == "MS:1000595" and e["path"] != f"{prefix}.{ent}_time":
                rep.add(rule, sev, f"{name}: the parallel time column is {e['path']} — it is named {ent}_time", loc)
            elif e["buffer_format"] == "index" and e.get("array_type") == "MS:1003870" and col != f"{ent}_index":
                rep.add(rule, sev, f"{name}: {e['path']} is a second index array (MS:1003870) beside {prefix}.{ent}_index — of "
                        f"several arrays of one type only one SHOULD be non-null for any given entry, and a null-only "
                        f"version SHOULD be skipped", loc)
            elif e["buffer_format"] == "chunk_transform" and group is not None and _is_list(group.field(col).type) \
                    and group.field(col).type.value_type == pa.uint8():   # chunked-layout.md:426-428
                at = e.get("array_type")
                bases = {short.get(at)} | {a["path"].partition(".")[2] for a in arrays
                                          if a.get("array_type") == at and a["buffer_format"] != "chunk_values"} \
                    | {a["path"].partition(".")[2][:-len("_chunk_values")] for a in arrays if a.get("array_type") == at
                       and a["buffer_format"] == "chunk_values" and a["path"].endswith("_chunk_values")}
                bases.discard(None)
                stem = col[:-len("_bytes")]
                if not col.endswith("_bytes") or (bases and not any(stem.startswith(b + "_") and len(stem) > len(b) + 1
                                                                     for b in bases)):
                    rep.add(rule, sev, f"{name}: the opaque transform column {e['path']} is not named "
                            f"<array_name>_<transform_name>_bytes (array names of its type: {sorted(bases) or 'none'}) — "
                            f"transformed column names SHOULD be of that form, e.g. intensity_numpress_slof_bytes", loc)
        if params.get("_quick"):
            continue
        lists = prefix == "chunk"
        for es in by_type.values():
            g = [e["path"] for e in es if e["buffer_format"] in ("point", "chunk_secondary")
                 and (arrow_logical(fields[e["path"]]) == "list") == lists and arrow_logical(fields[e["path"]]) != "struct"]
            if len(g) < 2:
                continue
            both, first, offset, used = 0, None, 0, np.zeros(len(g), bool)
            for arrs in ar.iter_batches(name, *g, batch_size=LIST_BATCH if lists else None):
                held = np.vstack([pc.fill_null(pc.list_value_length(a), 0).to_numpy(zero_copy_only=False) > 0 if lists
                                  else pc.is_valid(a).to_numpy(zero_copy_only=False) for a in arrs])
                many = held.sum(axis=0) > 1
                if many.any() and first is None:
                    first = offset + int(np.argmax(many))
                both, offset, used = both + int(many.sum()), offset + held.shape[1], used | held.any(axis=1)
            if both:
                rep.add(rule, sev, f"{name}: {', '.join(g)} (one array type) both hold values in {both} row(s), first "
                        f"at row {first} — of several arrays of one type only one SHOULD be non-null for any given "
                        f"entry", {"file": name, "row": first})
            for p in (p for p, u in zip(g, used) if not u):
                rep.add(rule, sev, f"{name}: {p} holds no value in any row — the null-only versions of an array "
                        f"type SHOULD be skipped", {"file": name, "column": p})
        # chunked-layout.md, Opaque transforms and the array index: "When more than one alternative chunk_transform
        # column is available, only one SHOULD contain a non-empty, non-null value" (per array type, per chunk)
        alt = {}
        for e in entries:
            if prefix == "chunk" and e["buffer_format"] == "chunk_transform" and arrow_logical(fields[e["path"]]) in ("list", "struct"):
                alt.setdefault(e.get("array_type"), []).append(e["path"])
        for g in (g for g in alt.values() if len(g) > 1):
            both, first, offset = 0, None, 0
            for arrs in ar.iter_batches(name, *g, batch_size=LIST_BATCH):
                held = np.vstack([pc.fill_null(pc.list_value_length(a), 0).to_numpy(zero_copy_only=False) > 0 if _is_list(a.type)
                                  else pc.is_valid(a).to_numpy(zero_copy_only=False) for a in arrs])
                many = held.sum(axis=0) > 1
                if many.any() and first is None:
                    first = offset + int(np.argmax(many))
                both, offset = both + int(many.sum()), offset + held.shape[1]
            if both:
                rep.add(rule, sev, f"{name}: the alternative chunk_transform columns {', '.join(g)} (one array type) both "
                        f"hold a value in {both} chunk(s), first at row {first} — only one SHOULD contain a non-empty, "
                        f"non-null value", {"file": name, "row": first})

# ---- inside the chunks: decoders of the chunk encodings (chunked-layout.md, Chunk encodings). Each
# decodes the rows of one encoding at once and returns per row: n (points), first / last (the first
# and last non-null coordinate), tol (how far they may sit from chunk_start / chunk_end), down (the
# coordinates decrease or are NaN) and bad (not decodable).
_NP_LEN = np.array([9 - (h if h <= 8 else h - 8) for h in range(16)], np.uint8)   # half bytes of a residual, head included
_NP_KEEP = np.array([(1 << (4 * (int(c) - 1))) - 1 for c in _NP_LEN], np.uint32)  # its value bits
_NP_FILL = np.array([0xFFFFFFFF ^ int(k) if h > 8 else 0 for h, k in enumerate(_NP_KEEP)], np.uint32)  # leading 0xF half bytes
_GRID_MODELS = {"MS:1003824": lambda i, b, a, c: (b + i * a) / c,           # linear: x = (b + i a) / c
                "MS:1003825": lambda i, b, a, c: (b + i * a) ** 2 / c}      # square root: x = (b + i a)^2 / c

def _list_flat(arr):
    """(values, valid mask, int64 offsets) of an Arrow list array; a null list is empty."""
    lens = pc.fill_null(pc.list_value_length(arr), 0).to_numpy(zero_copy_only=False).astype(np.int64)
    flat = pc.list_flatten(arr)
    valid = ~pc.is_null(flat).to_numpy(zero_copy_only=False)
    vals = (pc.fill_null(flat, 0) if flat.null_count else flat).to_numpy(zero_copy_only=False)
    return vals, valid, np.concatenate(([0], np.cumsum(lens)))

def _rows_of(mask, off):
    """Rows (by list offsets) that hold a True of the flat mask."""
    return np.searchsorted(off, np.flatnonzero(mask), side="right") - 1

def _decode_numpress(arr, budget=4 << 20):
    """_decode_numpress_part over slices of about `budget` bytes (at least 64 rows each): temporaries of
    a few MB are reused by the allocator, where large ones are fresh pages each batch."""
    lens = pc.fill_null(pc.list_value_length(arr), 0).to_numpy(zero_copy_only=False).astype(np.int64)
    cuts, at = [0], np.cumsum(lens)
    while cuts[-1] < len(arr):
        k = int(np.searchsorted(at, (at[cuts[-1] - 1] if cuts[-1] else 0) + budget, side="right"))
        cuts.append(min(len(arr), max(k, cuts[-1] + 64)))
    parts = [_decode_numpress_part(arr.slice(i, j - i)) for i, j in zip(cuts, cuts[1:])] or [_decode_numpress_part(arr)]
    return {k: np.concatenate([p_[k] for p_ in parts]) for k in parts[0]} if len(parts) > 1 else parts[0]

def _decode_numpress_part(arr):
    """MS-Numpress linear (MS:1002312) byte lists, as MSNumpress.cpp decodeLinear: an 8-byte big-endian
    fixed point, two 4-byte little-endian values, then one residual per value against the linear
    prediction 2 y[k-1] - y[k-2], each a head half byte (n leading 0 half bytes, or 8 + n leading 0xF)
    and its 8 - n low half bytes, low half first, high half byte of a byte first; a trailing 0 half
    byte pads the last byte. The start point is part of the bytes. Rows are parsed in lock step, one
    residual per row per pass (the last few long rows in Python); values are reconstructed by two
    running sums.
    ponytail: numpy, ~30-80 ns per value (a 4.9 GB archive of 2e9 values: minutes); a compiled
    decoder would be the next step if that matters."""
    b, _, off = _list_flat(arr)
    b = b.astype(np.uint8, copy=False)
    size = np.diff(off); R = len(size)
    bad = (size < 8) | ((size > 8) & (size < 12)) | ((size > 12) & (size < 16))
    head = lambda rows, at, k, dt: b[off[rows, None] + at + np.arange(k)].view(dt).ravel()
    fp = np.zeros(R); y0 = np.zeros(R, np.int64); y1 = np.zeros(R, np.int64)
    r = np.flatnonzero((size >= 12) & ~bad); fp[r] = head(r, 0, 8, ">f8"); y0[r] = head(r, 8, 4, "<u4")
    bad |= (size >= 12) & ~((fp > 0) & np.isfinite(fp))
    r = np.flatnonzero((size >= 16) & ~bad); y1[r] = head(r, 12, 4, "<u4")
    nb = np.where((size > 16) & ~bad, size - 16, 0)
    keep = np.repeat(nb > 0, size)
    keep[(off[:-1, None] + np.arange(16))[size >= 16].ravel()] = False
    rb = b[keep]
    nib = np.zeros(2 * len(rb) + 9, np.uint8); nib[0:2 * len(rb):2] = rb >> 4; nib[1:2 * len(rb):2] = rb & 15
    noff = np.concatenate(([0], np.cumsum(2 * nb))); end = noff[1:]
    hl = _NP_LEN[nib]
    pad = end[nb > 0] - 1
    pad = pad[nib[pad] == 0]
    hl[pad] = 1
    sent = 2 * len(rb); hl[sent] = 0              # parked pointer of a finished row
    is_start = np.zeros(len(nib), bool)
    act = np.flatnonzero(nb > 0)
    p, e, it = noff[act], end[act], 0
    while len(p) > 32:                            # lock step while many rows are open ...
        is_start[p] = True
        p = p + hl[p]
        p[p >= e] = sent
        it += 1
        if it % 16 == 0:
            live = p != sent
            p, e = p[live], e[live]
    for q, qe in zip(p.tolist(), e.tolist()):     # ... then the few longest rows one by one
        seg, k, ks = hl[q:qe].tobytes(), 0, []
        while k < qe - q:
            ks.append(k); k += seg[k]
        is_start[q + np.array(ks, np.int64)] = True
    is_start[sent] = False; is_start[pad] = False
    st = np.flatnonzero(is_start)
    h = nib[st]
    ntok = np.add.reduceat(is_start.view(np.uint8), np.minimum(noff[:-1], len(nib) - 1), dtype=np.int64)
    ntok[nb == 0] = 0
    tstart = np.concatenate(([0], np.cumsum(ntok)))
    rows_t = np.flatnonzero(ntok); li = tstart[1:][rows_t] - 1
    bad[rows_t[st[li] + _NP_LEN[h[li]] > end[rows_t]]] = True        # the last residual runs past the bytes
    win = np.lib.stride_tricks.as_strided(nib, shape=(len(nib) - 8, 8), strides=(1, 1))[st + 1]
    val = (win[:, 0::2] | (win[:, 1::2] << 4)).view("<u4").ravel()
    val = ((val & _NP_KEEP[h]) | _NP_FILL[h]).view(np.int32)
    d1 = y1 - y0                                  # y[k] - y[k-1] = (y[k-1] - y[k-2]) + residual
    cs = np.cumsum(val, dtype=np.int64)
    dd = cs + np.repeat(d1 - np.concatenate(([0], cs))[tstart[:-1]], ntok)
    cs2 = np.cumsum(dd)
    n = np.where(size >= 16, 2 + ntok, np.where(size >= 12, 1, 0))
    lasti = np.where(n >= 2, y1, y0)
    lasti[rows_t] = cs2[li] + y1[rows_t] - np.concatenate(([0], cs2))[tstart[:-1]][rows_t]
    fps = np.where(fp > 0, fp, 1.0)
    down = (n >= 2) & (d1 < 0)
    down[np.searchsorted(tstart, np.flatnonzero(dd < 0), side="right") - 1] = True
    return {"n": n, "first": np.where(bad, np.nan, y0 / fps), "last": np.where(bad, np.nan, lasti / fps), "tol": 1 / fps,
            "down": down & ~bad, "bad": bad}

def _decode_values(arr, start, start_ok, delta, eps):
    """MS:1000576 (no compression) and MS:1003089 (delta) chunk_values, null-aware (chunked-layout.md):
    the start point is excluded, the chunk's first coordinate is chunk_start; a list that opens with
    one null followed by a value holds its first coordinate itself. In delta encoding a value is the
    difference to the previous one, except the first and one after a null, which are absolute.
    Also: nulls (a run of three or more nulls) and bad (chunk_start null where it is needed)."""
    v, ok, off = _list_flat(arr)
    v = v.astype(np.float64)
    R, ln = len(off) - 1, np.diff(off)
    okp = np.append(ok, [False, False])
    lead = (ln >= 2) & ~okp[off[:-1]] & okp[off[:-1] + 1]
    pre = ~lead                                   # chunk_start goes in front
    x = np.insert(v, off[:-1][pre], start[pre]); okx = np.insert(ok, off[:-1][pre], start_ok[pre])
    n = ln + pre
    off2 = np.concatenate(([0], np.cumsum(n)))
    row = np.repeat(np.arange(R), n)
    head = np.zeros(len(x), bool); head[off2[:-1][n > 0]] = True
    rs = okx & ~(np.concatenate(([False], okx[:-1])) & ~head) if delta else okx   # absolute values
    dlt = okx & ~rs
    ri = np.flatnonzero(rs); rr = row[ri]
    nxt = np.append(ri[1:], len(x))
    e = np.where((nxt < len(x)) & (row[np.minimum(nxt, len(x) - 1)] == rr), nxt, off2[rr + 1])
    xd = np.append(np.where(dlt, x, 0.0), 0.0)
    sums = np.add.reduceat(xd, np.column_stack((ri, e)).ravel())[0::2] if len(ri) else np.zeros(0)
    run_end = x[ri] + sums                        # the last coordinate of each run of non-null values
    fi, la = np.full(R, np.nan), np.full(R, np.nan)
    has = np.bincount(rr, minlength=R) > 0
    fi[has] = x[ri[np.searchsorted(rr, np.flatnonzero(has))]]
    la[has] = run_end[np.searchsorted(rr, np.flatnonzero(has), side="right") - 1]
    mag = np.fmax(np.abs(fi), np.abs(la))
    tol = (4 * (n + 2) if delta else 1) * eps * np.nan_to_num(mag)
    down = np.zeros(R, bool)
    down[row[dlt & ~(x >= 0)]] = True             # a negative (or NaN) difference
    same = rr[1:] == rr[:-1]                      # a run starts below the end of the previous one
    down[rr[1:][same & ~(x[ri[1:]] >= run_end[:-1] - (tol[rr[1:]] if delta else 0))]] = True
    nulls = np.zeros(R, bool)
    if len(x) > 2:
        nulls[row[:-2][~okx[:-2] & ~okx[1:-1] & ~okx[2:] & (row[:-2] == row[2:])]] = True
    return {"n": n, "first": fi, "last": la, "tol": tol, "down": down, "bad": pre & ~start_ok, "nulls": nulls}

def _grid_shape(typ):
    """chunked-layout.md, Grid encoding: deviations of a grid group from {grid_type: string,
    parameters: list<double>, indices: list<uint32>} as (errors, warnings)."""
    if not pa.types.is_struct(typ):
        return [f"{typ} is no group"], []
    f, err, warn = {c.name: c.type for c in typ}, [], []
    if arrow_logical(str(f.get("grid_type", ""))) != "string":
        err.append("grid_type is no string")
    for k, kinds, want in (("parameters", ("double", "float"), pa.float64()), ("indices", ("int", "uint"), pa.uint32())):
        t = f.get(k)
        if t is None or not _is_list(t) or arrow_logical(str(t.value_type)) not in kinds:
            err.append(f"{k} is {t or 'absent'}, not a list of {want}")
        elif t.value_type != want:
            warn.append(f"{k} holds {t.value_type}, the specification stores {want}")
    return err, warn

def _decode_grid(arr):
    """MS:1003826 grid encoding of the chunk axis: per row a group {grid_type, parameters, indices}.
    The indices are delta-encoded (the first is the absolute starting grid index); coordinate i is
    the from-index equation of the grid model, its parameters in the order the PSI-MS definition gives
    ([b, a, c], c defaulting to 1). alt_*: the same with a and b swapped, the order the worked example
    of chunked-layout.md states. skip: a model this validator does not decode.
    ponytail: MS:1003824 / MS:1003825 only; vendor grid models are not decoded."""
    kids = dict(zip([f.name for f in arr.type], arr.flatten()))
    R = len(arr)
    gt = kids["grid_type"].cast(pa.string()).to_numpy(zero_copy_only=False)
    pv, pok, po = _list_flat(kids["parameters"]); pv = pv.astype(np.float64)
    iv, iok, io_ = _list_flat(kids["indices"])
    n, npar = np.diff(io_), np.diff(po)
    null = np.array([g is None for g in gt], bool)
    skip = ~null & np.array([g not in _GRID_MODELS for g in gt], bool)
    bad = null | (n == 0) | (npar < 2)
    bad[_rows_of(~iok, io_)] = True; bad[_rows_of(~pok, po)] = True
    bad &= ~skip
    out = {k: np.full(R, np.nan) for k in ("first", "last", "tol", "alt_first", "alt_last", "alt_tol")}
    down = np.zeros(R, bool)
    par = lambda k, dflt: np.where(npar > k, pv[np.minimum(po[:-1] + k, max(len(pv) - 1, 0))] if len(pv) else dflt, dflt)
    b, a, c = par(0, np.nan), par(1, np.nan), par(2, 1.0)
    cs = np.cumsum(iv.astype(np.int64))
    idx = (cs - np.repeat(np.concatenate(([0], cs))[io_[:-1]], n)).astype(np.float64)
    i0, i1 = idx[io_[:-1][n > 0]], idx[io_[1:][n > 0] - 1]
    for g, f in _GRID_MODELS.items():
        m = (gt == g) & ~bad
        if not m.any():
            continue
        rows = np.flatnonzero(m & (n > 0))
        k = np.searchsorted(np.flatnonzero(n > 0), rows)
        for pre, (u, w) in (("", (b, a)), ("alt_", (a, b))):
            lo, hi = f(i0[k], u[rows], w[rows], c[rows]), f(i1[k], u[rows], w[rows], c[rows])
            step = np.fmax(np.abs(f(i0[k] + 1, u[rows], w[rows], c[rows]) - lo), np.abs(f(i1[k] + 1, u[rows], w[rows], c[rows]) - hi))
            out[pre + "first"][rows], out[pre + "last"][rows] = lo, hi
            out[pre + "tol"][rows] = step + 1e-9 * np.fmax(np.abs(lo), np.abs(hi))
        rep_ = np.repeat(m, n)
        x = f(idx[rep_], np.repeat(b, n)[rep_], np.repeat(a, n)[rep_], np.repeat(c, n)[rep_])
        xr = np.repeat(np.arange(R), n)[rep_]
        down[xr[1:][(xr[1:] == xr[:-1]) & ~(x[1:] >= x[:-1])]] = True
    return {"n": n, "down": down, "bad": bad, "skip": skip, "gt": gt, **out}

def _rowgroup_batches(ar, name, cols, batch):
    """Archive.iter_batches, but one Parquet row group at a time: on a multi-GB table pyarrow's streaming
    reader keeps GBs of decoded pages alive until the run ends; a reader per row group frees each group.
    Streamed within the group, not read whole: a 1 GB row group of wide chunks decoded at once (and cut
    into 4096-row batches) held ~12 GB."""
    if getattr(ar, "_medium", False) or not cols:
        yield from ar.iter_batches(name, *cols, batch_size=batch)
        return
    next(ar.iter_batches(name, cols[0], batch_size=1), None)   # encryption check, extraction of a large member
    pf = ar.pf(name)
    for i in range(pf.metadata.num_row_groups):
        for b in pf.iter_batches(batch_size=batch, row_groups=[i], columns=list(cols), use_threads=True):
            yield tuple(b.column(d.split(".", 1)[0]).field(d.split(".", 1)[1]) if "." in d else b.column(d) for d in cols)

def _chunk_scan(ar, name, ent):
    """The main axis of every chunk of a chunked signal table decoded once (cached on the archive; read
    by chunk_contents and by the point counts). None when the table has no usable chunk group or
    array index (array_index's finding). Else {points: {entity index: points} or None, issues: {key:
    [chunks, first row, text, level]}, undecoded: {encoding: chunks}, grid_types: set, lists_differ:
    [chunks whose per-point lists differ in length, first row] (signal_order reports these)}."""
    cache, key = ar.__dict__.setdefault("_chunk_scans", {}), (ar._fname(name), ent)   # logical or member name: one scan
    if key not in cache:
        cache[key] = _chunk_scan_run(ar, name, ent)
    return cache[key]

def _chunk_scan_run(ar, name, ent):
    doc, _ = _array_index(ar, name, ent)
    fields, arrow = ar.fields(name), ar.pf(name).schema_arrow
    if not (isinstance(doc, dict) and doc.get("prefix") == "chunk" and "chunk" in arrow.names
            and pa.types.is_struct(arrow.field("chunk").type)):
        return None
    entries = [e for e in _ai_entries(doc) if e["path"] in fields]
    one = {bf: [e for e in entries if e["buffer_format"] == bf] for bf in _CHUNK_ONCE}
    kind = lambda p: arrow_logical(fields.get(p, ""))
    idx = f"chunk.{ent}_index"
    if any(len(v) != 1 for v in one.values()) or kind(idx) not in ("int", "uint"):
        return None                               # array_index's finding, or an encrypted entity index (not readable)
    st, en, enc, vals = (one[bf][0]["path"] for bf in ("chunk_start", "chunk_end", "chunk_encoding", "chunk_values"))
    root = arrow.field("chunk").type
    typ = lambda p: root.field(p.split(".", 1)[1]).type
    num = ("int", "uint", "float", "double")
    if kind(enc) != "string" or not _is_list(typ(vals)) or any(kind(p) not in num for p in (st, en)) \
            or arrow_logical(str(typ(vals).value_type)) not in num:
        return None                               # another type: array_index's / signal_order's finding
    item, axis = typ(vals).value_type, one["chunk_values"][0]
    # numpy dtype by width, not through pyarrow's pandas dtype: pyarrow 17-21 import pandas there (no dependency)
    eps = float(np.finfo({16: np.float16, 32: np.float32}.get(item.bit_width, np.float64)).eps) if pa.types.is_floating(item) else 0.0
    shaped = {"MS:1002312": lambda t: _is_list(t) and t.value_type == pa.uint8(), "MS:1003826": lambda t: not _grid_shape(t)[0]}
    tcol, main, elsewhere = {}, set(), set()     # the chunk_transform column of the main axis per encoding
    for e in entries:
        tr = e.get("transform")
        if e["buffer_format"] == "chunk_transform" and tr in shaped:
            (main if e.get("array_type") == axis.get("array_type") else elsewhere).add(tr)
            if e.get("array_type") == axis.get("array_type") and shaped[tr](typ(e["path"])):
                tcol.setdefault(tr, e["path"])
    lists = [e["path"] for e in entries if e["buffer_format"] == "chunk_secondary" and kind(e["path"]) == "list"]
    # a secondary array in a grid group (absolute indices, one per value) or in MS-Numpress linear bytes: its
    # value count is visible; other transform columns (SLOF, ...) stay unmeasured
    sec = {e["path"]: e["transform"] for e in entries if e["buffer_format"] == "chunk_transform"
           and e.get("array_type") != axis.get("array_type") and e.get("transform") in shaped and shaped[e["transform"]](typ(e["path"]))}
    def measure(p, arr):                          # values per chunk; null, empty or undecodable: an unused array (0)
        if sec[p] == "MS:1003826":
            return pc.fill_null(pc.list_value_length(arr.flatten()[arr.type.get_field_index("indices")]), 0).to_numpy(zero_copy_only=False)
        r_ = _decode_numpress(arr)
        return np.where(r_["bad"], 0, r_["n"])
    cols = list(dict.fromkeys([idx, st, en, enc, vals, *tcol.values(), *lists, *sec]))
    res = {"points": None, "issues": {}, "undecoded": {}, "grid_types": set(), "lists_differ": [0, None]}
    countable, offset, pid, pn = True, 0, [], []
    def note(key, mask, rows, text, level="error"):
        k = int(mask.sum())
        if k:
            res["issues"].setdefault(key, [0, int(rows[int(np.argmax(mask))]), text, level])[0] += k
    md = ar.pf(name).metadata                     # ~32 MB of uncompressed rows per batch: many short chunks
    per_row = sum(md.row_group(i).total_byte_size for i in range(md.num_row_groups)) / max(md.num_rows, 1)
    batch = int(min(BATCH_SIZE, max(1, (32 << 20) / max(per_row, 1))))   # (peaks) amortise the per-batch cost; wide chunks: few rows
    with np.errstate(all="ignore"):             # untrusted parameters and bytes: inf / NaN become findings
        for arrs in _rowgroup_batches(ar, name, cols, batch):
            a = dict(zip(cols, arrs))
            R = len(arrs[0]); rows = np.arange(offset, offset + R); offset += R
            (s, s_ok), (e, e_ok) = _np(a[st]), _np(a[en])
            s, e = s.astype(np.float64), e.astype(np.float64)
            code = a[enc].cast(pa.string())
            d = {"n": np.full(R, -1, np.int64), "first": np.full(R, np.nan), "last": np.full(R, np.nan), "tol": np.zeros(R),
                 "down": np.zeros(R, bool), "alt_first": np.full(R, np.nan), "alt_last": np.full(R, np.nan), "alt_tol": np.zeros(R)}
            codes = code.to_numpy(zero_copy_only=False)
            known = np.full(R, -1, np.int64)      # points of a chunk whose axis is not decoded, where they are visible
            for c in pc.unique(code.drop_null()).to_pylist():
                sel = np.flatnonzero(codes == c)
                take = (lambda col: col) if len(sel) == R else (lambda col: col.take(pa.array(sel)))
                if c in ("MS:1000576", "MS:1003089"):
                    r = _decode_values(take(a[vals]), s[sel], s_ok[sel], c == "MS:1003089", eps)
                    note("start", r["bad"], rows[sel], f"{st} is null in a chunk encoded with {c}, whose first coordinate readers "
                         f"MUST copy from chunk_start")
                    note("nulls", r["nulls"] & ~r["bad"], rows[sel], f"{vals} holds a run of three or more nulls, which writers "
                         f"MUST NOT emit (null marking applies to each chunk's values)")
                    if c == "MS:1003089" and arrow_logical(str(item)) == "float":
                        note("delta32", np.ones(len(sel), bool), rows[sel], f"{vals} holds {item} values (32-bit) and is delta-encoded "
                             f"(MS:1003089) — delta encoding SHOULD NOT be done on 32-bit floats", "warning")
                elif c in tcol:
                    if c == "MS:1002312":
                        r = _decode_numpress(take(a[tcol[c]]))
                        note("numpress", r["bad"], rows[sel], f"{tcol[c]} holds bytes that are not MS-Numpress linear data")
                    else:
                        g = take(a[tcol[c]])
                        r = _decode_grid(g)
                        gts = r["gt"]
                        res["grid_types"].update(t for t in gts.tolist() if t is not None)
                        note("grid", r["bad"], rows[sel], f"{tcol[c]} cannot be decoded: a null group, grid_type or index, "
                             f"no indices or fewer than two parameters")
                        for t in gts[r["skip"]].tolist():
                            if CURIE.match(t):        # another value is chunk_contents' error: it names no grid model
                                why = f"{c} / grid_type {t} (no decoder for that grid model)"
                                res["undecoded"][why] = res["undecoded"].get(why, 0) + 1
                        known[sel[r["skip"]]] = r["n"][r["skip"]]   # one coordinate per index, whatever the model
                        r["bad"] = r["bad"] | r["skip"]
                else:
                    if c in elsewhere and c not in main:
                        note("elsewhere", np.ones(len(sel), bool), rows[sel], f"chunks are encoded with {c} but no chunk_transform "
                             f"column with that transform has the array type of the main axis ({axis.get('array_type')})")
                    why = f"{c} ({'no usable chunk_transform column for the main axis' if c in shaped else 'no decoder for it'})"
                    res["undecoded"][why] = res["undecoded"].get(why, 0) + len(sel)
                    continue
                ok = sel[~r["bad"]]
                for k in d:
                    if k in r:
                        d[k][ok] = r[k][~r["bad"]]
            n, dec = d["n"], d["n"] >= 0
            lens = np.vstack([pc.fill_null(pc.list_value_length(a[p]), 0).to_numpy(zero_copy_only=False) for p in lists]) \
                if lists else np.zeros((1, R), np.int64)
            used = lens > 0; anyused = used.any(axis=0); L = lens.max(axis=0)
            agree = (np.where(used, lens, L) == L).all(axis=0)
            if not agree.all():                   # signal_order's finding (parallel arrays of one chunk)
                ld = res["lists_differ"]; ld[1] = ld[1] if ld[0] else int(rows[int(np.argmin(agree))]); ld[0] += int((~agree).sum())
            note("length", dec & anyused & agree & (n != L), rows, f"the main axis decoded from the chunk has another number "
                 f"of points than its parallel arrays {lists} — parallel arrays of an entity MUST have equal length")
            fits = lambda f, l, t: s_ok & e_ok & (np.abs(f - s) <= t) & (np.abs(l - e) <= t)
            off_ = dec & (n > 0) & ~fits(d["first"], d["last"], d["tol"])
            alt = off_ & fits(d["alt_first"], d["alt_last"], d["alt_tol"])
            note("bounds", off_ & ~alt, rows, f"{st} / {en} are null or differ from the first / last non-null coordinate "
                 f"decoded from the chunk — chunk_start MUST equal the first coordinate in the chunk, chunk_end is the last")
            note("gridorder", alt, rows, f"the grid parameters fit chunk_start / chunk_end only as [a, b, c] (the worked "
                 f"example of chunked-layout.md), not as [b, a, c], the order the grid model's PSI-MS definition gives", "warning")
            note("order", dec & d["down"], rows, f"the coordinates decoded from the chunk decrease (or are NaN) within it — "
                 f"the main axis of the chunked layout MUST be sorted")
            ref = np.where(anyused, np.where(agree, L, -1), np.where(dec, n, known))   # the chunk's points, -1 unknown
            tl = np.vstack([measure(p, a[p]) for p in sec]) if sec else np.zeros((1, R), np.int64)
            for p, k_ in zip(sec, tl):
                note(f"tlength {p}", (k_ > 0) & (ref >= 0) & (k_ != ref), rows, f"{p} ({sec[p]}) holds another number of "
                     f"values than the chunk has points — parallel arrays of an entity MUST have equal length")
            T_ = tl.max(axis=0)
            cnt = np.where(anyused, L, np.where(dec, n, np.where(T_ > 0, T_, known)))
            countable = countable and not (cnt < 0).any()   # a chunk of unknown size: the table is not counted
            g_, g_ok = _np(a[idx])
            if countable and g_ok.any():
                ids, inv = np.unique(g_[g_ok], return_inverse=True)
                pid.append(ids.astype(np.int64)); pn.append(np.bincount(inv, weights=cnt[g_ok], minlength=len(ids)))
    if countable:
        res["points"] = _key_sums(pid, pn)
    return res

def _key_sums(ids, sums):
    """Per-batch (entity keys, counts) reduced to (sorted unique int64 keys, int64 totals): the points per
    entity as two arrays, not a dict (10^7 entities: ~160 MB, not ~625 MB of Python objects)."""
    if not ids:
        return np.zeros(0, np.int64), np.zeros(0, np.int64)
    k, inv = np.unique(np.concatenate(ids), return_inverse=True)
    return k, np.bincount(inv.ravel(), weights=np.concatenate(sums), minlength=len(k)).astype(np.int64)

def p_chunk_contents(ar, rule, rep, params):
    """chunked-layout.md / signal-data.md, inside the chunks of every chunked data_arrays and peaks
    table: the main axis is decoded per chunk_encoding — MS:1000576 and MS:1003089 from chunk_values
    (start excluded, null-aware), MS:1002312 from the MS-Numpress linear bytes and MS:1003826 from the
    grid group of its chunk_transform column (models MS:1003824 / MS:1003825). Errors: the decoded
    axis has another length than the chunk's parallel arrays; a secondary array in a grid group
    (len(indices)) or in MS-Numpress linear bytes holds another number of values than the chunk has
    points; chunk_start / chunk_end differ from the first / last non-null decoded coordinate (beyond
    the encoding's precision); the coordinates decrease within a chunk; a run of three or more nulls;
    bytes or grid groups that do not decode; chunk_start null where decoding needs it; a grid_type that
    is not a CURIE or does not descend from MS:1003822. Warnings: delta encoding of 32-bit float
    coordinates; grid parameters that fit only in the order of the worked example. Info: an encoding or
    grid model without a decoder. DATA_SCAN."""
    sev, isa, cv = rule.get("severity", "error"), params.get("_cv_isa", {}), params.get("_cv") or {}
    for t, name, fe in _tables_of(ar, SIGNAL_KINDS):
        res = _chunk_scan(ar, name, fe["entity_type"])
        if res is None:
            continue
        for key, (k, row, text, level) in res["issues"].items():
            rep.add(rule, sev if level == "error" else level, f"{name}: {text}: {k} chunk(s), first at row {row}",
                    {"file": name, "row": row}, recovery="none")
        for what, k in sorted(res["undecoded"].items()):
            rep.add(rule, "info", f"{name}: {k} chunk(s) encoded with {what} not checked inside", {"file": name})
        for g in sorted(res["grid_types"]):
            if not CURIE.match(g):
                rep.add(rule, sev, f"{name}: grid_type {g!r} is not a CURIE — it holds the CV term CURIE of a model deriving "
                        f"from MS:1003822 (grid coordinate interpolation), so it names no grid model", {"file": name})
            elif any(g in accs for accs in cv.values()) and (g == "MS:1003822" or not _is_descendant(isa, g, "MS:1003822")):
                rep.add(rule, sev, f"{name}: grid_type {g} does not descend from MS:1003822 (grid coordinate "
                        f"interpolation) — it names no grid model", {"file": name})

def p_chunk_transforms(ar, rule, rep, params):
    """chunked-layout.md (Numpress linear encoding, Grid encoding, Opaque array transforms), for every
    chunked data_arrays / peaks table: a chunk_transform column of opaque bytes is a list<uint8>; the
    grid encoding (MS:1003826) is a group {grid_type: string, parameters: list of double, indices:
    list of uint32} (another width: warning); a group with any other opaque transform (a descendant of
    MS:1000572 in the pinned CV: MS-Numpress linear, SLOF, ...) is an error — only the grid encoding is
    stored as a group — and one with a transform the CV does not know an info; the chunk_transform entry
    of MS:1002312 / MS:1003826 for the main axis (same array_type as chunk_values) has the array name,
    data type, unit and data-processing ID of the chunk_values entry. Footer only."""
    sev, isa, cv = rule.get("severity", "error"), params.get("_cv_isa", {}), params.get("_cv") or {}
    for t, name, fe in _tables_of(ar, SIGNAL_KINDS):
        doc, key = _array_index(ar, name, fe["entity_type"])
        arrow = ar.pf(name).schema_arrow
        if not (isinstance(doc, dict) and doc.get("prefix") == "chunk" and "chunk" in arrow.names
                and pa.types.is_struct(arrow.field("chunk").type)):
            continue
        types = {c.name: c.type for c in arrow.field("chunk").type}
        entries = _ai_entries(doc)
        axis = next((e for e in entries if e["buffer_format"] == "chunk_values"), None)
        for i, e in enumerate(entries):
            head, _, col = e["path"].partition(".")
            typ = types.get(col) if head == "chunk" else None
            if e["buffer_format"] != "chunk_transform" or typ is None:
                continue
            tr, where, loc = e.get("transform"), f"{name}:{key}: entries/{i} ({e['path']})", {"file": name, "column": e["path"]}
            if tr == "MS:1003826":
                err, warn = _grid_shape(typ)
                for lvl, msgs in ((sev, err), ("warning", warn)):
                    if msgs:
                        rep.add(rule, lvl, f"{where}: a grid encoding group whose {'; '.join(msgs)} — the group is "
                                f"{{grid_type: string, parameters: list<double>, indices: list<uint32>}}", loc)
            elif _is_list(typ) and typ.value_type != pa.uint8():
                rep.add(rule, sev, f"{where} holds {typ} — an opaquely transformed column MUST be a list of bytes "
                        f"(list<uint8>)", loc)
            elif pa.types.is_struct(typ) and isinstance(tr, str):
                if any(tr in accs for accs in cv.values()) and _is_descendant(isa, tr, "MS:1000572"):
                    rep.add(rule, sev, f"{where} is a group, but a column of the opaque transform {tr} MUST be a list of "
                            f"bytes (list<uint8>); only the grid encoding (MS:1003826) is stored as a group", loc)
                else:
                    rep.add(rule, "info", f"{where} is a group with the transform {tr}, which the pinned CV does not "
                            f"know as an opaque transform; its shape is not checked", loc)
            if tr in ("MS:1002312", "MS:1003826") and axis is not None and e.get("array_type") == axis.get("array_type"):
                diff = [k for k in ("array_name", "data_type", "unit", "data_processing_id") if e.get(k) != axis.get(k)]
                if diff:
                    rep.add(rule, sev, f"{where} encodes the main axis with {tr} but differs from the chunk_values entry "
                            f"in {diff} — it MUST have the same array type, array name, data type, unit and "
                            f"data-processing ID", loc)

def p_parquet_page_index(ar, rule, rep, params):
    """parquet.md, Index levels / conformance.md: a writer MUST write a page index and row-group
    column statistics (encrypted columns excepted), and each signal table carries a page index.
    Checked for every column chunk of a row group with rows (a 0-row row group has no data pages to
    index): an offset index; statistics that hold a minimum / maximum or a null count (an empty
    Statistics struct is none), and for a non-repeated BOOLEAN / INT32 / INT64 chunk with non-null
    values a minimum and maximum (always representable); the column index (the per-page minima and
    maxima parquet.md describes) on every chunk whose statistics have a minimum and maximum. A float
    column that holds NaN is exempt from the column index (parquet-cpp drops it for a chunk with an
    all-NaN page, which no MUST forbids); under --quick that is not read: info. Not required: minima
    and maxima of float chunks (parquet-rs >= 60 writes them in IEEE-754 total order, which pyarrow does
    not read; an all-NaN chunk has none) and of byte arrays (statistics size limits). A chunk of nulls
    only has no minimum or maximum to record (parquet-rs writes no column index for it, parquet-cpp an
    empty one).
    ponytail: the NaN exemption is per column, not per page; a string chunk whose too-long maximum
    parquet-cpp leaves out of the statistics (and of the column index) passes, one whose too-long value
    sits inside the min/max range is an error (no library exception in the text)."""
    sev = rule.get("severity", "error")
    for t, name, fe in _tables_of(ar):
        chunks = [c for c in ar.chunks(name) if c.num_values]   # without the encrypted columns, which a writer may leave unindexed
        if not chunks:
            continue
        schema = ar.pf(name).schema
        flat = {schema.column(i).path for i in range(len(schema)) if schema.column(i).max_repetition_level == 0}
        st = lambda c: c.statistics if c.is_stats_set and c.statistics is not None else None
        def stats_ok(c):
            s_ = st(c)
            if s_ is None or not (s_.has_min_max or s_.has_null_count):
                return False
            return s_.has_min_max or not (c.physical_type in ("BOOLEAN", "INT32", "INT64") and c.path_in_schema in flat
                                          and s_.has_null_count and s_.null_count < c.num_values)
        valued = [c for c in chunks if st(c) is not None and st(c).has_min_max and not c.has_column_index]
        floats = sorted({c.path_in_schema for c in valued if c.physical_type in ("FLOAT", "DOUBLE")})
        nan = set() if params.get("_quick") else {p for p in floats if _holds_nan(ar.pf(name), p)}
        if floats and params.get("_quick"):
            rep.add(rule, "info", f"{name}: {len(floats)} float column(s) with minima and maxima but without a column index, "
                    f"e.g. {floats[:3]} — whether they hold NaN (which excuses it) is not read under --quick", {"file": name})
        for what, miss in (("a page index (offset index)", [c for c in chunks if not c.has_offset_index]),
                           ("column statistics", [c for c in chunks if not stats_ok(c)]),
                           ("a page index (column index)", [c for c in valued if c.physical_type not in ("FLOAT", "DOUBLE")
                                                            or not (params.get("_quick") or c.path_in_schema in nan)])):
            miss = sorted({c.path_in_schema for c in miss})
            if miss:
                rep.add(rule, sev, f"{name}: {len(miss)} column(s) without {what}, e.g. {miss[:3]} — a writer MUST "
                        f"write the page index and row-group column statistics", {"file": name})

def _holds_nan(pf, path):
    """Does the leaf column `path` (a Parquet column path) of ParquetFile pf hold a NaN? Streamed; pages
    that cannot be read count as yes (no error on top of the damaged-page finding)."""
    try:
        for b in pf.iter_batches(batch_size=BATCH_SIZE, columns=[path]):
            arr = b.column(0)
            while pa.types.is_struct(arr.type) or _is_list(arr.type):
                arr = arr.flatten()[0] if pa.types.is_struct(arr.type) else pc.list_flatten(arr)
            if pa.types.is_floating(arr.type) and pc.any(pc.is_nan(arr)).as_py():
                return True
    except Exception:
        return True
    return False

def p_zip_flags(ar, rule, rep, params):
    """container.md: ZIP encryption MUST NOT be used, and the headers MUST store member names as UTF-8
    and use ZIP64 extended headers for members larger than 4 GB. Read from the central directory of a
    local or remote ZIP (_central_directory): an entry flagged encrypted (bit 0) or AES (method 99); a
    name whose bytes are not UTF-8, whether or not it is flagged UTF-8 (bit 11); a size or offset field
    that says ZIP64 (0xFFFFFFFF) where no ZIP64 extra field holds the value; a member of 4 GiB or more
    whose local header has no ZIP64 extra field and does not defer its sizes to a data descriptor
    (bit 3; a reader then takes them from the central directory); a member whose declared data ends
    4 GiB or more before the next record, i.e. sizes that wrapped at 4 GiB without ZIP64 (also in a ZIP
    with no ZIP64 record at all, whose offsets wrapped too: _central_directory finds the headers). Info:
    a 'version needed to extract' above 6.3, which the specification does not address (read all the
    same, locally and remotely). Skips unpacked directories."""
    cd = ar._cd
    if not cd:
        return
    sev = rule.get("severity", "error")
    enc = [e.filename for e in cd if e.flag_bits & 0x1 or e.compress_type == 99]
    if enc:
        rep.add(rule, sev, f"{len(enc)} ZIP member(s) are encrypted with ZIP encryption, which MUST NOT be "
                f"used: {enc[:5]}", {"file": enc[0]})
    raw = [e.filename for e in cd if e.not_utf8]
    if raw:
        rep.add(rule, sev, f"{len(raw)} ZIP member name(s) are not stored as UTF-8: {raw[:5]}", {"file": raw[0]})
    def local_zip64(e):
        hdr = ar._raw(e.header_offset, e.header_offset + 30)
        if len(hdr) < 30 or hdr[:4] != b"PK\x03\x04":
            return True                           # no local header there: the member is unreadable, not this rule's
        n, m = struct.unpack_from("<HH", hdr, 26)
        return 0x0001 in _extra_ids(ar._raw(e.header_offset + 30 + n, e.header_offset + 30 + n + m))
    starts = sorted({e.header_offset for e in cd} | {ar._cd_start})
    def wrapped(e):                               # bytes between the declared end of its data and the next record
        i = bisect.bisect_right(starts, e.header_offset)
        return i < len(starts) and starts[i] - (e.header_offset + 30 + e.name_len + e.compress_size) >= 1 << 32
    no64 = sorted({e.filename for e in cd if e.unstored or wrapped(e)
                   or (max(e.file_size, e.compress_size) >= 0xFFFFFFFF and not e.flag_bits & 0x8 and not local_zip64(e))})
    if no64:
        rep.add(rule, sev, f"{len(no64)} ZIP member(s) whose sizes or offset do not fit 32 bits are stored without "
                f"ZIP64 extended headers, which the headers MUST use for members larger than 4 GB: {no64[:5]}",
                {"file": no64[0]})
    new = sorted({e.filename for e in cd if getattr(e, "version", 0) > 63})
    if new:
        rep.add(rule, "info", f"{len(new)} ZIP member(s) declare a 'version needed to extract' above 6.3 (the last "
                f"APPNOTE version): {new[:5]} — read all the same", {"file": new[0]})

# --- Imaging profile (profiles/imaging.md, "What a validator checks" 1-6). Every primitive here
# gates on _imaging(): the profile applies when metadata.imaging.enabled is true (check 1).
_IMS_POSITION = {"position_x": "IMS:1000050", "position_y": "IMS:1000051", "position_z": "IMS:1000052"}
_IMS_PIXEL_COUNTS = ("IMS:1000042", "IMS:1000043")                   # max count of pixels x / y
_IMS_LENGTHS = ("IMS:1000044", "IMS:1000045", "IMS:1000046", "IMS:1000047")   # max dimension x/y, pixel size x/y
_SCANS = "spectra_metadata_scans"

def p_imaging_positions(ar, rule, rep, params):
    """Checks 2-3, the declaration half: the scan metadata table has integer columns position_x and
    position_y, and position_z when present is one too; each has a column_mapping entry naming its
    term. Index + schema only. On an archive that does not declare the profile but carries
    metadata.imaging or position columns, one info finding says the checks were not applied
    (imaging.md:13-14: the profile is declared by metadata.imaging.enabled = true only)."""
    if not _imaging(ar):
        img = _dig(ar.index or {}, "metadata.imaging")
        if img is not None or has(ar, _SCANS, "position_x") or has(ar, _SCANS, "position_y"):
            en = img.get("enabled") if isinstance(img, dict) else None
            rep.add(rule, "info", f"metadata.imaging.enabled is {'absent' if en is None else repr(en)}, not true, although "
                    f"{'metadata.imaging is present' if img is not None else 'the scan metadata table has position columns'}"
                    f" — the archive does not declare the imaging profile, and the imaging checks are not applied",
                    recovery="none")
        return
    sev = rule.get("severity", "error")
    if not ar.has_file(_SCANS):
        if ar.has_member(ar._fname(_SCANS)) or ar._fname(_SCANS) in {fe["name"] for fe in _files(ar)}:
            return                                # listed, but missing or unreadable (an encrypted footer): index_files_present's
        rep.add(rule, sev, "imaging archive without a scan metadata table (spectrum/scans): the pixel "
                "positions position_x and position_y are columns of it")
        return
    name, schema = ar._fname(_SCANS), ar.pf(_SCANS).schema_arrow
    mapped = {}
    for m in _column_mappings(ar, _SCANS):
        mapped.setdefault(m.get("path"), []).append(m.get("accession"))
    for col, acc in _IMS_POSITION.items():
        loc = {"file": name, "column": col}
        if col not in schema.names:
            if col != "position_z":
                rep.add(rule, sev, f"{name}: imaging archive without the column '{col}' — the profile requires "
                        f"position_x and position_y", loc)
            continue
        if not pa.types.is_integer(schema.field(col).type):
            rep.add(rule, sev, f"{name}.{col}: {schema.field(col).type}, not an integer column — positions are "
                    f"indices into the pixel grid", loc)
        if acc not in mapped.get(col, []):
            got = mapped.get(col)
            rep.add(rule, sev, f"{name}.{col}: " + (f"its column_mapping entry names {got[0]!r}, not" if got else
                    "no column_mapping entry names") + f" its term {acc} — each position column MUST have one", loc)

def p_imaging_position_pairs(ar, rule, rep, params):
    """Check 2, the data half: in every row position_x and position_y are both set or both null, and
    at least one row has both set. A missing column is imaging_positions' finding. DATA_SCAN."""
    if not (_imaging(ar) and has(ar, _SCANS, "position_x") and has(ar, _SCANS, "position_y")): return
    sev, name = rule.get("severity", "error"), ar._fname(_SCANS)
    half = paired = offset = 0; first = None
    for x, y in ar.iter_batches(_SCANS, "position_x", "position_y"):
        xn = pc.is_null(x).to_numpy(zero_copy_only=False)
        yn = pc.is_null(y).to_numpy(zero_copy_only=False)
        odd = xn != yn
        if first is None and odd.any():
            first = offset + int(np.argmax(odd))
        half += int(odd.sum()); paired += int((~xn & ~yn).sum()); offset += len(x)
    if half:
        rep.add(rule, sev, f"{name}: {half} row(s) set only one of position_x / position_y, first at row "
                f"{first} — in each row both MUST be set or both null", {"file": name, "row": first})
    if not paired:
        rep.add(rule, sev, f"{name}: no row sets both position_x and position_y ({offset} rows) — at least "
                f"one scan of an imaging archive belongs to a pixel", {"file": name})

def _scan_settings(ar):
    """The entries (objects) of metadata.scan_settings_list."""
    ssl = _dig(ar.index or {}, "metadata.scan_settings_list")
    return [s for s in ssl if isinstance(s, dict)] if isinstance(ssl, list) else []

def _ss_params(s):
    """One scan-settings entry's parameters with a string accession, as (accession, parameter) pairs —
    every one of them: a repeated term must not hide a bad duplicate."""
    ps = s.get("parameters")
    return [(p["accession"], p) for p in (ps if isinstance(ps, list) else [])
            if isinstance(p, dict) and isinstance(p.get("accession"), str)]

def _grids(ar):
    """(entry, its _ss_params) of each scan_settings_list entry that carries IMS:1000042 and IMS:1000043."""
    out = []
    for s in _scan_settings(ar):
        ps = _ss_params(s)
        if set(_IMS_PIXEL_COUNTS) <= {a for a, _ in ps}:
            out.append((s, ps))
    return out

def _count(v):
    """A pixel count as an int; None unless it is an integer >= 1 (3.0 counts, "3" and true do not)."""
    integral = (isinstance(v, int) and not isinstance(v, bool)) or (isinstance(v, float) and v.is_integer())
    return int(v) if integral and v >= 1 else None

def p_imaging_grid(ar, rule, rep, params):
    """Checks 4-5: exactly one scan_settings_list entry carries IMS:1000042 and IMS:1000043, each an
    integer >= 1; every pixel size and max dimension present carries a unit of length (a UO:0000001
    descendant). Every occurrence of a term is checked, a repeated one too. Index-only."""
    if not _imaging(ar): return
    sev, isa = rule.get("severity", "error"), params.get("_cv_isa", {})
    for s in _scan_settings(ar):
        for acc, p in _ss_params(s):
            unit = p.get("unit")
            if acc in _IMS_LENGTHS and not (isinstance(unit, str) and _is_descendant(isa, unit, "UO:0000001")):
                rep.add(rule, sev, f"scan settings '{s.get('id')}': {acc} ({p.get('name')}) carries "
                        f"{'unit ' + repr(unit) if unit else 'no unit'} — pixel size and max dimension MUST "
                        f"carry a unit of length (micrometre, UO:0000017, recommended)")
    grids = _grids(ar)
    if len(grids) != 1:
        ids = f" ({', '.join(str(g[0].get('id')) for g in grids)})" if grids else ""
        rep.add(rule, sev, f"{len(grids)} scan_settings_list entries carry both IMS:1000042 and IMS:1000043{ids} "
                f"— exactly one entry MUST describe the pixel grid")
        return
    s, ps = grids[0]
    for acc, p in ps:
        if acc in _IMS_PIXEL_COUNTS and _count(p.get("value")) is None:
            rep.add(rule, sev, f"scan settings '{s.get('id')}': {acc} ({p.get('name')}) is "
                    f"{p.get('value')!r}, not an integer of at least 1")

def p_imaging_grid_terms(ar, rule, rep, params):
    """Pixel grid geometry (imaging.md:53-54, :61): the one scan_settings_list entry that describes
    the pixel grid carries each of params.terms — pixel size x / y are SHOULD, and a writer that cannot
    determine the pixel size SHOULD omit it, so this is advice only. No grid entry or several are
    imaging_grid's finding. Index-only."""
    if not _imaging(ar): return
    grids = _grids(ar)
    if len(grids) != 1: return
    s, ps = grids[0]
    missing = [t for t in params.get("terms", []) if t not in {a for a, _ in ps}]
    if missing:
        rep.add(rule, rule.get("severity", "warning"), f"scan settings '{s.get('id')}' (the pixel grid) carries no "
                f"{' / '.join(missing)} — the imaging profile recommends the pixel size; a writer that cannot "
                f"determine it omits it")

def p_imaging_preferred_unit(ar, rule, rep, params):
    """Pixel grid geometry: pixel size and max dimension SHOULD use micrometre. A length in another
    unit of length gets a finding; no unit or a non-length unit is imaging_grid's. Index-only."""
    if not _imaging(ar): return
    isa, want = params.get("_cv_isa", {}), params.get("unit", "UO:0000017")
    terms = params.get("terms", _IMS_LENGTHS)
    for s in _scan_settings(ar):
        for acc, p in _ss_params(s):
            unit = p.get("unit")
            if acc in terms and isinstance(unit, str) and unit != want and _is_descendant(isa, unit, "UO:0000001"):
                rep.add(rule, rule.get("severity", "warning"), f"scan settings '{s.get('id')}': {acc} "
                        f"({p.get('name')}) = {p.get('value')!r} is written in {unit}, a unit of "
                        f"length other than micrometre — the imaging profile recommends {want}")

def p_cv_uri_form(ar, rule, rep, params):
    """Imaging profile check 6 (Vocabulary): metadata.cv_list declares the vocabulary
    params.cv and every such entry's `uri` matches params.pattern in full (params.form is the form
    shown in messages) — for IMS, which publishes no releases, a raw URL naming a 40-character commit.
    A uri on a branch (refs/heads/<name>, master, main) is named as such, and so is one that names a
    commit in another form (http, a fork, github.com/blob). params.require_imaging gates the rule on
    imaging archives. Index-only."""
    if params.get("require_imaging") and not _imaging(ar): return
    sev, cv, form = rule.get("severity", "error"), params["cv"], params.get("form", params["pattern"])
    cvl = _dig(ar.index or {}, params.get("list", "metadata.cv_list"))
    entries = [e for e in (cvl if isinstance(cvl, list) else []) if isinstance(e, dict) and e.get("id") == cv]
    if not entries:
        rep.add(rule, sev, f"metadata.cv_list does not declare {cv} — it MUST be declared, with a uri of the "
                f"form {form}")
    for e in entries:
        uri = e.get("uri")
        if isinstance(uri, str) and re.fullmatch(params["pattern"], uri):
            continue
        text = uri if isinstance(uri, str) else ""
        branch = re.search(r"/(refs/heads/[^/]+|master|main)/", text)
        if branch:
            why = f"names the branch '{branch.group(1)}', not a commit"
        elif re.search(r"/[0-9a-fA-F]{40}(?![0-9a-fA-F])", text):
            why = "names a commit, but is not of the required form"
        else:
            why = "does not name a commit"
        rep.add(rule, sev, f"metadata.cv_list: the {cv} uri {uri!r} {why} — it MUST have the form {form}")

_MOVING_REF = re.compile(r"/(refs/heads/[^/]+|master|main|latest|HEAD)(?=/|$)")
_RELEASE_TOKEN = re.compile(r"(?<![0-9.])v?(\d+(?:\.\d+){2,}|\d{4}-\d{2}-\d{2})(?![0-9])")

def p_cv_uri_release(ar, rule, rep, params):
    """cv_list.md: a cv_list entry's uri SHOULD refer to a fixed version of the vocabulary (a
    conformant writer: "a uri that identifies a fixed release or snapshot and the matching version",
    conformance.md). Positive detection only, on the uri's path: an empty uri or version; a moving
    reference (refs/heads/<name>, master, main, latest, HEAD); the unversioned OBO PURL
    (purl.obolibrary.org/obo/[<cv>/]<file>.obo|owl); a release token (x.y.z or YYYY-MM-DD) that is not
    the declared `version`, when the version has that scheme too. params.skip_in_imaging: ids whose
    uri another rule checks in imaging archives (their version is still checked here). An empty uri or
    version of a used CV without a complete entry is cv_list_declared's error and is not repeated.
    ponytail: a uri without any release token, commit or moving reference is not judged. Index-only."""
    from urllib.parse import urlsplit
    sev = rule.get("severity", "warning")
    skip = set(params.get("skip_in_imaging", [])) if _imaging(ar) else set()
    cvl, full = _cv_entries(ar, params)
    owned = set(_cv_used(ar, params, {e["id"] for e in cvl})) - full
    for e in cvl:
        if not isinstance(e.get("uri"), str):
            continue                              # other shapes: index_schema_valid's finding
        cid, uri, ver = e["id"], e["uri"].strip(), e.get("version")
        try:
            parts = urlsplit(uri)
        except ValueError:
            parts = urlsplit("")
        path, tokens = parts.path, _RELEASE_TOKEN.findall(parts.path)
        moving = _MOVING_REF.search(path)
        why = (None if cid in skip or (not uri and cid in owned) else "is empty" if not uri
               else f"names the moving reference '{moving.group(1)}'" if moving
               else "is the unversioned OBO PURL, which resolves to the latest release"
               if parts.netloc.endswith("purl.obolibrary.org") and not tokens
               and re.fullmatch(r"/obo/(?:[^/]+/)?[^/]+\.(?:obo|owl)", path) else None)
        if why:
            rep.add(rule, sev, f"metadata.cv_list: the {cid} uri {uri!r} {why} — the uri SHOULD refer to a fixed "
                    f"version of the vocabulary (cv_list.md)", {"path": "metadata.cv_list"})
        vk = ver.strip().lstrip("vV") if isinstance(ver, str) else ""
        # the CV sets its version format (cv_list.md:24): compared only with tokens of the version's own scheme
        same = [t for t in tokens if ("-" in t) == ("-" in vk)] if _RELEASE_TOKEN.fullmatch(vk) else []
        if isinstance(ver, str) and not ver.strip():
            if cid not in owned:
                rep.add(rule, sev, f"metadata.cv_list: the {cid} version is empty — a writer declares the version of "
                        f"the release the uri names (conformance.md)", {"path": "metadata.cv_list"})
        elif same and vk not in same:
            rep.add(rule, sev, f"metadata.cv_list: the {cid} uri {uri!r} names release {same[0]}, the version "
                    f"says {ver!r} — the uri SHOULD name the declared release (cv_list.md, conformance.md)",
                    {"path": "metadata.cv_list"})

def _dig(obj, dotted):
    """Walk a dotted path through nested dicts; None if any hop is absent/non-dict."""
    cur = obj
    for part in dotted.split("."):
        if not isinstance(cur, dict):
            return None
        cur = cur.get(part)
    return cur

def _is_descendant(isa, acc, ancestor):
    """True iff `acc` equals `ancestor` or is a transitive is_a child of it (walks the merged is_a graph)."""
    if acc == ancestor:
        return True
    seen, stack = set(), [acc]
    while stack:
        x = stack.pop()
        for par in isa.get(x, ()):
            if par == ancestor:
                return True
            if par and par not in seen:
                seen.add(par); stack.append(par)
    return False

def _term_matches(acc, term, isa):
    """Does accession `acc` satisfy CvTerm `term`? use_term -> the term itself; allow_children -> a
    proper is_a descendant. (use_term+allow_children -> self or descendant.)"""
    ta = term.get("term_accession")
    if acc == ta:
        return bool(term.get("use_term"))
    return bool(term.get("allow_children")) and _is_descendant(isa, acc, ta)

_CVMAP_LOGIC = {"AND": "all of", "OR": "one of", "XOR": "exactly one of"}

def _json_seg(seg):
    """Parse one path segment: 'components[component_type=ionsource]' -> ('components', True, ('component_type','ionsource'));
    'parameters[]' -> ('parameters', True, None); 'accession' -> ('accession', False, None)."""
    if "[" not in seg:
        return seg, False, None
    name, _, rest = seg.partition("[")
    inner = rest.rstrip("]")
    if "=" in inner:
        k, _, v = inner.partition("=")
        return name, True, (k.strip(), v.strip())
    return name, True, None

def _json_segs(path):
    return [s for s in path.strip("/").split("/") if s]

def _json_walk(node, segs, root=None):
    """Yield every value reached from `node` along `segs`, following list iteration (`key[]`) and
    `key[field=value]` filters. A leaf scalar segment (e.g. 'accession') yields the field's value.
    A filter value `@a.b.c` (ours, prose_rules.json) is the value at that dotted path of `root`
    (e.g. source_files[id=@metadata.run.default_source_file_id]); absent, it matches nothing."""
    if not segs:
        yield node
        return
    if not isinstance(node, dict):
        return
    name, listy, filt = _json_seg(segs[0])
    child = node.get(name)
    if child is None:
        return
    if filt and filt[1].startswith("@"):
        ref = _dig(root, filt[1][1:])
        match = lambda x: ref is not None and isinstance(x, dict) and x.get(filt[0]) == ref
    else:
        match = lambda x: not filt or (isinstance(x, dict) and str(x.get(filt[0])) == filt[1])
    if isinstance(child, list) or listy:
        for x in (child if isinstance(child, list) else [child]):
            if match(x):
                yield from _json_walk(x, segs[1:], root)
    else:
        yield from _json_walk(child, segs[1:], root)

def p_cv_mapping_json(ar, rule, rep, params):
    """CV term-placement over the JSON index metadata — the spec's semantic_rules.json (file_description
    contents, instrument-config components incl. ionization/analyzer/detector type, software,
    data_processing). For each CvMappingRule, resolves scope_path to its instance object(s) in
    mzpeak_index.json `metadata`, gathers the accessions at cv_element_path within each instance, and
    applies _cvmap_eval per instance. Reads only the already-loaded index (cheap; runs under --quick).
    MUST -> this rule's severity (a rule id listed in params.warn_only -> warning), SHOULD ->
    warning, MAY skipped. params.when {rule id: logical table}: that rule is evaluated only when the
    archive lists the table. An absent scope (e.g. no contacts) yields no instances and is silently
    conformant. A message names the instance's `id` when it has one."""
    mapping = params.get("_mapping")
    if not mapping or not isinstance(ar.index, dict):
        return
    isa = params.get("_cv_isa", {})
    sev_must = rule.get("severity", "warning")
    for cr in mapping.get("cv_mapping_rule_list", []):
        level = cr.get("requirement_level")
        if level == "MAY":
            continue
        gate = (params.get("when") or {}).get(cr.get("id"))
        if gate and not ar.has_file(gate):
            continue
        scope, elem = cr.get("scope_path", ""), cr.get("cv_element_path", "")
        if not elem.startswith(scope):            # element must live inside the scope; skip malformed
            continue
        tail = _json_segs(elem[len(scope):])      # accession path relative to a scope instance
        emit = sev_must if level == "MUST" and cr.get("id") not in params.get("warn_only", []) else "warning"
        for inst in _json_walk(ar.index, _json_segs(scope), ar.index):
            present = [v for v in _json_walk(inst, tail, ar.index) if isinstance(v, str)]   # a list: a term written twice counts twice
            iid = inst.get("id") if isinstance(inst, dict) else None
            _cvmap_eval(cr, present, isa, rule, rep, emit,
                        f"metadata {scope}" + (f" (id {iid!r})" if isinstance(iid, (str, int)) else ""), {"path": scope},
                        unknown=_unknown(params, present, ar))

def p_parquet_row_group_health(ar, rule, rep, params):
    """parquet.md, Recommendations (advisory, footer-only), per data_arrays / peaks table: a row group
    holding more than `max_bytes` of data (default 500 MB = 500,000,000 bytes, the recommended upper
    bound; uncompressed, the footer's total_byte_size) — however many row groups the table has: info,
    the guidance being lowercase prose without a keyword (conventions.md); and a writer SHOULD write
    all rows of one entity index to the same row group — an entity whose rows span two groups is
    reported once per table, from the row-group statistics of the entity index column. `check` picks
    "size" and/or "entity_split" (default both), so each can be its own rule with its own severity;
    without a rule severity the size is info and the split a warning."""
    max_bytes, checks = int(params.get("max_bytes", 500_000_000)), params.get("check", ("size", "entity_split"))
    for t, name, fe in _tables_of(ar, SIGNAL_KINDS):
        md = ar.pf(name).metadata
        big = [md.row_group(i).total_byte_size for i in range(md.num_row_groups)
               if md.row_group(i).total_byte_size > max_bytes]
        if big and "size" in checks:
            rep.add(rule, rule.get("severity", "info"), f"{name}: {len(big)} of {md.num_row_groups} Parquet row group(s) hold more than "
                    f"{max_bytes / 1e6:.0f} MB of data (largest {max(big) / 1e6:.0f} MB; recommended: at most "
                    f"{max_bytes / 1e6:.0f} MB per row group) — a single-entity read decodes a whole group",
                    {"file": name}, recovery="normalize")
        idx = [cc for cc in ar.chunks(name) if cc.path_in_schema.endswith(f".{fe['entity_type']}_index")]
        st = [cc.statistics for cc in idx if cc.is_stats_set and cc.statistics.has_min_max]
        split = sum(a.max == b.min for a, b in zip(st, st[1:])) if len(st) == len(idx) else 0
        if split and "entity_split" in checks:
            rep.add(rule, rule.get("severity", "warning"), f"{name}: the rows of an entity span two row groups at {split} row-group "
                    f"boundar{'y' if split == 1 else 'ies'} — a writer SHOULD write all rows of one entity index to "
                    f"the same row group", {"file": name}, recovery="normalize")

def _leaf_batches(ar, name, top, leaf, *extra):
    """Batches {column name: array} of the top-level columns `extra` and of the leaf `leaf` of the
    list-of-struct column `top`, read alone — not the struct's other members (the binary data of
    auxiliary arrays can be large)."""
    pf = ar.pf(name)
    path = _leaf_path(pf, f"{top}.{leaf}")
    if path is None:
        return
    ar._readable(name, [f"{top}.{leaf}", *extra])
    for b in pf.iter_batches(batch_size=LIST_BATCH, columns=[*extra, path]):
        yield {c: _plain(b.column(c)) for c in b.schema.names}

def _leaf_unique(ar, name, top, leaf):
    """Distinct non-null values of the leaf `leaf` of the list-of-struct column `top`."""
    vals = set()
    for b in _leaf_batches(ar, name, top, leaf):
        vals.update(pc.unique(pc.struct_field(pc.list_flatten(b[top]), leaf).drop_null()).to_pylist())
    return vals

def _param_nodes(fields, prefix=""):
    """Dotted paths (list levels left out) of the param structs of a table schema, at any depth: the
    `parameters` lists, those nested in groups (activation, isolation_window, scan_windows) and in
    auxiliary arrays, and an auxiliary array's `name` — every struct with string `accession` and `name`."""
    for fld in fields:
        typ = _unwrap(fld.type)
        if not pa.types.is_struct(typ):
            continue
        if all(typ.get_field_index(k) >= 0 and arrow_logical(str(typ.field(k).type)) == "string" for k in ("accession", "name")):
            yield prefix + fld.name
        else:
            yield from _param_nodes(typ, f"{prefix}{fld.name}.")

def _param_batches(ar, name, node, leaves):
    """Batches of the param struct array at `node` (a _param_nodes path; list levels flattened) holding
    only the string `leaves` it has. Streamed per leaf column (LIST_BATCH rows): the rest of the
    top-level column — the binary data of auxiliary arrays — is never read."""
    pf = ar.pf(name)
    want = {f"{node}.{leaf}" for leaf in leaves}
    cols = [p for p in (pf.schema.column(i).path for i in range(len(pf.schema)))
            if re.sub(r"\.list\.(element|item)", "", p) in want]
    if not cols:
        return
    ar._readable(name, sorted(want))
    toks = node.split(".")
    for b in pf.iter_batches(batch_size=LIST_BATCH, columns=cols):
        arr = _plain(b.column(toks[0]))
        for tok in toks[1:]:
            while _is_list(arr.type):
                arr = pc.list_flatten(arr)
            arr = pc.struct_field(arr, tok)
        while _is_list(arr.type):
            arr = pc.list_flatten(arr)
        yield arr

def p_aux_arrays(ar, rule, rep, params):
    """auxiliary-arrays.md / schema/auxiliary_array.json, per row of a metadata table: each entry has
    its required fields (auxiliary_array.json:6-12 name, data, data_type, compression, items; param.json:8
    name.name) non-null, data_type and compression are CURIEs, data_type / compression / unit /
    name.accession descend from MS:1000518 / MS:1000572 / UO:0000000 / MS:1000513 (a term the declared
    CV release lacks is none), `items` is not negative, and a data_processing_id names a data processing
    method of the index. Warnings (keyword-less definitions, spectra.md:115-117, auxiliary-arrays.md:119-121):
    number_of_auxiliary_arrays differs from the length of the auxiliary_arrays list (null counts as 0;
    an absent list column holds none); uncompressed (MS:1000576) fixed-width data hold another number of
    bytes than `items` x the width of the data_type. Of the binary `data` only list lengths and nulls are
    used. DATA_SCAN."""
    f, cc, lc = params["file"], params["count_column"], params["list_column"]
    sev, name = rule.get("severity", "error"), ar._fname(f) if ar.has_file(f) else f
    if has(ar, f, cc) and not has(ar, f, lc) and lc not in ar.pf(f).schema_arrow.names \
            and arrow_logical(ar.fields(f)[cc]) in ("int", "uint"):
        bad, first, offset = 0, None, 0         # a count without the list column: the row holds no auxiliary array
        for (arr,) in ar.iter_batches(f, cc):
            v = pc.fill_null(arr, 0).to_numpy(zero_copy_only=False).astype(np.int64)
            if (v != 0).any() and first is None:
                first = (offset + int(np.argmax(v != 0)), int(v[int(np.argmax(v != 0))]))
            bad += int((v != 0).sum()); offset += len(v)
        if bad:
            rep.add(rule, "warning", f"{f}: number_of_auxiliary_arrays declares auxiliary arrays in {bad} row(s), but "
                    f"the table has no auxiliary_arrays column; row {first[0]} declares {first[1]} — the count is that of "
                    f"the row's auxiliary_arrays", {"file": name, "row": first[0]}, recovery="rederive")
        return
    if not (has(ar, f, cc) and has(ar, f, lc)) or arrow_logical(ar.fields(f)[cc]) not in ("int", "uint") \
            or arrow_logical(ar.fields(f)[lc]) != "list":
        return                                    # another type: the columns rule's finding
    item = _unwrap(ar.pf(f).schema_arrow.field(lc).type)
    if not pa.types.is_struct(item) or item.get_field_index("data_type") < 0:
        return                                    # another shape: the columns rule's finding
    bad = 0; first = None; offset = 0
    for b in _leaf_batches(ar, f, lc, "data_type", cc):
        declared = pc.fill_null(b[cc], 0).to_numpy(zero_copy_only=False).astype(np.int64)
        actual = pc.fill_null(pc.list_value_length(b[lc]), 0).to_numpy(zero_copy_only=False).astype(np.int64)
        m = declared != actual
        if m.any() and first is None:
            i = int(np.argmax(m)); first = (offset + i, int(declared[i]), int(actual[i]))
        bad += int(m.sum()); offset += len(declared)
    if bad:
        i, d, a = first
        rep.add(rule, "warning", f"{f}: number_of_auxiliary_arrays mismatch in {bad} row(s); row {i} declares "
                f"{d} but auxiliary_arrays has {a} — the count is that of the row's auxiliary_arrays",
                {"file": f, "row": i}, recovery="rederive")
    isa, cv = params.get("_cv_isa", {}), params.get("_cv") or {}
    kind = lambda leaf: arrow_logical(str(item.field(leaf).type)) if item.get_field_index(leaf) >= 0 else ""
    for leaf in ("data_type", "compression"):     # required (auxiliary_array.json): a CURIE in every entry
        if kind(leaf) != "string":
            rep.add(rule, sev, f"{f}: auxiliary arrays have no string field '{leaf}'", {"file": name, "column": f"{lc}.{leaf}"}); continue
        nulls = sum(pc.struct_field(pc.list_flatten(b[lc]), leaf).null_count for b in _leaf_batches(ar, f, lc, leaf))
        bad = [v for v in _leaf_unique(ar, f, lc, leaf) if not CURIE.match(v)]
        if nulls or bad:
            rep.add(rule, sev, f"{f}: auxiliary array {leaf} is " + (f"null in {nulls} entr(ies)" if nulls else f"{bad[0]!r}, not a CURIE"),
                    {"file": name, "column": f"{lc}.{leaf}"})
    for leaf, parent in (("data_type", "MS:1000518"), ("compression", "MS:1000572"), ("unit", "UO:0000000")):
        for v in sorted(_leaf_unique(ar, f, lc, leaf)) if kind(leaf) == "string" else ():
            if any(v in accs for accs in cv.values()) and (v == parent or not _is_descendant(isa, v, parent)) \
                    or _not_a_term(ar, params, v):
                rep.add(rule, sev, f"{f}: an auxiliary array has {leaf} {v!r}, which does not descend from {parent}"
                        + (" (no term of the CV release the archive declares)" if _not_a_term(ar, params, v) else ""),
                        {"file": name, "column": f"{lc}.{leaf}"})
    if kind("items") in ("int", "uint") and any(v < 0 for v in _leaf_unique(ar, f, lc, "items")):
        rep.add(rule, sev, f"{f}: an auxiliary array has a negative `items` count", {"file": name, "column": f"{lc}.items"})
    # name.accession descends from MS:1000513 (auxiliary_array.json: "Must be a child of MS:1000513"); uncompressed
    # fixed-width data hold items x width bytes (auxiliary-arrays.md: "The expectation is that ..."; a warning)
    nm = item.field("name").type if item.get_field_index("name") >= 0 else None
    acc_ok = nm is not None and pa.types.is_struct(nm) and nm.get_field_index("accession") >= 0 \
        and arrow_logical(str(nm.field("accession").type)) == "string"
    nn_ok = nm is not None and pa.types.is_struct(nm) and nm.get_field_index("name") >= 0
    data_t = item.field("data").type if item.get_field_index("data") >= 0 else None
    size_ok = data_t is not None and _is_list(data_t) and data_t.value_type == pa.uint8() and kind("items") in ("int", "uint") \
        and kind("compression") == kind("data_type") == "string"
    leaves = [ar.pf(f).schema.column(i).path for i in range(len(ar.pf(f).schema))]
    pick = lambda *seg: next((p for p in leaves if p.split(".")[0] == lc and p.split(".")[3:3 + len(seg)] == list(seg)), None)
    want = ([pick("name", "accession")] if acc_ok else []) + ([pick("name", "name")] if nn_ok else []) \
        + [pick(k) for k in ("data", "items") if item.get_field_index(k) >= 0] \
        + ([pick(k) for k in ("compression", "data_type")] if size_ok else [])
    cols = sorted({c for c in want if c})
    if cols and len(cols) == len(set(want)):
        ar._readable(f, [f"{lc}.{p.split('.')[3]}" for p in cols])
        width = {"MS:1000519": 4, "MS:1000521": 4, "MS:1000522": 8, "MS:1000523": 8}
        names, short, first, offset = set(), 0, None, 0
        nulls = {"name": 0, "name.name": 0, "data": 0, "items": 0}
        for b in ar.pf(f).iter_batches(batch_size=LIST_BATCH, columns=cols):
            lst = _plain(b.column(lc))
            kids = dict(zip([x.name for x in lst.type.value_type], pc.list_flatten(lst).flatten()))
            if "name" in kids:                    # flatten() applies the entry's own nulls to its fields
                gone = ~pc.is_valid(kids["name"]).to_numpy(zero_copy_only=False)
                nulls["name"] += int(gone.sum())
                if nn_ok:
                    nulls["name.name"] += int((pc.is_null(kids["name"].field("name")).to_numpy(zero_copy_only=False) & ~gone).sum())
            for k in ("data", "items"):
                nulls[k] += kids[k].null_count if k in kids else 0
            if acc_ok:
                names.update(pc.unique(kids["name"].field("accession").drop_null()).to_pylist())
            if size_ok:
                w = np.array([width.get(x, 0) for x in kids["data_type"].to_pylist()], np.int64)
                nbytes = pc.fill_null(pc.list_value_length(kids["data"]), 0).to_numpy(zero_copy_only=False)
                items = pc.fill_null(kids["items"], 0).to_numpy(zero_copy_only=False).astype(np.int64)
                m = (np.array(kids["compression"].to_pylist(), dtype=object) == "MS:1000576") & (w > 0) & (nbytes != items * w) \
                    & pc.is_valid(kids["data"]).to_numpy(zero_copy_only=False) & pc.is_valid(kids["items"]).to_numpy(zero_copy_only=False)
                if m.any() and first is None:
                    first = offset + int(pc.list_parent_indices(lst).to_numpy(zero_copy_only=False)[int(np.argmax(m))])
                short += int(m.sum())
            offset += len(lst)
        for k, n in nulls.items():                # auxiliary_array.json:6-12 required; param.json:8 "required": ["name"]
            if n:
                rep.add(rule, sev, f"{f}: auxiliary array {k} is null in {n} entr(ies) — a required field of an "
                        f"auxiliary array", {"file": name, "column": f"{lc}.{k}"})
        for v in sorted(names):
            if any(v in accs for accs in cv.values()) and (v == "MS:1000513" or not _is_descendant(isa, v, "MS:1000513")) \
                    or _not_a_term(ar, params, v):
                rep.add(rule, sev, f"{f}: an auxiliary array is named {v!r}, which does not descend from MS:1000513 "
                        f"(binary data array)", {"file": name, "column": f"{lc}.name"})
        if short:
            rep.add(rule, "warning", f"{f}: {short} uncompressed auxiliary array(s) hold another number of bytes than "
                    f"`items` x the size of their data_type, first in row {first} — `items` is the number of values in "
                    f"`data`", {"file": name, "column": f"{lc}.items", "row": first})
    if kind("data_processing_id") == "string":
        methods = {v for v, _ in _index_ids(ar, {**params, "_schema": params.get("_index_schema")})[0]
                   .get("data_processing_method", []) if isinstance(v, str)}
        dangling = sorted(_leaf_unique(ar, f, lc, "data_processing_id") - methods)
        if dangling:
            rep.add(rule, sev, f"{f}: auxiliary array data_processing_id {dangling[:3]} names no data processing method "
                    f"of this archive", {"file": name, "column": f"{lc}.data_processing_id"})

def p_zip_stored(ar, rule, rep, params):
    """container.md: a ZIP archive MUST store its members uncompressed (compression method STORED).
    Read from the central directory of a local or remote ZIP; unpacked directories are skipped."""
    bad = [e.filename for e in ar._cd or () if e.compress_type != zipfile.ZIP_STORED and not e.filename.endswith("/")]
    if bad:
        rep.add(rule, rule.get("severity", "error"), f"{len(bad)} ZIP member(s) are compressed; mzPeak "
                f"members MUST be stored (uncompressed): {bad[:5]}", {"file": bad[0]})

def p_member_checksum(ar, rule, rep, params):
    """Core Basic Integrity (conformance.md): each files[] entry's `checksum` is the lowercase SHA-512
    hex digest of the member's bytes (ZIP headers excluded). Rehashes every member that declares one,
    streamed; a mismatch is an error (review 2026-09-30 A1: the rewrite lane copied old digests onto
    re-encoded members). An absent member is index_files_present's finding. Under --quick only members
    up to `quick_max_bytes` are rehashed — the small metadata facets and images, which a rewrite most
    often touches — and one info finding counts the larger ones left unverified. A ZIP-encrypted member
    cannot be rehashed: an info finding (zip_member_flags reports the encryption)."""
    sev = rule.get("severity", "error")
    cap = params.get("quick_max_bytes") if params.get("_quick") else None
    skipped = 0
    for fe in _files(ar):
        name, declared = fe["name"], fe.get("checksum")
        if not (isinstance(declared, str) and declared and ar.has_member(name)):
            continue
        if ar.zip_unreadable(name):
            rep.add(rule, "info", f"{name}: not rehashed — {ar.zip_unreadable(name)}", {"file": name}, recovery="none")
            continue
        if cap is not None and ar.member_size(name) > cap:
            skipped += 1; continue
        h = hashlib.sha512()
        try:
            for block in ar.iter_member(name):
                h.update(block)
        except Exception as e:                    # bit rot in the ZIP: CRC error, truncated or encrypted member
            rep.add(rule, sev, f"{name}: the member cannot be read ({type(e).__name__}: {str(e)[:120]}) — damaged or "
                    f"encrypted, its checksum cannot be verified", {"file": name}, recovery="none")
            continue
        if h.hexdigest() != str(declared).lower():
            rep.add(rule, sev, f"{name}: SHA-512 {h.hexdigest()[:16]}… != declared checksum "
                    f"{str(declared)[:16]}… — the member changed after its index entry was written",
                    {"file": name}, recovery="recompute")
    if skipped:
        rep.add(rule, "info", f"--quick: {skipped} member(s) larger than {_fmt_bytes(cap)} not rehashed; "
                f"run without --quick to verify their checksums", recovery="none")

CURIE = re.compile(r"^[A-Za-z][A-Za-z0-9_.\-]*:[A-Za-z0-9_.\-]+$")

def _mapping_values(ar, fname, path):
    """Non-null distinct values of a dotted column_mapping path (struct fields via struct_field so the
    parent's nulls apply, list levels flattened), dictionary-decoded, in the order first seen. Read in
    batches of the one leaf the path names (a parameters list is not loaded whole for its accessions);
    the whole top-level column only where the path names no single leaf."""
    toks = path.split(".")
    pf = ar.pf(fname)
    leaf = _leaf_path(pf, path)
    ar._readable(fname, [path if leaf else toks[0]])
    seen = {}
    for b in pf.iter_batches(batch_size=LIST_BATCH, columns=[leaf or toks[0]]):
        arr = _plain(b.column(toks[0]))
        for tok in toks[1:]:
            while _is_list(arr.type):
                arr = arr.flatten()
            arr = pc.struct_field(arr, tok)
        while _is_list(arr.type):
            arr = arr.flatten()
        for v in pc.unique(arr.drop_null()).to_pylist():
            seen.setdefault(v)
    return list(seen)

def _resolve_path(schema, dotted):
    """Walk a column_mapping '.'-delimited path through struct/list nesting (list tokens are omitted
    in paths); return the leaf's arrow type (list levels unwrapped) or None if it does not resolve."""
    typ = None
    for tok in dotted.split("."):
        children = schema if typ is None else typ
        while typ is not None and _is_list(typ):
            typ = typ.value_type; children = typ
        try:
            if typ is None:
                typ = children.field(tok).type
            elif pa.types.is_struct(typ):
                typ = typ.field(tok).type
            else:
                return None
        except KeyError:
            return None
    return _unwrap(typ)

def _check_marker_curies(ar, rule, rep, params, fname, m, path, sev):
    """String term-marker values MUST be CURIEs of a child of the mapping's accession (spec d0c16b3)."""
    acc, label = m["accession"], m.get("name", path)
    cv, isa = params.get("_cv") or {}, params.get("_cv_isa") or {}
    known = lambda a: any(a in accs for accs in cv.values())
    loc = {"file": fname, "path": path}
    bad_shape, not_child, unknown, nonterm = [], [], [], []
    for v in _mapping_values(ar, fname, path):
        if not CURIE.match(v):
            bad_shape.append(v)
        elif _not_a_term(ar, params, v) or _not_a_term(ar, params, acc):
            nonterm.append(v)
        elif not known(acc) or not known(v):
            unknown.append(v)
        elif not _is_descendant(isa, v, acc) or (v == acc and not m.get("self_ok")):   # a child; the term itself only where the spec says so
            not_child.append(v)
    if bad_shape:
        rep.add(rule, sev, f"{fname}: term_marker column '{path}' ({label}) holds {len(bad_shape)} "
                f"non-CURIE value(s), e.g. {bad_shape[0]!r} — a string term marker holds CURIEs of "
                f"child terms of {acc}", loc)
    if not_child:
        rep.add(rule, sev, f"{fname}: term_marker column '{path}' ({label}) holds {len(not_child)} "
                f"CURIE(s) that are not children of {acc}, e.g. {not_child[0]}", loc)
    if nonterm:
        rep.add(rule, sev, f"{fname}: term_marker column '{path}' ({label}) holds {len(nonterm)} CURIE(s) that "
                f"are no term of the CV release the archive declares (or names such a term), e.g. {nonterm[0]} "
                f"— a string term marker holds CURIEs of child terms of {acc}", loc)
    if unknown:
        rep.add(rule, "info", f"{fname}: term_marker column '{path}' ({label}): cannot verify "
                f"{len(unknown)} value(s) as children of {acc} against the loaded CVs, "
                f"e.g. {unknown[0]} (term absent from the pinned snapshot)", loc)

def _check_unflagged_marker(ar, rule, rep, params, fname, m, typ, sev):
    """metadata-tables.md:79-84: a column that is a term marker by its content — a boolean column mapped
    to a value-less term (no has_value_type), or a string column of CURIEs of child terms of its
    accession — MUST set term_marker: true in its mapping (only the standardized columns of the
    column specs MAY omit it). A term the pinned CVs do not know, or one with a value type, is not
    judged; the string values are read outside --quick only."""
    acc, cv, isa = m["accession"], params.get("_cv") or {}, params.get("_cv_isa") or {}
    if (params.get("_cv_types") or {}).get(acc) or not any(acc in accs for accs in cv.values()):
        return
    typ = typ.value_type if pa.types.is_dictionary(typ) else typ
    loc, label = {"file": fname, "path": m["path"]}, f"column_mapping '{m.get('name', m['path'])}' ({acc})"
    if pa.types.is_boolean(typ):
        rep.add(rule, sev, f"{fname}: {label} maps the boolean column '{m['path']}' to a term without a value "
                f"type — a presence flag of that term, whose mapping MUST set term_marker: true", loc)
    elif arrow_logical(str(typ)) == "string" and not params.get("_quick"):
        vals = _mapping_values(ar, fname, m["path"])
        if vals and all(isinstance(v, str) and CURIE.match(v) and _is_descendant(isa, v, acc) for v in vals) \
                and any(v != acc for v in vals):
            rep.add(rule, sev, f"{fname}: {label}: '{m['path']}' holds CURIEs of child terms of {acc} (e.g. "
                    f"{next(v for v in vals if v != acc)}) — such a column mapping MUST set term_marker: true", loc)

def _column_terms(schema, spec_cols, mapped):
    """(path, accession, marker) of each column of a table, and of its groups one level down, that
    carries a CV term: its column_mapping's accession, else its column spec's."""
    for fld in schema:
        inner = fld.type.value_type if _is_list(fld.type) else fld.type
        cs = spec_cols.get(fld.name) or {}
        subs = [(f"{fld.name}.{c.name}", (cs.get("columns") or {}).get(c.name) or {}) for c in inner] \
            if pa.types.is_struct(inner) else []
        for path, c in [(fld.name, cs)] + subs:
            m = mapped.get(path) or {}
            acc = m.get("accession") or c.get("accession")
            if acc:
                yield path, acc, m.get("term_marker") is True or bool(c.get("term_marker"))

def _spec_col(columns, path):
    """The column spec of the dotted `path` (groups through their `columns`), else {}."""
    head, _, rest = path.partition(".")
    cs = columns.get(head) or {}
    return _spec_col(cs.get("columns") or {}, rest) if rest else cs

def _spec_markers(columns, prefix=""):
    """(dotted path, column spec) of the columns a column spec marks term_marker, groups included."""
    for name, cs in columns.items():
        if cs.get("term_marker") and cs.get("accession"):
            yield prefix + name, cs
        if "columns" in cs:
            yield from _spec_markers(cs["columns"], prefix + name + ".")

def p_column_mapping(ar, rule, rep, params):
    """Column-mapping integrity (spec 204af16, metadata-tables.md): for every files[].column_mapping[]
    entry in mzpeak_index.json, (a) the dotted `path` names a column in that file's Parquet schema
    (list/item tokens are omitted in paths, so list levels unwrap silently; a path that names none is an
    info finding — the specification is neutral on it), and (b) a mapping
    with `term_marker: true` (spec d0c16b3) points at either a BOOLEAN column (presence/absence of the
    value-less term itself, e.g. opt_calibration_spectrum MS:1000928) or a STRING/large-string column
    whose non-null values are CURIEs of a CHILD of the mapping's accession (e.g. spectrum_representation
    MS:1000525 -> MS:1000127/MS:1000128); any other type is an error, and the mapping SHOULD carry the
    term's `accession`. The type checks are schema-only and run under --quick; the string VALUE check
    (CURIE shape = error; not a descendant in the loaded CV = error; accession absent from the loaded
    CVs = info, unverifiable) reads the column and is skipped under --quick. A mapping whose
    accession is in params.units, or whose path is in params.path_units (the time columns, which the
    specification fixes to minutes), MUST NOT declare another unit. Two value columns of one group
    mapped to one term are an error. The standardized child-CURIE columns of the column spec are
    checked whether mapped or not (outside --quick). Self-gates: files without a column_mapping block
    are skipped."""
    idx = ar.index
    if not isinstance(idx, dict):
        return
    sev = rule.get("severity", "error")
    for entry in _files(ar):
        fname, mappings = Member(entry["name"]), _entry_mappings(entry)
        if not logical_table(entry) or not ar.has_file(fname):
            continue
        try:
            schema = ar.pf(fname).schema_arrow
        except Exception:
            continue        # unreadable/empty Parquet member: flagged by the structural rules, not here
        spec = (params.get("_columns_all") or {}).get(logical_table(entry) or "")
        for m in mappings:
            path = m["path"]
            typ = _resolve_path(schema, path)
            want = (params.get("units") or {}).get(m.get("accession")) or (params.get("path_units") or {}).get(path)
            if want and m.get("unit") not in (None, want):
                rep.add(rule, sev, f"{fname}: column_mapping '{m.get('name', path)}' ({m.get('accession')}) "
                        f"declares unit {m.get('unit')!r} — this column is expressed in {want}",
                        {"file": fname, "path": path})
            if typ is None:
                rep.add(rule, "info", f"{fname}: column_mapping '{m.get('name', path)}' points at "
                        f"'{path}' but no such column exists in the Parquet schema",
                        {"file": fname, "path": path})
                continue
            if m.get("term_marker") is True:
                if pa.types.is_dictionary(typ):
                    typ = typ.value_type
                if arrow_logical(str(typ)) == "string" and params.get("_quick"):
                    pass                          # the values are not read under --quick
                elif arrow_logical(str(typ)) == "string":
                    if m.get("accession"):
                        cs = dict(_spec_markers((spec or {}).get("columns", {}))).get(path, {})
                        _check_marker_curies(ar, rule, rep, params, fname, {**m, "self_ok": cs.get("self_ok")}, path, sev)
                    else:
                        bad = [v for v in _mapping_values(ar, fname, path) if not (isinstance(v, str) and CURIE.match(v))]
                        if bad:
                            rep.add(rule, sev, f"{fname}: term_marker column '{path}' holds non-CURIE value(s), e.g. "
                                    f"{bad[0]!r} — a string term marker holds CURIEs", {"file": fname, "path": path})
                elif not pa.types.is_boolean(typ):
                    rep.add(rule, sev, f"{fname}: column_mapping '{m.get('name', path)}' declares "
                            f"term_marker=true but '{path}' is {typ}, neither boolean (presence flag "
                            f"of the term) nor string (CURIEs of its child terms)",
                            {"file": fname, "path": path})
                if not m.get("accession"):
                    rep.add(rule, "warning", f"{fname}: term_marker mapping '{m.get('name', path)}' has "
                            f"no accession — a marker without its CV term identifies nothing",
                            {"file": fname, "path": path})
            elif m["accession"] and _spec_col((spec or {}).get("columns", {}), path).get("accession") != m["accession"]:
                # a standardized column mapped to its own term MAY omit term_marker (metadata-tables.md:80-81)
                _check_unflagged_marker(ar, rule, rep, params, fname, m, typ, sev)
        # two value columns of one group carrying one term (column mapping, else the column spec): a
        # parameter that occurs more than once per row MUST be stored in the parameters list
        # (metadata-tables.md:139-140, Naming and column promotion) — a rule of the metadata-table layout
        # only: signal and provenance tables have no parameters list (chunk_start / _end / _values are one array)
        seen, mapped = {}, {m["path"]: m for m in mappings}
        meta_layout = entry.get("data_kind") in ("metadata", "scans", "precursors", "selected_ions", "products")
        for path, acc, marker in _column_terms(schema, (spec or {}).get("columns", {}), mapped) if meta_layout else ():
            if marker:
                continue
            key = (path.rpartition(".")[0], acc)
            if key in seen:
                rep.add(rule, sev, f"{fname}: columns '{seen[key]}' and '{path}' both carry {acc} — a parameter "
                        f"that occurs more than once per row MUST be stored in the parameters list", {"file": fname, "path": path})
            seen.setdefault(key, path)
        # standardized child-CURIE columns (spectrum_type, activation.dissociation_method, …): the
        # mapping and its term_marker flag MAY be omitted for them, the values are checked all the same
        marked = {m["path"] for m in mappings if m.get("term_marker") is True}
        if spec and not params.get("_quick"):
            for path, cs in _spec_markers(spec.get("columns", {})):
                typ = _resolve_path(schema, path)
                if path not in marked and typ is not None and arrow_logical(str(typ)) == "string":
                    _check_marker_curies(ar, rule, rep, params, fname, {"accession": cs["accession"], "self_ok": cs.get("self_ok")}, path, sev)

_CURIE_KEYS = ("accession", "unit", "data_type", "array_type", "transform")

def _curie_refs(obj, where):
    """(value, where) for every string under a key that holds a CURIE in mzPeak JSON — param and
    column-mapping accession/unit, array-index data_type/array_type/unit/transform. Iterative: the
    JSON is untrusted and may be nested arbitrarily deep."""
    stack = [(obj, where)]
    while stack:
        node, at = stack.pop()
        if isinstance(node, dict):
            for k, v in node.items():
                if k in _CURIE_KEYS and isinstance(v, str):
                    yield v, f"{at}.{k}"
                else:
                    stack.append((v, f"{at}.{k}"))
        elif isinstance(node, list):
            stack.extend((v, f"{at}[{i}]") for i, v in enumerate(node))

# the parts of mzpeak_index.json that hold CV terms; metadata.accession / id and keys a writer adds are not
_INDEX_CURIE_BLOCKS = ("file_description", "instrument_configuration_list", "data_processing_method_list",
                       "software_list", "sample_list", "scan_settings_list", "run")

def _leaf_paths(fields, names, prefix=""):
    """Dotted paths of the string leaves called one of `names` below the top level (struct nesting
    only), e.g. chunk.mz_grid.grid_type and chunk.chunk_encoding."""
    for fld in fields:
        if pa.types.is_struct(fld.type):
            yield from _leaf_paths(fld.type, names, f"{prefix}{fld.name}.")
        elif fld.name in names and prefix and arrow_logical(str(fld.type)) == "string":
            yield prefix + fld.name

def _leaf_values(ar, fname, path):
    """Distinct non-null values of a struct-only dotted leaf, read in batches projected to that leaf
    (not the whole top-level struct — grid_type sits beside the signal lists in the chunk facet)."""
    toks, vals = path.split("."), set()
    ar._readable(fname, [path])
    for batch in ar.pf(fname).iter_batches(batch_size=BATCH_SIZE, columns=[path]):
        arr = _plain(batch.column(toks[0]))
        for tok in toks[1:]:
            arr = pc.struct_field(arr, tok)
        vals.update(pc.unique(arr.drop_null()).to_pylist())
    return vals

def _unknown(params, accs, ar):
    """The accessions of a pinned CV that its snapshot does not hold, where the archive declares a newer
    release (or none comparable) or the term is obsolete: their place in the is_a graph is unknown, so a
    rule they might satisfy cannot be judged. A term missing from the declared release itself is no
    term at all (_not_a_term), not unverifiable."""
    cv, obsolete = params.get("_cv") or {}, params.get("_cv_obsolete") or set()
    return {a for a in accs if isinstance(a, str) and a.split(":", 1)[0] in cv and a not in cv[a.split(":", 1)[0]]
            and (a in obsolete or _cv_release_unknown(ar, a.split(":", 1)[0], params))}

def _not_a_term(ar, params, v):
    """`v` is a CURIE of a bundled CV that the release the archive declares does not hold: the pinned
    snapshot lacks it, it is not obsolete, and the declared release is the pin or older (PSI-MS and UO
    never delete a term) — as array_index_valid judges array-index terms."""
    cv, code = params.get("_cv") or {}, v.split(":", 1)[0] if isinstance(v, str) else ""
    return code in cv and v not in cv[code] and v not in (params.get("_cv_obsolete") or set()) \
        and not _cv_release_unknown(ar, code, params)

def _cvmap_eval(cr, present, isa, rule, rep, emit, where, loc, markers=frozenset(), parents=frozenset(), unknown=frozenset(),
                quiet=False):
    """Apply one CvMappingRule to the set of accessions `present` at scope `where`: combination logic
    (AND/OR/XOR) over its cv_terms, plus per-term cardinality (is_repeatable). Shared by the table
    resolver (p_cv_mapping) and the JSON-metadata resolver (p_cv_mapping_json).
    `markers` are accessions the scope carries as boolean term markers (a column_mapping entry with
    term_marker: true on a boolean column — the term holds on the rows the column says, and several
    marker columns of sibling terms are how a per-row choice is written). A marker satisfies a
    required term, but it is never a second entry: it is left out of the cardinality count and out of
    XOR's "more than one".
    `parents` are the accessions of string term-marker columns: such a column holds, per row, the
    CURIE of one child of its accession, so it satisfies a term that allows children of that
    accession (or of an ancestor of it), as one entry."""
    terms = cr.get("cv_terms", [])
    logic = cr.get("cv_terms_combination_logic", "AND")
    hit = lambda accs: {i for i, t in enumerate(terms) if any(_term_matches(a, t, isa) for a in accs)}
    entries = hit(present) | {i for i, t in enumerate(terms) if t.get("allow_children")
                              and any(_is_descendant(isa, a, t.get("term_accession")) for a in parents)}
    sat = entries | hit(markers)
    ok = (len(sat) == len(terms)) if logic == "AND" else (len(sat) >= 1) if logic == "OR" \
        else (len(sat) >= 1 and len(entries) <= 1)
    if not ok and quiet:                          # the terms that could satisfy it were not read (--quick)
        return
    if not ok:
        want = ", ".join(f"{t.get('term_name')} ({t.get('term_accession')})" for t in terms)
        miss = ", ".join(terms[i].get("term_name") for i in range(len(terms)) if i not in sat) or "(combination unmet)"
        if unknown:                               # the scope carries terms the pinned snapshot lacks: unverifiable
            rep.add(rule, "info", f"{where}: CvMapping '{cr.get('id')}' cannot be verified — {sorted(unknown)[:3]} "
                    f"{'is' if len(unknown) == 1 else 'are'} not in the pinned CV snapshot (missing otherwise: {miss})",
                    loc, recovery="none")
            return
        rep.add(rule, emit, f"{where}: CvMapping '{cr.get('id')}' ({cr.get('requirement_level')}/{logic}) "
                f"requires {_CVMAP_LOGIC.get(logic, logic)} [{want}]; missing: {miss}",
                loc, recovery="none", fix=rule.get("fix"))
    for t in terms:                               # non-repeatable term must match at most one entry in scope
        if t.get("is_repeatable", True):
            continue
        matched = sorted(a for a in present if _term_matches(a, t, isa))
        if len(matched) > 1:
            rep.add(rule, emit, f"{where}: CvMapping '{cr.get('id')}': non-repeatable term {t.get('term_name')} "
                    f"({t.get('term_accession')}) matched by {len(matched)} entries: {matched}",
                    loc, recovery="none", fix=rule.get("fix"))

def _all_null(ar, name, path):
    """True when the Parquet statistics say the leaf column `path` (dotted, list levels left out)
    of table `name` holds only nulls; False when it holds a value or the statistics do not say."""
    if not ar.pf(name).metadata.num_rows:
        return False
    found = False
    for cc in ar.chunks(name):
        if re.sub(r"\.list\.(element|item)", "", cc.path_in_schema) == path:
            st = cc.statistics if cc.is_stats_set else None
            if st is None or not st.has_null_count or st.null_count < cc.num_values:
                return False
            found = True
    return found

def _bool_true(ar, name, path, quick):
    """Does the boolean leaf `path` of table `name` hold true in some row? From the footer statistics
    (max) where every column chunk has them, else read outside --quick; None when it cannot be told."""
    st = [cc.statistics if cc.is_stats_set else None for cc in ar.chunks(name)
          if re.sub(r"\.list\.(element|item)", "", cc.path_in_schema) == path]
    if st and all(x is not None and (x.has_min_max or (x.has_null_count and x.num_values == 0)) for x in st):
        return any(x.has_min_max and bool(x.max) for x in st)
    if quick:
        return None
    for (arr,) in ar.iter_batches(name, path):
        if pc.any(pc.fill_null(arr, False)).as_py():
            return True
    return False

def _list_has_element(ar, name, group, item, quick):
    """Does some row of the list-of-struct column `group` hold a non-null element (an instance of its
    scope)? A plain leaf the statistics do not call all-null says yes; otherwise one leaf is read,
    outside --quick, and the non-null elements are counted: an element whose limits are null, or held
    only in its parameters list, is one. Under --quick the statistics alone decide."""
    if any(not pa.types.is_nested(c.type) and not _all_null(ar, name, f"{group}.{c.name}") for c in item):
        return True
    if quick:
        return False
    try:
        ar._readable(name, [group])
    except EncryptedColumn:
        return True                               # cannot be read: judged, as an encrypted plain leaf is
    pf = ar.pf(name)
    leaf = next((pf.schema.column(i).path for i in range(len(pf.schema))
                 if pf.schema.column(i).path.split(".")[0] == group), None)
    if leaf is None:
        return False
    for b in pf.iter_batches(batch_size=LIST_BATCH, columns=[leaf]):
        flat = pc.list_flatten(_plain(b.column(group)))
        if len(flat) - flat.null_count:
            return True
    return False

def p_cv_mapping(ar, rule, rep, params):
    """CV term placement over the metadata tables (PSI CvMapping model — see docs/cv-mapping-design.md).
    Consumes a bundled CvMapping file (params._mapping, the spec's table_rules.json); params.path_map
    maps a rule's scope_path to a table and, for a nested scope, the group inside it
    ({"file": "spectra_metadata_precursors", "group": "activation"}); a scope without an entry is not
    evaluated. The terms a scope carries are gathered at table level:
      - a column this specification defines carries the term of its column spec (`accession`);
      - any column carries the accession of its column_mapping entry;
      - a term-marker column (term_marker: true, or a defined column marked so) counts as a marker:
        boolean -> the term itself, string -> one child of the term per row (see _cvmap_eval);
      - the accessions in the scope's `parameters` list (read outside --quick).
    A column whose Parquet statistics say it holds only nulls carries nothing, and so does a boolean
    marker with no true value (metadata-tables.md:83-84: false or null is absence). A list group
    (scan_windows) with no non-null element in any row has no instance and is not judged; an element
    whose columns are null, or that holds its terms only in its parameters list, is one. A struct group
    the column spec defines (activation) and the table leaves out is null in every row: an empty scope,
    judged like an all-null group. Under --quick a scope with a `parameters` column is not judged (its
    terms may sit there, unread).
    MUST emits at this rule's severity; SHOULD -> warning; MAY is not enforced.
    ponytail: table level, not row level — a term some rows carry satisfies the rule for the table;
    evaluate per row if a per-entity verdict is needed."""
    mapping = params.get("_mapping")
    if not mapping:
        return
    isa, pathmap, specs = params.get("_cv_isa", {}), params.get("path_map", {}), params.get("_columns_all", {})
    sev_must = rule.get("severity", "warning")
    for cr in mapping.get("cv_mapping_rule_list", []):
        if cr.get("requirement_level") == "MAY":
            continue
        loc = pathmap.get(cr.get("scope_path"))
        if not loc or not ar.has_file(loc["file"]):
            continue
        f, group = loc["file"], loc.get("group")
        pf = ar.pf(f)
        if not pf.metadata.num_rows:
            continue                              # an empty table has no instance of the scope
        fields, defined = pf.schema_arrow, specs.get(loc.get("schema_key", f), {}).get("columns", {})
        prefix, listed = (group + "." if group else ""), False
        emit = sev_must if cr.get("requirement_level") == "MUST" else "warning"
        where = f"{ar._fname(f)}" + (f" [{group}]" if group else "")
        if group:
            if group not in fields.names:
                if defined.get(group, {}).get("type") == "struct":   # every row has it (spectra.md:273): null throughout
                    _cvmap_eval(cr, set(), isa, rule, rep, emit, where + " (group absent)", {"file": ar._fname(f)})
                continue                          # a list group left out (scan_windows): no instance
            listed = arrow_logical(str(fields.field(group).type)) == "list"
            fields, defined = _unwrap(fields.field(group).type), defined.get(group, {}).get("columns", {})
            if not pa.types.is_struct(fields):
                continue
            if listed and not _list_has_element(ar, f, group, fields, params.get("_quick")):
                continue                          # no element in any row: no instance of the scope
        mapped = {m.get("path"): m for m in _column_mappings(ar, f)}
        present, markers, parents = set(), set(), set()
        for fld in fields:
            path, cs = prefix + fld.name, defined.get(fld.name, {})
            m = mapped.get(path, {})
            acc = m.get("accession") if isinstance(m.get("accession"), str) else cs.get("accession")
            if not acc or pa.types.is_nested(fld.type) or _all_null(ar, f, path):
                continue
            if m.get("term_marker") is True or cs.get("term_marker"):
                if pa.types.is_boolean(fld.type):
                    if _bool_true(ar, f, path, params.get("_quick")) is not False:
                        markers.add(acc)          # true in some row (unknown under --quick: not held against it)
                elif params.get("_quick") or arrow_logical(str(fld.type)) != "string":
                    parents.add(acc)              # unread: one child of acc per row
                else:                             # the child terms themselves, per row (no second entry)
                    markers |= {v for v in _mapping_values(ar, ar._fname(f), path) if isinstance(v, str)}
            else:
                present.add(acc)
        plist = next((_unwrap(fld.type) for fld in fields if fld.name == "parameters"), None)
        if plist is not None and pa.types.is_struct(plist) and plist.get_field_index("accession") >= 0 \
                and arrow_logical(str(plist.field("accession").type)) == "string":
            if params.get("_quick"):
                continue
            # per-row entries: they satisfy a required term, but rows of different types (MS1 + MSn) are
            # no second entry of one spectrum (cardinality and XOR are per row, not per table)
            markers |= {a for a in _leaf_distinct(ar, ar._fname(f), prefix + "parameters.accession") if isinstance(a, str)}
        _cvmap_eval(cr, present, isa, rule, rep, emit, where, {"file": ar._fname(f)}, markers, parents,
                    _unknown(params, present | markers | parents, ar), quiet=bool(params.get("_quick") and parents))

def _key_walk(schema, root, inst, store, keys, refs, path):
    """Walk a JSON document along its schema, collecting the values at properties the schema marks
    `x-key-space` (an identifier of that key space) and `x-references` (a reference into one)."""
    ref = schema.get("$ref")
    if isinstance(ref, str):
        base, _, frag = ref.partition("#")
        root = store.get(base, root) if base else root
        schema = root
        for part in (p for p in frag.split("/") if p):
            schema = schema.get(part, {}) if isinstance(schema, dict) else {}
    if not isinstance(schema, dict):
        return
    num = lambda v: int(v) if isinstance(v, float) and v.is_integer() else v   # draft-07: 1.0 is an integer
    if "x-key-space" in schema and inst is not None:
        keys.setdefault(schema["x-key-space"], []).append((num(inst), path))
    if "x-references" in schema:
        refs += [(schema["x-references"], num(v), path) for v in (inst if isinstance(inst, list) else [inst]) if v is not None]
    if isinstance(inst, dict):
        for k, v in inst.items():
            sub = (schema.get("properties") or {}).get(k)
            if isinstance(sub, dict):
                _key_walk(sub, root, v, store, keys, refs, f"{path}.{k}")
    elif isinstance(inst, list) and isinstance(schema.get("items"), dict):
        for i, v in enumerate(inst):
            _key_walk(schema["items"], root, v, store, keys, refs, f"{path}[{i}]")

def _index_ids(ar, params):
    """({key space: [(id, where)]}, [(key space, referenced id, where)]) of mzpeak_index.json, read off
    the x-key-space / x-references annotations of the bundled index schema."""
    keys, refs = {}, []
    schema = params.get("_schema")
    if schema is not None and isinstance(ar.index, dict):
        _key_walk(schema, schema, ar.index, params.get("_schema_store", {}), keys, refs, "mzpeak_index.json")
    return keys, refs

def p_id_references(ar, rule, rep, params):
    """index-file.md, File-level metadata: the `id` of every entry of a metadata list MUST be unique
    within its list, and a reference (software_id, default_instrument_configuration_id, …) names an
    existing id of the list its schema declares (x-key-space / x-references). A key space in
    params.warn_spaces (cv, target: not named by the MUST, unique only by the lower-case definition
    of x-key-space) reports a duplicate as a warning. A reference at a path of params.soft_when_empty
    (the run's schema-required defaults) into a key space the archive leaves empty is a warning: the
    archive cannot satisfy it there. Every other unresolved reference stays an error. Index-only."""
    sev, weak = rule.get("severity", "error"), set(params.get("warn_spaces", []))
    soft = {"mzpeak_index.json." + p for p in params.get("soft_when_empty", [])}
    keys, refs = _index_ids(ar, params)
    known = {}
    for space, vals in keys.items():
        seen = known.setdefault(space, {})
        for v, where in vals:
            k = json.dumps(v, sort_keys=True)
            if k in seen:
                rep.add(rule, "warning" if space in weak else sev, f"{where}: id {v!r} is already used at {seen[k]} — "
                        + (f"identifiers of the key space '{space}' must be unique (x-key-space, index-file.md)"
                           if space in weak else f"ids MUST be unique within their list ({space})"), {"path": where})
            seen.setdefault(k, where)
    for space, v, where in refs:
        if json.dumps(v, sort_keys=True) not in known.get(space, {}):
            # ms_run.json requires the run's defaults even where the archive has nothing to point at (no
            # source files, spectra.md:103); ms_run.md:13 asks only that the run SHOULD be populated
            weak_ref = not known.get(space) and where in soft
            rep.add(rule, "warning" if weak_ref else sev,
                    f"{where}: {v!r} names no {space} id of this archive"
                    + ("" if known.get(space) else f" (the archive defines no {space} at all)")
                    + ("" if weak_ref else " — a reference MUST resolve (conformance.md:71)"), {"path": where})

def p_foreign_key(ar, rule, rep, params):
    """Every value of file.column exists in ref_file.ref_column, or — with ref_space — among the ids
    of that key space of mzpeak_index.json (e.g. scans.instrument_configuration_id against
    `instrument_configuration`). allow_null: a null is no reference."""
    f, col = params["file"], params["column"]
    if not has(ar, f, col) or arrow_logical(ar.fields(f)[col]) not in ("string", "int", "uint"):
        return                                    # a nested (list, struct, map) or other type: the columns rule's finding
    if params.get("ref_space"):
        parent = {v for v, _ in _index_ids(ar, params)[0].get(params["ref_space"], [])
                  if isinstance(v, (str, int)) and not isinstance(v, bool)}
        target = f"{params['ref_space']} id of mzpeak_index.json"
    else:
        rf, rc = params["ref_file"], params["ref_column"]
        if not has(ar, rf, rc): return
        parent = {x for x in ar.column(rf, rc).to_pylist() if x is not None}
        target = f"{rf}.{rc}"
    child_unique = set(); has_null = False
    for (arr,) in ar.iter_batches(f, col):
        has_null = has_null or bool(arr.null_count)
        child_unique.update(pc.unique(arr.drop_null()).to_pylist())
    missing = sorted(x for x in child_unique if x not in parent)
    flag_null = has_null and not params.get("allow_null", False)
    if missing or flag_null:
        parts = []
        if missing: parts.append(f"{len(missing)} value(s) name no {target} (e.g. {missing[:3]})")
        if flag_null: parts.append("null values present")
        rep.add(rule, rule.get("severity", "error"), f"{f}.{col}: " + "; ".join(parts), {"file": f, "column": col})

def _written_curies(ar, quick, specs=None):
    """(value, where) for the CURIEs an archive writes where the specification puts them: accession /
    unit / data_type / array_type / transform in the index blocks the schemas define (files[] column
    mappings and parameters, the metadata blocks of _INDEX_CURIE_BLOCKS) and in the array index of
    each table's footer (`<entity_type>_array_index`; other footer keys are a writer's own, as are
    metadata.accession and unknown metadata keys) and, outside --quick, the values of string
    term-marker columns, of grid_type and chunk_encoding columns, of the auxiliary arrays'
    data_type / compression / unit, and the accession / unit of every param struct of the metadata
    tables (parameters lists at any depth, an auxiliary array's name)."""
    if bool(quick) in ar._curies:
        return ar._curies[bool(quick)]
    idx = ar.index if isinstance(ar.index, dict) else {}
    md = idx.get("metadata") if isinstance(idx.get("metadata"), dict) else {}
    refs = ar._curies[bool(quick)] = (
        [r for fe in _files(ar) for k in ("column_mapping", "parameters")
         for r in _curie_refs(fe.get(k), f"mzpeak_index.json:files[{fe['name']}].{k}")]
        + [r for k in _INDEX_CURIE_BLOCKS for r in _curie_refs(md.get(k), f"mzpeak_index.json:metadata.{k}")])
    for t, name, fe in _tables_of(ar):
        pf = ar.pf(name)
        key = f"{fe['entity_type']}_array_index"
        try:
            doc = json.loads((pf.metadata.metadata or {}).get(key.encode(), b"null"))
        except (ValueError, RecursionError):      # (nested deeper than the parser goes: Python < 3.12)
            doc = None                            # not JSON: array_index_valid's finding
        refs += _curie_refs(doc, f"{name}:{key}")
        if quick:
            continue
        schema = pf.schema_arrow
        for m in _entry_mappings(fe):
            path = m["path"] if m.get("term_marker") is True else None
            typ = _resolve_path(schema, path) if path else None
            if typ is not None and arrow_logical(str(typ)) == "string":
                refs += [(v, f"{name}:{path}") for v in _mapping_values(ar, name, path)]
        mapped = {m["path"] for m in _entry_mappings(fe) if m.get("term_marker") is True}
        for path, cs in _spec_markers((specs or {}).get(t, {}).get("columns", {})):
            typ = _resolve_path(schema, path)
            if path not in mapped and typ is not None and arrow_logical(str(typ)) == "string":
                refs += [(v, f"{name}:{path}") for v in _mapping_values(ar, name, path)]
        aux = _unwrap(schema.field("auxiliary_arrays").type) if "auxiliary_arrays" in schema.names else None
        for leaf in ("data_type", "compression", "unit") if aux is not None and pa.types.is_struct(aux) else ():
            if aux.get_field_index(leaf) >= 0 and arrow_logical(str(aux.field(leaf).type)) == "string":
                refs += [(v, f"{name}:auxiliary_arrays.{leaf}") for v in _leaf_unique(ar, name, "auxiliary_arrays", leaf)]
        for path in _leaf_paths(schema, ("grid_type", "chunk_encoding")):
            refs += [(v, f"{name}:{path}") for v in _leaf_values(ar, name, path)]
        for node in _param_nodes(schema):
            for leaf in ("accession", "unit"):
                vals = set()
                for arr in _param_batches(ar, name, node, (leaf,)):
                    vals.update(pc.unique(pc.struct_field(arr, leaf).drop_null()).to_pylist())
                refs += [(v, f"{name}:{node}.{leaf}") for v in sorted(vals, key=str)]
    return refs

def _leaf_distinct(ar, name, dotted):
    """Distinct non-null values of the leaf at `dotted` (list levels left out, as in column mappings),
    read in batches projected to that one Parquet leaf — never its neighbours (auxiliary array data).
    ponytail: list levels are recognised by their 'list.element' / 'list.item' tokens in the leaf path."""
    pf, toks = ar.pf(name), dotted.split(".")
    plain = lambda p: [t for t in p.split(".") if t not in ("list", "element", "item")]
    leaf = next((p for p in (pf.schema.column(i).path for i in range(len(pf.schema))) if plain(p) == toks), None)
    if leaf is None:
        return set()
    ar._readable(name, [dotted])
    vals = set()
    for b in pf.iter_batches(batch_size=LIST_BATCH, columns=[leaf]):
        arr = _plain(b.column(toks[0]))
        for tok in toks[1:] + [None]:
            while _is_list(arr.type):
                arr = arr.flatten()
            arr = pc.struct_field(arr, tok) if tok else arr
        arr = arr.dictionary_decode() if pa.types.is_dictionary(arr.type) else arr
        vals.update(pc.unique(arr.drop_null()).to_pylist())
    return vals

def _cv_entries(ar, params):
    """The cv_list entries with a string id, and the ids of those with a non-empty string uri and version."""
    cvl = _dig(ar.index or {}, params.get("list", "metadata.cv_list"))
    cvl = [e for e in cvl if isinstance(e, dict) and isinstance(e.get("id"), str)] if isinstance(cvl, list) else []
    full = {e["id"] for e in cvl if all(isinstance(e.get(k), str) and e[k].strip() for k in ("uri", "version"))}
    return cvl, full

def _cv_used(ar, params, declared):
    """{CV prefix: (first CURIE, where)} of the CURIEs _written_curies gathers. A secondary namespace of a
    declared CV (PEFF, the NCIT stubs of the PSI-MS file) is declared with it; a vocabulary of its own
    (UO) is not, even where another file imports some of its terms."""
    used, cv = {}, params.get("_cv") or {}
    for v, where in _written_curies(ar, params.get("_quick"), params.get("_columns_all")):
        code = v.split(":", 1)[0] if isinstance(v, str) and CURIE.match(v) else None
        if code and not (code not in cv and any(v in cv.get(d, ()) for d in declared)):
            used.setdefault(code, (v, where))
    return used

def p_cv_list_consistency(ar, rule, rep, params):
    """conformance.md:25: metadata.cv_list declares every CV prefix used anywhere in the archive (the
    CURIEs _written_curies gathers), "with uri and version": a used prefix whose every entry has an empty
    uri or version is an error too. An undeclared prefix without a bundled snapshot, in an archive that
    declares a CV this validator holds no snapshot of (EFO), is a warning: it may be a namespace that CV
    carries (cv_list.md:23 "though there may be others"), which cannot be told here. A declared version
    NEWER than the profile's pinned snapshot is an info finding about this validator, not the archive:
    its CURIE checks run against the older copy."""
    sev = rule.get("severity", "error")
    cvl, full = _cv_entries(ar, params)
    declared, cv = {e["id"] for e in cvl}, params.get("_cv") or {}
    used = _cv_used(ar, params, declared)
    for code in sorted((set(used) & declared) - full):
        v, where = used[code]
        rep.add(rule, sev, f"CV '{code}' is used ({v} at {where}) but its metadata.cv_list entry has an empty uri or "
                f"version — every CV prefix used MUST be declared with uri and version (conformance.md:25)",
                {"path": "metadata.cv_list"})
    unbundled = sorted(d for d in declared if d not in cv)
    # cv_list.md: the id SHOULD be the CURIE prefix, "though there may be others" — an entry that no
    # CURIE names and whose id / full_name / uri carries the prefix as a word (id "PSI-MS", uri
    # .../psi-ms.obo for MS) may declare that vocabulary under another id: then it is the SHOULD.
    # ponytail: a word match, not the vocabulary's identity (the OBO behind the uri is not fetched)
    words = lambda e: set(re.split(r"[^a-z0-9]+", " ".join(str(e.get(k) or "") for k in ("id", "full_name", "uri")).lower()))
    for code in sorted(set(used) - declared):
        v, where = used[code]
        spare = sorted(e["id"] for e in cvl if e["id"] not in used and code.lower() in words(e))
        if spare:
            rep.add(rule, "warning", f"CV '{code}' is used ({v} at {where}) and no metadata.cv_list entry has the id "
                    f"'{code}'; the entry {spare} seems to declare it under another id — the id SHOULD be "
                    f"the CURIE prefix (cv_list.md)", {"path": where})
            continue
        if code not in cv and unbundled:
            rep.add(rule, "warning", f"CV '{code}' is used ({v} at {where}) and has no metadata.cv_list entry; it may be a "
                    f"namespace carried by the declared {unbundled}, of which this validator holds no snapshot "
                    f"(cv_list.md:23 'though there may be others') — declare it if it is a vocabulary of its own "
                    f"(conformance.md:25)", {"path": where})
            continue
        rep.add(rule, sev, f"CV '{code}' is used ({v} at {where}) but not declared in metadata.cv_list "
                f"(declared: {sorted(declared)}) — every CV prefix used MUST "
                f"be declared", {"path": where})
    pinned = params.get("_cv_versions", {})       # {id: pinned version} from the profile
    # _vkey orders dotted ("4.1.248") and date ("2026-01-16") versions each consistently with itself;
    # it cannot compare across schemes, so only versions with the same component count are compared.
    for e in cvl:
        if not (e["id"] in pinned and e.get("version")):
            continue
        declared_v, pinned_v = str(e["version"]), str(pinned[e["id"]])
        dk, pk = _vkey(declared_v), _vkey(pinned_v)
        if len(dk) == len(pk) and dk > pk:
            rep.add(rule, "info", f"cv_list declares {e['id']} version {declared_v}, newer than the "
                    f"profile's pinned {pinned_v} — update the validator's bundled {e['id']} CV snapshot "
                    f"(CURIEs currently resolve against the older pinned copy)")

def _other_release(declared, pinned, code):
    """metadata.cv_list declares CV `code` at a version other than the profile's pinned one (or none)."""
    return code in declared and str(declared[code] or "").strip().lstrip("vV") != str(pinned.get(code))

def p_cv_terms_exist(ar, rule, rep, params):
    """Written accessions exist in their vocabulary: cv_list pins each CV to a fixed release, so a
    CURIE should name a term of it. Checks the CURIEs _written_curies gathers and warns once per CURIE
    of a bundled CV (MS, UO, IMS) that the pinned snapshot lacks or marks obsolete, naming the CV, the
    pinned version and the declared one. Other CV prefixes are not checkable here and are skipped.
    Info instead of the warning where the declared release may differ: a term the pin lacks when the
    archive declares a newer release; a term the pin marks obsolete when it declares an older (or
    incomparable) one, in which it may be live. PSI-MS obsoletes terms and never deletes them, so a
    term the pin lacks warns for an older declared release.
    ponytail: one pinned snapshot per CV stands in for the declared release — a term added between the
    declared and the pinned release passes."""
    cv, obsolete, pinned = params.get("_cv") or {}, params.get("_cv_obsolete") or set(), params.get("_cv_versions") or {}
    cvl = _dig(ar.index or {}, "metadata.cv_list")
    declared = {e["id"]: e.get("version") for e in (cvl if isinstance(cvl, list) else [])
                if isinstance(e, dict) and isinstance(e.get("id"), str)}
    other = lambda code: _other_release(declared, pinned, code)
    missing = {}                                  # CURIE -> [first place written, times written]
    for v, where in _written_curies(ar, params.get("_quick"), params.get("_columns_all")):
        if isinstance(v, str) and CURIE.match(v):
            code = v.split(":", 1)[0]
            if code in cv and v not in cv[code]:
                missing.setdefault(v, [where, 0])[1] += 1
    for v, (where, n) in sorted(missing.items()):
        code = v.split(":", 1)[0]
        dk, pk = _vkey(declared.get(code) or ""), _vkey(pinned.get(code) or "")
        newer = declared.get(code) and len(dk) == len(pk) and dk > pk   # then the validator is behind, not the archive
        state = "obsolete in" if v in obsolete else "not a term of"
        decl = f" (the archive declares {code} {declared[code]})" if declared.get(code) not in (None, pinned.get(code)) else ""
        more = f" and {n - 1} more place(s)" if n > 1 else ""
        soft = (newer and v not in obsolete) or (not newer and v in obsolete and other(code))
        rep.add(rule, "info" if soft else rule.get("severity", "warning"),
                f"{v} is {state} the pinned {code} {pinned.get(code)} "
                f"snapshot{decl}; written at {where}{more}", {"path": where})

def p_param_names(ar, rule, rep, params):
    """param.md: writers SHOULD write the name the controlled vocabulary gives a term; readers MUST NOT
    reject a parameter whose name differs — so a warning, never an error. Compares, case-insensitively,
    the `name` of every controlled parameter (string accession and name) of the index metadata blocks
    and files[].parameters and, outside --quick, of every param struct of the metadata tables
    (_param_nodes), with the name of its term in the pinned snapshot (OBO escapes decoded: MS:1001476 is
    'X!Tandem'; the escaped spelling copied from the OBO text passes too); one finding per (accession,
    written name). Terms the snapshot lacks or marks obsolete are cv_terms_exist's. Column mappings
    are left out: their `name` labels a column. Info instead of the warning when metadata.cv_list
    declares that CV at a version other than the pinned one: the name may be the declared release's.
    ponytail: one pinned snapshot per CV; the names of other releases are not bundled."""
    names, obsolete = params.get("_cv_names") or {}, params.get("_cv_obsolete") or set()
    cv, pinned = params.get("_cv") or {}, params.get("_cv_versions") or {}
    cvl = _dig(ar.index or {}, "metadata.cv_list")
    declared = {e["id"]: e.get("version") for e in (cvl if isinstance(cvl, list) else [])
                if isinstance(e, dict) and isinstance(e.get("id"), str)}
    known = lambda a: a.split(":", 1)[0] in cv and a in cv[a.split(":", 1)[0]] and a not in obsolete and a in names
    seen = {}                                     # (accession, written name) -> places written
    idx = ar.index if isinstance(ar.index, dict) else {}
    md = idx.get("metadata") if isinstance(idx.get("metadata"), dict) else {}
    stack = [(fe.get("parameters"), f"mzpeak_index.json:files[{fe['name']}].parameters") for fe in _files(ar)]
    stack += [(md.get(k), f"mzpeak_index.json:metadata.{k}") for k in _INDEX_CURIE_BLOCKS]
    while stack:                                  # iterative: the JSON is untrusted and may nest deeply
        node, at = stack.pop()
        if isinstance(node, dict):
            if isinstance(node.get("accession"), str) and isinstance(node.get("name"), str):
                seen.setdefault((node["accession"], node["name"]), []).append(at)
            stack += [(v, f"{at}.{k}") for k, v in node.items() if isinstance(v, (dict, list))]
        elif isinstance(node, list):
            stack += [(v, f"{at}[{i}]") for i, v in enumerate(node) if isinstance(v, (dict, list))]
    text = lambda a: pc.cast(a.dictionary_decode() if pa.types.is_dictionary(a.type) else a, pa.large_string())
    for t, name, fe in (() if params.get("_quick") else _tables_of(ar)):
        for node in _param_nodes(ar.pf(name).schema_arrow):
            for arr in _param_batches(ar, name, node, ("accession", "name")):
                pairs = pc.unique(pc.binary_join_element_wise(text(pc.struct_field(arr, "accession")),
                                                              text(pc.struct_field(arr, "name")),
                                                              pa.scalar("\t", pa.large_string())).drop_null())
                for p in pairs.to_pylist():
                    places = seen.setdefault(tuple(p.split("\t", 1)), [])
                    if f"{name}:{node}" not in places:
                        places.append(f"{name}:{node}")
    for (acc, written), places in sorted(seen.items()):
        if known(acc) and names[acc].casefold() not in (written.strip().casefold(), _obo_unescape(written.strip()).casefold()):
            code = acc.split(":", 1)[0]
            other = _other_release(declared, pinned, code)
            rep.add(rule, "info" if other else rule.get("severity", "warning"),
                    f"{acc} is named {names[acc]!r} in the pinned {code} {pinned.get(code)}, "
                    f"written {written!r} at {min(places)}" + (f" and {len(places) - 1} more place(s)" if len(places) > 1 else "")
                    + (f"; the archive declares {code} {declared[code]!r}, whose names this validator does not bundle"
                       if other else " — writers SHOULD write the CV's name (param.md; readers resolve by accession)"),
                    {"path": min(places)})

# --- Provenance (schemas/provenance.md). Key-less checks only: the table's structure, the CMS
# structure of each signature, and the Digest Process recomputed against its message-digest
# attribute. The signature values, signer certificates and chains of trust need keys and roots of
# trust: they are not verified, and no report claims an archive is signed or verified.
_OID_SIGNED_DATA, _OID_DATA, _OID_SHA512 = "1.2.840.113549.1.7.2", "1.2.840.113549.1.7.1", "2.16.840.1.101.3.4.2.3"
_OID_CONTENT_TYPE, _OID_MESSAGE_DIGEST = "1.2.840.113549.1.9.3", "1.2.840.113549.1.9.4"
_OID_CONTENT_REFERENCE = "1.2.840.113549.1.9.16.2.10"
_SIG_ALGS = {"1.3.101.112": "Ed25519", "1.2.840.10045.4.3.4": "ECDSA with SHA-512", "2.16.840.1.101.3.4.3.17":
             "ML-DSA-44", "2.16.840.1.101.3.4.3.18": "ML-DSA-65", "2.16.840.1.101.3.4.3.19": "ML-DSA-87"}

def _der(b):
    """The DER elements that follow each other in bytes `b`, as [(tag, content)]. ValueError for what is
    not definite-length DER: indefinite lengths (BER), multi-byte tags, values running past the end.
    ponytail: lenient on DER's canonical rules (minimal lengths, SET OF order); a CMS library is the ceiling."""
    out, i = [], 0
    while i < len(b):
        if i + 2 > len(b) or b[i] & 0x1F == 0x1F:
            raise ValueError("truncated DER or multi-byte tag")
        tag, n, i = b[i], b[i + 1], i + 2
        if n & 0x80:
            k = n & 0x7F
            if not 0 < k <= 4 or i + k > len(b):
                raise ValueError("indefinite or oversized DER length")
            n, i = int.from_bytes(b[i:i + k], "big"), i + k
        if i + n > len(b):
            raise ValueError("DER value runs past its end")
        out.append((tag, b[i:i + n])); i += n
    return out

def _der1(b, tag):
    """The content of the one DER element `b` holds, which must have `tag`."""
    els = _der(b)
    if len(els) != 1 or els[0][0] != tag:
        raise ValueError(f"expected one DER element of tag 0x{tag:02x}")
    return els[0][1]

def _oid(b):
    """Dotted form of an OBJECT IDENTIFIER's content.
    ponytail: at most 1024 content bytes — one long arc costs time quadratic in its length; real OIDs
    (2.25.<uuid>: 20 bytes) are far shorter. Arc values are not bounded (UUID arcs reach 2^128)."""
    if len(b) > 1024:
        raise ValueError(f"OBJECT IDENTIFIER of {len(b)} bytes")
    if not b or b[-1] & 0x80:
        raise ValueError("malformed OBJECT IDENTIFIER")
    arcs, v = [], 0
    for x in b:
        v = (v << 7) | (x & 0x7F)
        if not x & 0x80:
            arcs.append(v); v = 0
    first = min(arcs[0] // 40, 2)
    return ".".join(map(str, [first, arcs[0] - 40 * first] + arcs[1:]))

def _alg(b):
    """An AlgorithmIdentifier's content -> (OID, parameters element (tag, content) or None if absent)."""
    els = _der(b)
    if not 1 <= len(els) <= 2 or els[0][0] != 0x06:
        raise ValueError("malformed AlgorithmIdentifier")
    return _oid(els[0][1]), (els[1] if len(els) == 2 else None)

def _cms_signers(sig, info=None):
    """Key-less reading of one CMS signature (RFC 5652) against provenance.md: (problems, the
    message-digest attribute value of each SignerInfo). ValueError when `sig` is no DER ContentInfo.
    The signed attributes content-type and message-digest each appear once (RFC 5652 11.1, 11.2): a
    SignerInfo with two of either is a problem and yields no digest. `info`, a dict, receives
    "signatures" (each SignerInfo's signature value, not verified) and "references" (the
    originatorSignatureValue of each content-reference signed attribute, RFC 2634 2.11).
    Not read: certificates, CRLs, unsigned attributes."""
    ci = _der(_der1(sig, 0x30))
    if len(ci) != 2 or ci[0][0] != 0x06 or ci[1][0] != 0xA0:
        raise ValueError("not a CMS ContentInfo")
    ctype = _oid(ci[0][1])
    if ctype != _OID_SIGNED_DATA:
        return [f"its content type is {ctype}, not signed-data ({_OID_SIGNED_DATA})"], []
    # SignedData: version, digestAlgorithms SET, encapContentInfo, [0] certificates, [1] crls, signerInfos SET
    sd = _der(_der1(ci[1][1], 0x30))
    if len(sd) < 4 or sd[2][0] != 0x30 or sd[-1][0] != 0x31:
        raise ValueError("malformed SignedData")
    problems, digests, info = [], [], {} if info is None else info
    econt = _der(sd[2][1])
    if not econt or econt[0][0] != 0x06 or _oid(econt[0][1]) != _OID_DATA:
        problems.append(f"its encapsulated content type is not data ({_OID_DATA})")
    infos = _der(sd[-1][1])
    if not infos:
        problems.append("its SignedData has no SignerInfo")
    for k, (tag, si) in enumerate(infos):
        who = f"SignerInfo {k + 1}" if len(infos) > 1 else "the SignerInfo"
        # SignerInfo: version, sid, digestAlgorithm, [0] signedAttrs?, signatureAlgorithm, signature, [1] unsignedAttrs?
        f = _der(si) if tag == 0x30 else []
        attrs = f[3][1] if len(f) > 3 and f[3][0] == 0xA0 else None
        rest = f[3 + (attrs is not None):]
        if len(f) < 3 or not rest or f[2][0] != 0x30 or rest[0][0] != 0x30:
            raise ValueError("malformed SignerInfo")
        oid, par = _alg(f[2][1])
        if oid != _OID_SHA512:
            problems.append(f"{who}'s digestAlgorithm is {oid}, not SHA-512 ({_OID_SHA512})")
        elif par is not None and par != (0x05, b""):
            problems.append(f"{who}'s SHA-512 digestAlgorithm has parameters other than NULL — they MUST be absent or NULL")
        oid, par = _alg(rest[0][1])
        if oid not in _SIG_ALGS:
            problems.append(f"{who}'s signatureAlgorithm is {oid}, none of the accepted Ed25519, ECDSA with SHA-512, "
                            f"ML-DSA-44/65/87")
        elif par is not None and par[1]:
            problems.append(f"{who}'s signatureAlgorithm ({_SIG_ALGS[oid]}) has parameters — they MUST be absent")
        found = {}                                # attribute type -> [its values, per instance]
        for t, a in _der(attrs) if attrs is not None else []:
            av = _der(a) if t == 0x30 else []
            if len(av) == 2 and av[0][0] == 0x06 and av[1][0] == 0x31:
                found.setdefault(_oid(av[0][1]), []).append(_der(av[1][1]))
        if len(rest) > 1 and rest[1][0] == 0x04:
            info.setdefault("signatures", []).append(rest[1][1])
        for t, v in (x for vals in found.get(_OID_CONTENT_REFERENCE, []) for x in vals):
            try:                                  # ContentReference: contentType, identifier, originatorSignatureValue
                cr = _der(v) if t == 0x30 else []
            except ValueError:
                cr = []
            if [x[0] for x in cr] == [0x06, 0x04, 0x04]:
                info.setdefault("references", []).append(cr[2][1])
            else:
                problems.append(f"{who}'s content-reference is no ContentReference (RFC 2634 2.11)")
        dup = [f"{len(found[o])} {what} signed attributes (RFC 5652 {sec}: exactly one)" for o, what, sec in
               ((_OID_CONTENT_TYPE, "content-type", "11.1"), (_OID_MESSAGE_DIGEST, "message-digest", "11.2"))
               if len(found.get(o, ())) > 1]
        if dup:
            problems.append(f"{who} has " + " and ".join(dup))
            continue
        ct = (found.get(_OID_CONTENT_TYPE) or [None])[0]
        if not (ct and len(ct) == 1 and ct[0][0] == 0x06 and _oid(ct[0][1]) == _OID_DATA):
            problems.append(f"{who} has no content-type signed attribute of value data ({_OID_DATA})")
        md = (found.get(_OID_MESSAGE_DIGEST) or [None])[0]
        if md and len(md) == 1 and md[0][0] == 0x04:
            digests.append(md[0][1])
        else:
            problems.append(f"{who} has no message-digest signed attribute (one OCTET STRING)")
    return problems, digests

def _prov_row_problem(ar, fn, off, ln):
    """Why the bytes a member row of the signature table names cannot be digested (provenance.md,
    Digest Process steps 3-6), or None."""
    if not ar.has_member(fn):
        return f"names {fn!r}, which is no member of the archive — its digest cannot be computed"
    if ar.zip_unreadable(fn):
        return f"names {fn!r}, which cannot be read ({ar.zip_unreadable(fn)}) — its digest cannot be computed"
    if any(isinstance(v, int) and v < 0 for v in (off, ln)):
        return f"has offset {off!r} / length {ln!r} — both are uint64"
    if ln is not None and (off or 0) + ln > ar.member_size(fn):
        return (f"signs bytes {off or 0}..{(off or 0) + ln} of {fn!r}, which has {ar.member_size(fn)} — failure to "
                f"read the length bytes is a failure of the Digest Process")
    return None

def _member_range(ar, fn, offset=None, length=None, block=8 << 20):
    """The bytes of member `fn` from `offset` (0 when None), `length` of them (to the end when None),
    streamed in blocks, never past the member's end (an offset at or past it reads nothing and seeks
    nowhere: offsets up to 2^64 - 1 are uint64). The caller has checked has_member."""
    off, size, start = offset or 0, ar.member_size(fn), 0
    left = max(0, min(size, size if length is None else off + length) - off)
    if not left:
        return
    if ar._zip is not None and ar._zip.getinfo(fn).compress_type == zipfile.ZIP_STORED:
        fh, start = open(ar.path, "rb"), ar._local_data_offset(fn)   # plain reads: O(block), no mapped pages
    elif ar._zip is not None:
        fh = ar._zip.open(fn)                     # compressed (not conformant): seeks by inflating
    else:
        src = ar._source(fn)
        fh = open(src, "rb") if isinstance(src, Path) else src
    try:
        fh.seek(start + off)
        while left > 0:
            b = fh.read(min(block, left))
            if not b:
                break
            left -= len(b)
            yield b
    finally:
        fh.close()

def _prov_digest(ar, index, fn, off, ln):
    """provenance.md, Digest Process steps 1-7 for a member row: SHA-512 over index (LE uint64),
    filename (UTF-8), offset and length when not null (LE uint64) and the bytes."""
    h = hashlib.sha512(struct.pack("<Q", index) + fn.encode("utf-8"))
    for v in (off, ln):
        if v is not None:
            h.update(struct.pack("<Q", v))
    for b in _member_range(ar, fn, off, ln):
        h.update(b)
    return h.digest()

def p_provenance_signatures(ar, rule, rep, params):
    """provenance.md, the key-less part of the Verification Process for each row of the signature
    table: the signature is a DER CMS ContentInfo of type signed-data; every SignerInfo has digest
    algorithm SHA-512 (parameters absent or NULL), an accepted signature algorithm (parameters absent
    or empty) and signed attributes content-type = data and message-digest; the message-digest equals
    the digest the Digest Process recomputes. A glob node digests the signatures of all rows of lower
    index — whether its index and "*" are hashed first (steps 2 and 4) the text leaves open, so both
    readings are accepted. A mismatch on a row whose file a later whole-file row signs again is info
    (superseded, provenance.md:175-178). Rows that name no readable member or bytes past its end are
    provenance_table's finding; bytes that fail to read (a damaged ZIP member) are a failure of the
    Digest Process here, and the later rows are still checked. One info finding states that signatures
    and certificate chains are NOT verified. Under --quick only members up to params.quick_max_bytes
    are digested. Glob digests are one running SHA-512 in index order; the reading with index and "*"
    first is computed only where the plain one does not match, for at most
    params.glob_fallback_max_bytes of earlier signatures in all (beyond it: one info finding, not
    compared). Derived data (provenance.md:244-245): a member row naming a file no earlier row names,
    after some glob node, whose SignerInfos carry a content-reference, refers to the last glob node
    before it — each originatorSignatureValue is a signature value of that glob row's CMS. Not checked:
    ECDSA curves (needs the certificate's key), certificates, the verifier's derived-data steps
    (content-identifier superseded, :194-196; a replacement's content-reference matched against the
    original signer, :236-242)."""
    t = "provenance_signature"
    if not ar.has_file(t):
        return
    fields = ar.fields(t)
    kinds = {c: arrow_logical(fields.get(c, "")) for c in ("index", "filename", "offset", "length", "signature")}
    n = ar.num_rows(t)
    if kinds["index"] not in ("int", "uint") or kinds["filename"] != "string" or kinds["signature"] != "binary" \
            or any(kinds[c] not in ("int", "uint", "") for c in ("offset", "length")) or not n:
        return                                    # mistyped / absent columns or no rows: the structure rules' findings
    sev, name = rule.get("severity", "error"), ar._fname(t)
    cap = params.get("quick_max_bytes") if params.get("_quick") else None
    col = lambda c: ar.column(t, c).to_pylist() if c in fields else [None] * n
    rows = list(zip(col("index"), col("filename"), col("offset"), col("length"), col("signature")))
    rep.add(rule, "info", f"{name}: {n} signature row(s); their CMS structure and message digests are checked, but the "
            f"signatures, signer certificates and chains of trust are NOT cryptographically verified — this report "
            f"does not show the archive as signed or verified", {"file": name})
    ok = lambda i: isinstance(i, int) and i >= 0
    last_whole, prior = {}, sorted((i, s) for i, _, _, _, s in rows if ok(i) and isinstance(s, bytes))
    for i, fn, off, ln, _ in rows:
        if ok(i) and isinstance(fn, str) and off is None and ln is None:
            last_whole[fn] = max(i, last_whole.get(fn, i))
    nulls = any(not isinstance(s, bytes) for *_, s in rows)
    globs = sorted({i for i, fn, off, ln, _ in rows if ok(i) and fn == "*"})
    plain, h, k, size = {}, hashlib.sha512(), 0, 0  # glob index -> (digest of the signatures before it, their bytes)
    for g in (() if nulls else globs):
        while k < len(prior) and prior[k][0] < g:
            h.update(prior[k][1]); size += len(prior[k][1]); k += 1
        plain[g] = (h.copy().digest(), size)
    # ponytail: the index-and-"*" reading shares no prefix between globs; beyond this many rehashed bytes: info
    limit = min(params.get("glob_fallback_max_bytes", 1 << 28), cap if cap is not None else 1 << 62)
    budget = limit
    first = {}                                    # filename -> lowest index naming it
    for i, fn, *_ in rows:
        if ok(i) and isinstance(fn, str):
            first[fn] = min(i, first.get(fn, i))
    sigvals, derived = {}, []                     # glob index -> its signature values; (row, index, file, references)
    skipped = unglobbed = 0
    for r, (i, fn, off, ln, sig) in enumerate(rows):
        loc = {"file": name, "row": r}
        if not isinstance(sig, bytes):
            continue                              # null signature: provenance_table_structure's finding
        info = {}
        try:
            problems, digests = _cms_signers(sig, info)
        except (ValueError, IndexError) as e:
            rep.add(rule, sev, f"{name}: row {r}'s signature is not a DER-encoded CMS ContentInfo ({e}) — the "
                    f"signature column holds the SHA-512 digest signed in CMS DER", loc)
            continue
        for p in problems:
            rep.add(rule, sev, f"{name}: row {r}: {p}", loc)
        if fn == "*" and ok(i):
            sigvals.setdefault(i, set()).update(info.get("signatures", ()))
        elif info.get("references") and ok(i) and isinstance(fn, str):
            derived.append((r, i, fn, info["references"]))
        if not digests or not ok(i) or not isinstance(fn, str):
            continue
        if fn == "*":
            if off is not None or ln is not None or nulls:
                continue                          # provenance_table_structure's finding
            want = {plain[i][0]}
            if not all(d in want for d in digests):   # the other reading: no prefix to share, so capped
                if plain[i][1] > budget:
                    unglobbed += 1; continue
                budget -= plain[i][1]
                body = b"".join(s for _, s in prior[:bisect.bisect_left(prior, (i,))])   # the rows of index < i
                want.add(hashlib.sha512(struct.pack("<Q", i) + b"*" + body).digest())
        elif ".." in fn.replace("\\", "/").split("/") or _prov_row_problem(ar, fn, off, ln):
            continue                              # provenance_table_structure's finding
        elif cap is not None and (ln if ln is not None else ar.member_size(fn) - (off or 0)) > cap:
            skipped += 1; continue
        else:
            try:
                want = {_prov_digest(ar, i, fn, off, ln)}
            except RemoteError:
                raise
            except Exception as e:                # a damaged ZIP member (header, deflate stream, CRC), …
                rep.add(rule, sev, f"{name}: row {r}: the bytes of {fn!r} cannot be read ({type(e).__name__}: "
                        f"{str(e)[:120]}) — a failure of the Digest Process (provenance.md:110-112)", loc)
                continue
        if all(d in want for d in digests):
            continue
        later = last_whole.get(fn, -1) if fn != "*" else -1
        what = "the signatures of the rows before it" if fn == "*" else (
            f"{fn!r}" if off is None and ln is None else f"{fn!r} (offset {off}, length {ln})")
        if later > i:
            rep.add(rule, "info", f"{name}: row {r}'s message-digest does not match the digest of {what}, but row "
                    f"index {later} signs that file again — superseded, not a failure", loc)
        else:
            rep.add(rule, sev, f"{name}: row {r}'s message-digest does not match the SHA-512 digest of {what} "
                    f"recomputed by the Digest Process — the signed bytes changed", loc)
    if skipped:
        rep.add(rule, "info", f"--quick: {skipped} signature row(s) over more than {_fmt_bytes(cap)} not digested; run "
                f"without --quick to compare their message digests", {"file": name})
    if unglobbed:
        rep.add(rule, "info", f"{name}: {unglobbed} glob row(s) whose message-digest is not the digest of the earlier "
                f"signatures were not compared under the reading with index and \"*\" hashed first: that rehashes more "
                f"than {_fmt_bytes(limit)} of signatures in all", {"file": name})
    for r, i, fn, refs in derived:
        g = globs[bisect.bisect_left(globs, i) - 1] if bisect.bisect_left(globs, i) else None
        if g is None or first.get(fn, i) < i or g not in sigvals:
            continue                              # no earlier stage, a replacement or segment, or an unreadable glob
        if any(x not in sigvals[g] for x in refs):
            rep.add(rule, sev, f"{name}: row {r} adds {fn!r}, which no earlier row names, with a content-reference that "
                    f"does not name the last glob node before it (index {g}) — derivative data that adds a new file MUST "
                    f"refer to the last glob node in the table (provenance.md:244-245)", {"file": name, "row": r})

def _prov_chunk_check(ar, rule, rep, name, i, fn, off, ln, rg, c, path):
    """Warning when a signature row's row_group / column name no column chunk of Parquet member `fn`,
    or its path / offset / length differ from that chunk's metadata (provenance.md:78-88: offset is the
    dictionary page offset if present, else the data page offset; length the total compressed size;
    the table's offset and length SHOULD NOT be trusted)."""
    fn = Member(fn)                               # a member name, never resolved as a logical table name
    try:
        md, chunks = ar.pf(fn).metadata, ar.chunks(fn)   # chunks(): never the metadata of an encrypted column chunk
    except Exception:
        return                                    # not Parquet: row_group / column do not apply
    loc = {"file": name, "row": i}
    if not (isinstance(rg, int) and isinstance(c, int) and 0 <= rg < md.num_row_groups and 0 <= c < md.num_columns):
        rep.add(rule, "warning", f"{name}: row {i}: row_group {rg!r} / column {c!r} name no column chunk of {fn!r} "
                f"({md.num_row_groups} row group(s), {md.num_columns} column(s))", loc)
        return
    if len(chunks) != md.num_row_groups * md.num_columns:
        return                                    # encrypted columns, or a footer the reader cannot follow
    cc = chunks[rg * md.num_columns + c]
    want = {"path": cc.path_in_schema, "length": cc.total_compressed_size,
            "offset": cc.dictionary_page_offset if cc.has_dictionary_page else cc.data_page_offset}
    got = {"path": path, "offset": off, "length": ln}
    bad = [k for k in want if got[k] is not None and got[k] != want[k]]
    if bad:
        rep.add(rule, "warning", f"{name}: row {i}: {', '.join(f'{k} {got[k]!r}' for k in bad)} differ(s) from the "
                f"column chunk metadata of row group {rg}, column {c} of {fn!r} "
                f"({', '.join(f'{k} {want[k]!r}' for k in bad)})", loc)

def p_provenance_table(ar, rule, rep, params):
    """provenance.md, Signature Table Schema, for the provenance/signature table when the archive has
    one — the checks that need no key: `index` is the ascending 0-based index (a keyword-less
    definition, provenance.md:64: a warning); a file name with a `..`
    path segment is rejected; the final row is a glob node (filename "*"); a glob node has null
    offset and length; a segment row (offset or length set) has a larger index than the whole-file
    row of its file; a member row names a member of the archive, has no negative offset / length and
    asks for no bytes past the member's end (Digest Process). Warnings: a listed member without a
    whole-file row cannot be verified (every member except the table itself MUST be signed for the
    archive to be verified); a row's row_group / column name no column chunk of its Parquet member, or
    its path / offset / length differ from that column chunk's metadata; an integer column of index,
    row_group, column, offset, length is not uint64 (provenance.md:64-70; dictionary encoding aside).
    Not checked here: the CMS signatures (provenance_signatures)."""
    t = "provenance_signature"
    if not ar.has_file(t):
        return
    sev, name, fields = rule.get("severity", "error"), ar._fname(t), ar.fields(t)
    kinds = {c: arrow_logical(fields.get(c, "")) for c in ("index", "filename", "offset", "length", "row_group", "column", "path")}
    if kinds["index"] not in ("int", "uint") or kinds["filename"] != "string" \
            or any(kinds[c] not in ("int", "uint", "") for c in ("offset", "length")):
        return                                    # absent or mistyped columns: columns_provenance_signature's finding
    wide = [f"{c} ({fields[c]})" for c in ("index", "row_group", "column", "offset", "length")
            if kinds[c] in ("int", "uint") and re.sub(r"^dictionary<values=([^,]+),.*", r"\1", fields[c]) != "uint64"]
    if wide:                                      # a warning: the width is an annotation, read through conformance.md:63
        rep.add(rule, "warning", f"{name}: {', '.join(wide)} — provenance.md:64-70 gives index, row_group, column, "
                f"offset and length the type uint64 (conformance.md:63: a Parquet schema MUST match the fields)", {"file": name})
    if not {"index", "filename"} <= set(fields) or not ar.num_rows(t):
        return                                    # empty but present is legal (conformance.md)
    col = lambda c, ok=("int", "uint"): ar.column(t, c).to_pylist() if kinds[c] in ok else [None] * ar.num_rows(t)
    index, files, offset, length = col("index"), col("filename", ("string",)), col("offset"), col("length")
    chunk = list(zip(col("row_group"), col("column"), col("path", ("string",))))
    if index != list(range(len(index))):          # provenance.md:64 defines it, without a keyword: a warning
        i = next(i for i, v in enumerate(index) if v != i)
        rep.add(rule, "warning", f"{name}.index is not the ascending 0-based index that increments by 1: row {i} "
                f"holds {index[i]!r} — provenance.md:64 defines it so", {"file": name, "row": i})
    key = [v if isinstance(v, int) else r for r, v in enumerate(index)]   # order by index value, else by row
    whole = {}                                    # file -> lowest index of a whole-file row
    for r, (fn, off, ln) in enumerate(zip(files, offset, length)):
        if isinstance(fn, str) and fn != "*" and off is None and ln is None \
                and ".." not in fn.replace("\\", "/").split("/"):
            whole[fn] = min(key[r], whole.get(fn, key[r]))
    for i, (fn, off, ln) in enumerate(zip(files, offset, length)):
        loc = {"file": name, "row": i}
        if not isinstance(fn, str):
            rep.add(rule, sev, f"{name}: row {i} has no filename", loc)
            continue
        if fn == "*":
            if off is not None or ln is not None:
                rep.add(rule, sev, f"{name}: row {i} is a glob node with offset {off!r} / length {ln!r} — both MUST be null", loc)
            continue
        if ".." in fn.replace("\\", "/").split("/"):
            rep.add(rule, sev, f"{name}: row {i} names {fn!r} — a file name with path traversal via '..' MUST be rejected", loc)
            continue
        why = _prov_row_problem(ar, fn, off, ln)
        if why:
            rep.add(rule, sev, f"{name}: row {i} {why}", loc)
        elif any(v is not None for v in chunk[i][:2]):
            _prov_chunk_check(ar, rule, rep, name, i, fn, off, ln, *chunk[i])
        if (off is not None or ln is not None) and not whole.get(fn, key[i]) < key[i]:
            rep.add(rule, sev, f"{name}: row {i} signs a segment of {fn!r} before any row signs the whole file — "
                    f"segments MUST have a larger index than their whole-file row", loc)
    if "signature" in fields and ar.column(t, "signature").null_count:
        rep.add(rule, sev, f"{name}: {ar.column(t, 'signature').null_count} row(s) without a signature", {"file": name})
    if files[-1] != "*":
        rep.add(rule, sev, f"{name}: the final row names {files[-1]!r} — it MUST be a glob node (filename \"*\")",
                {"file": name, "row": len(files) - 1})
    unsigned = sorted(fe["name"] for fe in _files(ar) if isinstance(fe.get("name"), str)
                      and fe["name"] != name and fe["name"] not in whole)
    if unsigned:
        rep.add(rule, "warning", f"{name}: {len(unsigned)} listed member(s) have no whole-file signature row "
                f"(e.g. {unsigned[:3]}) — the archive cannot be completely verified", {"file": name})

def p_list_order(ar, rule, rep, params):
    """instrument_configuration.md / data_processing.md: the `order` values of the entries of a list
    MUST be unique, ascending integers starting at 1. params.lists: [{scope, list}] — `scope` a JSON
    path to the objects holding the list (as in the CvMapping files), `list` its key. Index-only."""
    sev, key = rule.get("severity", "error"), params.get("key", "order")
    for spec in params.get("lists", []):
        for inst in _json_walk(ar.index or {}, _json_segs(spec["scope"])):
            items = inst.get(spec["list"]) if isinstance(inst, dict) else None
            vals = [e.get(key) for e in items if isinstance(e, dict)] if isinstance(items, list) else []
            vals = [int(v) if isinstance(v, float) and v.is_integer() else v for v in vals]   # draft-07: 1.0 is an integer
            ints = all(isinstance(v, int) and not isinstance(v, bool) for v in vals)
            if vals and not (ints and vals[0] == 1 and all(b > a for a, b in zip(vals, vals[1:]))):
                rep.add(rule, sev, f"mzpeak_index.json {spec['scope']}: the `{key}` values of `{spec['list']}` are "
                        f"{vals} — they MUST be unique, ascending integers starting at 1", {"path": spec["scope"]})

def p_param_value_present(ar, rule, rep, params):
    """A parameter of term params.accession in the `parameters` list of each object at the JSON path
    params.scope (as in the CvMapping files) carries a non-empty string value — e.g. software.md:
    custom software (MS:1000799) SHOULD be named "with the custom software's name as the value".
    With params.descendants_of instead of accession: per object whose parameters hold is_a children of
    that term in the pinned CV, one of them carries such a value (one finding per object; a term the
    CV lacks is not judged) — e.g. a source file's checksum (file_description.md:15).
    params.what names the object kind in messages. Index-only."""
    acc, root, what = params.get("accession"), params.get("descendants_of"), params.get("what", "entry")
    isa = params.get("_cv_isa", {})
    match = (lambda a: a == acc) if root is None else (lambda a: isinstance(a, str) and a != root and _is_descendant(isa, a, root))
    valued = lambda p: isinstance(p.get("value"), str) and p["value"].strip()
    for inst in _json_walk(ar.index or {}, _json_segs(params["scope"])):
        plist = inst.get("parameters") if isinstance(inst, dict) else None
        hits = [p for p in (plist if isinstance(plist, list) else []) if isinstance(p, dict) and match(p.get("accession"))]
        if root is not None:
            hits = [] if any(valued(p) for p in hits) else hits[:1]
        for p in hits:
            v = p.get("value")
            if not valued(p):
                got = "no value" if v is None else f"the value {v!r}"
                rep.add(rule, rule.get("severity", "warning"), f"{what} {inst.get('id')!r}: {p['accession']} ({p.get('name')}) "
                        f"has {got} — {params.get('should', 'its value SHOULD be a non-empty string')}", {"path": params["scope"]})

def p_index_term_implies(ar, rule, rep, params):
    """For each of params.cases whose `term` (or an is_a child of it in the pinned CV) is written at the
    JSON path params.when (accessions, as a CvMapping cv_element_path): at least case.min (default 1) of
    the objects at params.then exist — of those, when case.with_term or case.suffixes is given, the ones
    carrying with_term (or a child) in their parameters or whose `name` ends with a suffix
    (case-insensitive). Otherwise a warning: case.what says which objects count, case.should the
    statement. A term the pinned CV lacks is not judged. Index-only."""
    isa, names, idx = params.get("_cv_isa", {}), params.get("_cv_names") or {}, ar.index if isinstance(ar.index, dict) else {}
    written = sorted({a for a in _json_walk(idx, _json_segs(params["when"]), idx) if isinstance(a, str)})
    objs = [o for o in _json_walk(idx, _json_segs(params["then"]), idx) if isinstance(o, dict)]
    for c in params.get("cases", []):
        hit = [a for a in written if _is_descendant(isa, a, c["term"])]
        if not hit:
            continue
        def counts(o):
            if not (c.get("with_term") or c.get("suffixes")):
                return True
            ps = o.get("parameters") if isinstance(o.get("parameters"), list) else []
            nm = o.get("name").lower() if isinstance(o.get("name"), str) else ""
            return any(nm.endswith(s.lower()) for s in c.get("suffixes", [])) or bool(c.get("with_term")) and any(
                isinstance(p, dict) and isinstance(p.get("accession"), str) and _is_descendant(isa, p["accession"], c["with_term"])
                for p in ps)
        n = sum(1 for o in objs if counts(o))
        if n < c.get("min", 1):
            rep.add(rule, rule.get("severity", "warning"), f"{hit[0]} ({names.get(hit[0], '?')}) is written at {params['when']}, "
                    f"and {n} of the {len(objs)} object(s) at {params['then']}{' ' + c['what'] if c.get('what') else ''} "
                    f"(at least {c.get('min', 1)} expected) — {c.get('should', '')}", {"path": params["then"]})

def p_sdrf_sample_names(ar, rule, rep, params):
    """sample.md: "When an `sdrf` member is present, each `sample.name` SHOULD equal the value of the
    SDRF column source name in the rows that describe this run." For each files[] entry of data_kind
    sdrf (a TSV, data-kinds.md) of at most params.max_bytes (default 16 MB): the `source name` header
    cell is found (case and blanks ignored) and the name of each sample of metadata.sample_list is
    looked up among that column's values — among the rows whose `comment[data file]` names a source
    file of the archive, when some do. An SDRF without that column (or empty) gets one warning; a
    larger one an info. Never an error: the statement is a SHOULD. Index + one small member; runs
    under --quick.
    ponytail: lines split on TAB without quote handling; a data file matched by its exact name."""
    sev, cap = rule.get("severity", "warning"), int(params.get("max_bytes", 16 << 20))
    md = _dig(ar.index or {}, "metadata")
    md = md if isinstance(md, dict) else {}
    sl, sfs = md.get("sample_list"), _dig(md, "file_description.source_files")
    samples = [s for s in (sl if isinstance(sl, list) else []) if isinstance(s, dict) and isinstance(s.get("name"), str)]
    runs = {s["name"] for s in (sfs if isinstance(sfs, list) else []) if isinstance(s, dict) and isinstance(s.get("name"), str)}
    key = lambda c: re.sub(r"\s+", "", c).casefold()
    for fe in _files(ar) if samples else ():
        name, loc = fe["name"], {"file": fe["name"]}
        if fe.get("data_kind") != "sdrf" or not ar.has_member(name):
            continue                              # a missing member is index_files_present's finding
        if ar.member_size(name) > cap:
            rep.add(rule, "info", f"{name}: SDRF larger than {_fmt_bytes(cap)} — sample names not compared", loc)
            continue
        try:
            raw = ar.read_member(name)
        except RemoteError:
            raise
        except Exception as e:                    # ZIP encryption, a damaged member: zip_member_flags' / checksum's
            rep.add(rule, "info", f"{name}: the SDRF cannot be read ({type(e).__name__}: {str(e)[:120]}) — sample "
                    f"names not compared", loc)
            continue
        rows = [ln.split("\t") for ln in raw.decode("utf-8-sig", errors="replace").splitlines() if ln.strip()]
        head = [key(c) for c in rows[0]] if rows else []
        if "sourcename" not in head:
            rep.add(rule, sev, f"{name}: the SDRF {'is empty' if not rows else 'has no `source name` column'} — "
                    f"sample.name SHOULD equal the source name of the rows that describe this run (sample.md)", loc)
            continue
        src, body = head.index("sourcename"), rows[1:]
        if "comment[datafile]" in head:           # the rows of this run, when the SDRF names its files
            df = head.index("comment[datafile]")
            body = [r for r in body if len(r) > df and r[df].strip() in runs] or body
        values = {r[src].strip() for r in body if len(r) > src}
        for s in samples:
            if s["name"].strip() not in values:
                rep.add(rule, sev, f"sample {s.get('id')!r}: name {s['name']!r} is no `source name` of the SDRF {name} "
                        f"— sample.name SHOULD equal the source name of the rows that describe this run (sample.md)", loc)

def _secondary_lists(ar, name, entity):
    """Dotted paths of the plain list columns of a chunked table that hold one value per point: the
    chunk_secondary entries of its array index (chunk_values may be encoded or empty)."""
    doc, _ = _array_index(ar, name, entity)
    fields = ar.fields(name)
    return [e["path"] for e in _ai_entries(doc)
            if e["buffer_format"] == "chunk_secondary" and arrow_logical(fields.get(e["path"], "")) == "list"]

def _points_per_entity(ar, name, entity):
    """(entity keys, stored points) of a signal table as two arrays (_key_sums; keys cast to int64) —
    rows in the point layout. Chunked layout, per
    chunk: the longest per-point list (chunk_secondary); where every such list is null or empty (an
    array the chunk does not use, or one kept in a chunk_transform column), the decoded main axis
    instead (_chunk_scan: every chunk encoding this specification defines). None when a chunk's points
    sit only in transform columns that are not decoded (a chunk of unknown size). Without a usable scan
    (malformed index), the axis of the encodings that store the values themselves or their deltas
    (chunk_values plus the start point it excludes, chunked-layout.md, Basic / Delta encoding)."""
    fields, pid, pn = ar.fields(name), [], []
    if not any(arrow_logical(fields.get(f"{lay}.{entity}_index", "")) in ("int", "uint") for lay in ("point", "chunk")):
        return None
    def add(keys, weights):
        valid = ~pc.is_null(keys).to_numpy(zero_copy_only=False)
        k = keys.cast(pa.int64(), safe=False).to_numpy(zero_copy_only=False)[valid]
        ids, inv = np.unique(k, return_inverse=True)
        pid.append(ids); pn.append(np.bincount(inv, weights=None if weights is None else weights[valid], minlength=len(ids)))
    if f"point.{entity}_index" in fields:
        for (k,) in ar.iter_batches(name, f"point.{entity}_index"):
            add(k, None)
        return _key_sums(pid, pn)
    if f"chunk.{entity}_index" not in fields:
        return None
    scan = _chunk_scan(ar, name, entity)
    if scan is not None:
        return scan["points"]
    lists = _secondary_lists(ar, name, entity)
    ents = _ai_entries(_array_index(ar, name, entity)[0])
    path = lambda bf: next((e["path"] for e in ents if e["buffer_format"] == bf and e["path"] in fields), None)
    axis = [path("chunk_start"), path("chunk_encoding"), path("chunk_values")]
    if not (all(axis) and arrow_logical(fields[axis[1]]) == "string" and arrow_logical(fields[axis[2]]) == "list"):
        axis = []
    for use_axis in (False, True):                # the axis columns are read only when a chunk needs them
        pid.clear(); pn.clear()
        for batch in ar.iter_batches(name, f"chunk.{entity}_index", *lists, *(axis if use_axis else []), batch_size=LIST_BATCH):
            n = np.zeros(len(batch[0]), np.int64)
            for a in batch[1:1 + len(lists)]:
                n = np.maximum(n, pc.fill_null(pc.list_value_length(a), 0).to_numpy(zero_copy_only=False))
            if (n == 0).any():
                if not (use_axis and axis):
                    break                         # read again with the axis (or give up without one)
                start, enc, vals = batch[1 + len(lists):]
                plain = pc.fill_null(pc.is_in(enc.cast(pa.string()), value_set=pa.array(["MS:1000576", "MS:1003089"])),
                                     False).to_numpy(zero_copy_only=False)
                if ((n == 0) & ~plain).any():
                    return None
                _, okv, offv = _list_flat(vals)   # a list opening with a null, then a value, holds the start itself
                ln, okp = np.diff(offv), np.append(okv, [False, False])
                lead = (ln >= 2) & ~okp[offv[:-1]] & okp[offv[:-1] + 1]
                ax = ln + (pc.is_valid(start).to_numpy(zero_copy_only=False) & ~lead)
                n = np.where(n == 0, ax, n)
            add(batch[0], n)
        else:
            return _key_sums(pid, pn)
        if use_axis or not axis:
            return None
    return None

def p_entity_point_counts(ar, rule, rep, params):
    """spectra.md (number_of_data_points / number_of_peaks MUST record the points written for a
    spectrum), chromatograms.md, wavelength-spectra.md: the count a metadata row declares equals the
    points its entity has in the signal table (params: file, entity, count_file, count_column). A
    null count is 0; an absent count column means the table holds nothing ("absence of either of
    these columns implies that modality does not exist"). Point layout: rows; chunked layout: see
    _points_per_entity (per-point list lengths, else the decoded main axis; skipped when a chunk's
    points sit only in undecoded transform columns). DATA_SCAN."""
    f, ent, cf, cc = params["file"], params["entity"], params["count_file"], params["count_column"]
    integer = lambda t, c: has(ar, t, c) and arrow_logical(ar.fields(t)[c]) in ("int", "uint")
    if not (ar.has_file(f) and integer(cf, "index")) or (has(ar, cf, cc) and not integer(cf, cc)):
        return                                    # keys and counts of another type are the columns rules' findings
    required = params.get("count_required", True)     # spectra.md makes the count a MUST; elsewhere it is optional
    if not has(ar, cf, cc) and (not required or cc in ar.pf(cf).schema_arrow.names):
        return                                    # optional and absent, or present but encrypted
    actual = ar.memo(("points", ar._fname(f), ent), lambda: _points_per_entity(ar, f, ent))
    if actual is None:
        return
    sev, name = rule.get("severity", "error"), ar._fname(f)
    ids, points = actual
    if not has(ar, cf, cc):
        if points.sum():
            rep.add(rule, sev, f"{name} holds {int(points.sum())} point(s) but {cf} has no '{cc}' column to "
                    f"record them", {"file": name}, recovery="rederive")
        return
    (key, key_ok), (dec, dec_ok) = _np(ar.column(cf, "index")), _np(ar.column(cf, cc))
    key, dec = key.astype(np.int64), dec.astype(np.int64)        # null count: 0; keys as _points_per_entity casts them
    at = np.minimum(np.searchsorted(ids, key), max(len(ids) - 1, 0))
    held = np.where(ids[at] == key, points[at], 0) if len(ids) else np.zeros(len(key), np.int64)
    bad = np.flatnonzero(key_ok & (dec_ok | required) & (dec != held))
    if len(bad):
        j = bad[np.argmin(key[bad])]
        rep.add(rule, sev, f"{name}: {len(bad)} {ent} entr{'y' if len(bad) == 1 else 'ies'} declare a {cc} other "
                f"than the points stored; index {key[j]} declares {dec[j]}, {name} holds {held[j]}", {"file": name},
                recovery="rederive")

_LIST_VALUE_TYPES = {"MS:1002711", "MS:1002712", "MS:1002713", "MS:1003813"}   # list of strings / integers / floats / doubles

def _param_scopes(schema):
    """(group, listed) of every scope of a metadata table that holds a `parameters` list of the fixed
    shape (metadata-tables.md: "each struct-like group may have its own parameters column"): the table
    itself (''), its struct groups (isolation_window, activation) and its list-of-struct groups
    (scan_windows, auxiliary_arrays). ponytail: groups one level deep; deeper user groups are not walked."""
    out = [("", False)] if "parameters" in schema.names and _param_item(schema.field("parameters").type) is not None else []
    for fld in schema:
        listed = _is_list(fld.type)
        inner = fld.type.value_type if listed else fld.type
        if pa.types.is_struct(inner) and inner.get_field_index("parameters") >= 0 \
                and _param_item(inner.field("parameters").type) is not None:
            out.append((fld.name, listed))
    return out

def _scope_batches(ar, name, group, listed, beside=()):
    """Per batch of LIST_BATCH table rows: (struct array of the scope's rows, table row of each). The
    scope is the table itself (its parameters and the plain columns `beside`), a struct group, or the
    elements of a list group; the read is projected to the group (for auxiliary_arrays to its
    parameters, never its data)."""
    pf, enc = ar.pf(name), ar.encrypted(name)
    if not group:                                 # encrypted columns left out
        cols = ["parameters"] + [c for c in beside if c not in enc]
    elif group == "auxiliary_arrays":
        plain = lambda p: [t for t in p.split(".") if t not in ("list", "element", "item")][:2]
        cols = [p for p in (pf.schema.column(i).path for i in range(len(pf.schema))) if plain(p) == [group, "parameters"]]
        if not cols:
            return                                # list levels named otherwise than list.element / list.item (ponytail)
    else:
        cols = [group]
    ar._readable(name, [group or "parameters"])
    start = 0
    for b in pf.iter_batches(batch_size=LIST_BATCH, columns=cols):
        rows = np.arange(start, start + b.num_rows)
        start += b.num_rows
        if not group:
            yield pa.StructArray.from_arrays([_plain(c) for c in b.columns], names=b.schema.names), rows
        elif listed:
            arr = _plain(b.column(group))
            yield arr.flatten(), rows[pc.list_parent_indices(arr).to_numpy(zero_copy_only=False)]
        else:
            yield _plain(b.column(group)), rows

def _term_column(typ):
    """Can the column of Arrow type `typ` carry one CV term's value: a plain column or a list of plain
    values (a list-valued term promoted to a column, metadata-tables.md:127) — not a group."""
    return not pa.types.is_nested(typ) or (_is_list(typ) and not pa.types.is_nested(_unwrap(typ)))

def p_parameter_once(ar, rule, rep, params):
    """metadata-tables.md, Controlled Vocabulary Terms and The parameters list, over every parameters
    list of a metadata table — the table's own, those of its groups (isolation_window, activation, each
    scan window) and of its auxiliary arrays:
    (1) a writer MUST NOT write the same parameter to both the `parameters` list and a column: an
    accession of a scope row's list that is also the accession of a non-null value column of that
    scope row (a list-valued column too: a non-null list, empty or not, is written), the CURIE held by
    a child-CURIE (string term-marker) column there, or the accession of a boolean term-marker column
    (true: written twice; false or null: "absent, not indicated through any other method");
    (2) a parameter that varies in units between rows MUST be stored in the parameters list (:139-140):
    an entry of the scope, in any row, whose accession a value column carries and whose non-null unit
    differs from that column's unit (its column_mapping `unit`, else the unit the column spec fixes);
    (3) an entry sets at most one value slot ("unused slots MUST be null");
    (4) an entry of a term whose has_value_type is only a list type (MS:1002711/2/3, MS:1003813) carries
    its value as a JSON array in the `string` slot ("MUST be serialized as JSON strings"); a term the
    pinned CV does not know is not judged;
    (5) every entry has a name — the list MUST follow the fixed schema (:103-104), in which `name` is the
    only leaf not marked optional (:117); not in auxiliary arrays, whose schema marks it optional.
    DATA_SCAN, read in batches of LIST_BATCH rows; the entries stay Arrow arrays."""
    sev, specs, types = rule.get("severity", "error"), params.get("_columns_all") or {}, params.get("_cv_types") or {}
    listy_accs = pa.array(sorted(a for a, ts in types.items() if ts and ts <= _LIST_VALUE_TYPES), pa.string())
    for t, name, fe in _tables_of(ar, set(KIND_SUFFIX) - set(SIGNAL_KINDS)):
        mapped, schema = {m["path"]: m for m in _column_mappings(ar, name)}, ar.pf(name).schema_arrow
        for group, listed in _param_scopes(schema):
            prefix, where = (group + "." if group else ""), (group + ".parameters" if group else "parameters")
            defined = specs.get(t, {}).get("columns", {})
            defined = defined.get(group, {}).get("columns", {}) if group else defined
            beside = [f.name for f in schema if not group and f.name != "parameters" and _term_column(f.type)
                      and ((mapped.get(f.name) or {}).get("accession") or (defined.get(f.name) or {}).get("accession"))]
            found, used = {}, set()               # kind -> [count, first table row, example]; value columns holding a value
            def hit(kind, mask, rows, what):
                if mask.any():
                    i = int(np.argmax(mask))
                    f = found.setdefault(kind, [0, int(rows[i]), what(i)])
                    f[0] += int(mask.sum()) if not kind.startswith("col:") else int(len(np.unique(rows[mask])))
            npy = lambda arr: pc.fill_null(arr, False).to_numpy(zero_copy_only=False).astype(bool)
            for grp, grow in _scope_batches(ar, name, group, listed, beside):
                plist = grp.field("parameters")
                prow = pc.list_parent_indices(plist)
                flat = plist.flatten()
                if not len(flat):
                    continue
                pidx = prow.to_numpy(zero_copy_only=False)
                rows = grow[pidx]
                accs = flat.field("accession").cast(pa.string())
                acc_at = lambda i: accs[int(i)].as_py() or "no accession"
                value = flat.field("value")
                valid = [pc.is_valid(value.field(sl)).to_numpy(zero_copy_only=False) for sl in ("integer", "float", "string", "boolean")]
                hit("slots", sum(v.astype(int) for v in valid) > 1, rows, acc_at)
                listy = npy(pc.is_in(accs, value_set=listy_accs)) if len(listy_accs) else np.zeros(len(flat), bool)
                if listy.any():
                    at = np.nonzero(listy)[0]
                    strs = value.field("string").cast(pa.string()).take(pa.array(at)).to_pylist()
                    bad = np.zeros(len(flat), bool)
                    bad[at] = valid[0][at] | valid[1][at] | valid[3][at] | np.array([not _json_array(x) for x in strs], dtype=bool)
                    hit("json", bad, rows, lambda i: f"{acc_at(i)} = {value.field('string')[int(i)].as_py()!r}" if valid[2][i]
                        else f"{acc_at(i)} in a non-string slot")
                if group != "auxiliary_arrays":   # auxiliary-arrays.md: there `optional binary name`
                    hit("name", ~pc.is_valid(flat).to_numpy(zero_copy_only=False) | ~pc.is_valid(flat.field("name")).to_numpy(zero_copy_only=False),
                        rows, acc_at)
                units = flat.field("unit").cast(pa.string()) if flat.type.get_field_index("unit") >= 0 else None
                for fld in grp.type:
                    if fld.name == "parameters" or not _term_column(fld.type):
                        continue
                    m, cs = mapped.get(prefix + fld.name, {}), defined.get(fld.name, {})
                    acc = m.get("accession") or cs.get("accession")
                    marker = m.get("term_marker") is True or cs.get("term_marker")
                    kind = arrow_logical(str(fld.type))
                    if not acc or (marker and kind not in ("string", "bool")):
                        continue                  # no term, or no term marker by type: column_mapping_valid's finding
                    col = grp.field(fld.name)
                    if marker and kind == "string":   # the row's own child term again
                        same = npy(pc.equal(accs, col.cast(pa.string()).take(prow)))
                    else:                         # a boolean marker answers for every row, true or not
                        same = npy(pc.equal(accs, pa.scalar(acc, pa.string())))
                        if not marker:
                            same &= pc.is_valid(col).to_numpy(zero_copy_only=False)[pidx]
                    hit("col:" + prefix + fld.name, same, rows, acc_at)
                    unit = m.get("unit") or cs.get("unit")
                    if not marker and col.null_count < len(col):
                        used.add(prefix + fld.name)
                    if not marker and isinstance(unit, str) and units is not None:
                        other = npy(pc.and_(pc.equal(accs, pa.scalar(acc, pa.string())), pc.not_equal(units, pa.scalar(unit, pa.string()))))
                        hit("unit:" + prefix + fld.name + "\0" + unit, other, rows,
                            lambda i: f"{acc_at(i)} in {units[int(i)].as_py()}")
            loc = lambda c, r: {"file": name, "column": c, "row": r}
            for kind, (n, row, what) in found.items():
                if kind == "slots":
                    rep.add(rule, sev, f"{name}: {n} parameter(s) of '{where}' set more than one value slot, first in row "
                            f"{row} ({what}) — a parameter takes exactly one value type, unused slots MUST be null", loc(where, row))
                elif kind == "json":
                    rep.add(rule, sev, f"{name}: {n} list-valued parameter(s) of '{where}' are not a JSON array in the "
                            f"string slot, first in row {row} ({what}) — the values of a list-valued parameter MUST be "
                            f"serialized as a JSON string in the `string` slot", loc(where, row))
                elif kind == "name":
                    rep.add(rule, sev, f"{name}: {n} entr{'y' if n == 1 else 'ies'} of '{where}' without a name, first in "
                            f"row {row} ({what}) — the parameters list MUST follow the fixed schema, in which `name` is not "
                            f"optional", loc(where, row))
                elif kind.startswith("unit:"):
                    c, unit = kind[5:].split("\0")
                    if c not in used:
                        continue                  # the column holds no value: the term sits in the list alone
                    rep.add(rule, sev, f"{name}: {n} entr{'y' if n == 1 else 'ies'} of '{where}' carry the term of the "
                            f"column '{c}' in another unit than the column's {unit}, first in row {row} ({what}) — a "
                            f"parameter that varies in units between rows MUST be stored in the parameters list", loc(c, row))
                else:
                    rep.add(rule, sev, f"{name}: {n} row(s) carry {what} both in the column '{kind[4:]}' and in the "
                            f"parameters list{f' of {group!r}' if group else ''}, first at row {row} — a parameter MUST NOT "
                            f"be written to both", loc(kind[4:], row))

def _json_array(s):
    """Is `s` null or the JSON serialization of an array (a list-valued parameter's `string` slot)?"""
    if s is None:
        return True
    try:
        return isinstance(json.loads(s), list)
    except (ValueError, RecursionError):
        return False

# ------------------------------------------- SHOULD-level and ordering checks of the metadata tables
_NUMBER = ("double", "float", "int", "uint")

def _kind(ar, f, c):
    """Logical type class of the top-level column `c` of table `f`; '' when the table or the column is
    absent or encrypted (Archive.fields leaves encrypted columns out)."""
    return arrow_logical(ar.fields(f).get(c, "")) if ar.has_file(f) else ""

def _hidden(ar, f, c):
    """Column `c` of table `f` exists but is encrypted, so it cannot be told from an absent one."""
    return ar.has_file(f) and c in ar.pf(f).schema_arrow.names and c not in ar.fields(f)

def _numbers(arr):
    """(values, valid mask) of a numeric Arrow array (dictionary-decoded) as numpy; nulls hold 0."""
    if pa.types.is_dictionary(arr.type):
        arr = arr.dictionary_decode()
    return _np(arr)

def _ints(ar, f, c):
    """(int64 values, valid mask) of the integer column `c` of table `f`, read whole (metadata tables
    only); None when it is absent or of another type (the columns rule's finding)."""
    if _kind(ar, f, c) not in ("int", "uint"):
        return None
    v, ok = _numbers(ar.column(f, c))
    return v.astype(np.int64), ok

def _row_finder(keys):
    """A function mapping key values to their positions in `keys` (values, valid mask), -1 where no
    valid key holds one; the keys are sorted once."""
    k, ok = keys
    pos = np.nonzero(ok)[0]
    pos = pos[np.argsort(k[pos], kind="stable")]
    sk = k[pos]
    def rows(wanted):
        if not len(pos):
            return np.full(len(wanted), -1, np.int64)
        at = np.minimum(np.searchsorted(sk, wanted), len(pos) - 1)
        return np.where(sk[at] == wanted, pos[at], -1)
    return rows

def _param_entries(ar, f, accs):
    """(rows, accessions, integer slot, slot valid) of the entries of table `f`'s top-level parameters
    list whose accession is one of `accs`; None when the table has no parameters list of the
    specification's shape (the columns rule's finding)."""
    if _kind(ar, f, "parameters") != "list":
        return None
    typ = ar.pf(f).schema_arrow.field("parameters").type
    item = typ.value_type if hasattr(typ, "value_type") else None
    if not (item is not None and pa.types.is_struct(item) and item.get_field_index("accession") >= 0
            and arrow_logical(str(item.field("accession").type)) == "string"):
        return None
    vt = item.field("value").type if item.get_field_index("value") >= 0 else None
    integer = vt is not None and pa.types.is_struct(vt) and vt.get_field_index("integer") >= 0 \
        and arrow_logical(str(vt.field("integer").type)) in ("int", "uint")
    pf = ar.pf(f)                                 # stream the accession (and integer) leaves only: O(batch)
    paths = [pf.schema.column(i).path for i in range(len(pf.schema))]
    leaf = lambda tail: next((p for p in paths if p.split(".")[0] == "parameters" and p.count(".") == 2 + tail.count(".") + 1
                              and p.endswith("." + tail)), None)
    cols = [p for p in (leaf("accession"), leaf("value.integer") if integer else None) if p]
    if not cols or not cols[0].endswith("accession"):
        return None
    want, out, offset = pa.array(sorted(accs), pa.string()), [], 0
    for b in pf.iter_batches(batch_size=LIST_BATCH, columns=cols):
        plist = _plain(b.column("parameters"))   # string_view / list_view / dictionary as plain types
        flat = pc.list_flatten(plist)
        acc = pc.struct_field(flat, "accession")
        if pa.types.is_dictionary(acc.type):
            acc = acc.dictionary_decode()
        hit = pc.fill_null(pc.is_in(acc.cast(pa.string()), value_set=want), False)
        rows = pc.list_parent_indices(plist).filter(hit).to_numpy(zero_copy_only=False) + offset
        iv, iok = np.zeros(len(rows), np.int64), np.zeros(len(rows), bool)
        if len(cols) > 1:
            iv, iok = _numbers(pc.struct_field(pc.struct_field(flat, "value"), "integer").filter(hit))
        out.append((rows.astype(np.int64), np.array(acc.filter(hit).cast(pa.string()).to_pylist(), dtype=object),
                    iv.astype(np.int64), iok))
        offset += len(plist)
    if not out:
        return np.zeros(0, np.int64), np.zeros(0, object), np.zeros(0, np.int64), np.zeros(0, bool)
    return tuple(np.concatenate([o[k] for o in out]) for k in range(4))   # linear: no sum(lists, []), which copies per batch

def _term_ints(ar, f, acc, params):
    """Per row of table `f`: the integer value of the CV term `acc` — from a top-level integer column that
    carries it (so named by the table's column spec, or mapped to it in the index) or else from the
    integer slot of an entry of the row's parameters list. (values, known mask, present mask): present
    also counts a parameters entry whose value is not an integer."""
    n = ar.num_rows(f)
    vals, known, present = np.zeros(n, np.int64), np.zeros(n, bool), np.zeros(n, bool)
    spec = (params.get("_columns_all") or {}).get(f, {}).get("columns", {})
    mapped = {m["path"]: m["accession"] for m in _column_mappings(ar, f)}
    for c in [c for c in ar.fields(f) if "." not in c]:
        got = _ints(ar, f, c) if (mapped[c] if c in mapped else spec.get(c, {}).get("accession")) == acc else None
        if got is not None:
            take = got[1] & ~known
            vals[take], known[take] = got[0][take], True
    pe = _param_entries(ar, f, {acc})
    if pe is not None:
        rows, _, iv, iok = pe
        present[rows] = True
        take = iok & ~known[rows]
        vals[rows[take]], known[rows[take]] = iv[take], True
    return vals, known, present | known

def p_time_sorted(ar, rule, rep, params):
    """spectra.md:93-94 ("[index] SHOULD be written in time-sorted ascending order"), wavelength-spectra.md:47-48
    ("[index] SHOULD be time-sorted"): the `time` of a metadata table does not decrease from one row to
    the next; nulls and NaN are skipped. params: file, [column] (time). DATA_SCAN.
    ponytail: row order stands for index order (entity_keys holds the index to the row number)."""
    f, c = params["file"], params.get("column", "time")
    if _kind(ar, f, c) not in _NUMBER:
        return                                    # absent, or another type: the columns rule's finding
    prev, offset, count, first = None, 0, 0, None
    for (arr,) in ar.iter_batches(f, c):
        v, ok = _numbers(arr)
        v = v.astype(np.float64)
        at = np.nonzero(ok & ~np.isnan(v))[0]
        x, r = v[at], at + offset
        if prev is not None and len(x):
            x, r = np.concatenate(([prev[0]], x)), np.concatenate(([prev[1]], r))
        down = np.nonzero(x[1:] < x[:-1])[0]
        if len(down) and first is None:
            first = (int(r[down[0] + 1]), float(x[down[0]]), float(x[down[0] + 1]))
        count += len(down)
        if len(x):
            prev = (x[-1], r[-1])
        offset += len(v)
    if count:
        name = ar._fname(f)
        rep.add(rule, rule.get("severity", "warning"), f"{name}: {c} decreases {count} time(s) along the index, first "
                f"at row {first[0]} ({first[1]:g} -> {first[2]:g}) — the index SHOULD be written in time-sorted "
                f"ascending order", {"file": name, "column": c, "row": first[0]})

def p_time_from_scans(ar, rule, rep, params):
    """spectra.md:104-107, wavelength-spectra.md:51-54: `time` SHOULD be replicated from the scans table, and
    for a spectrum of several scans SHOULD be the minimum scan_start_time when the run is in
    acquisition-time order. Per metadata row whose scans carry a scan_start_time: `time` equals their
    minimum; when `time` is not sorted along the index (no acquisition-time order) it lies within their
    range. An absent time column is reported once. params: file, scans_file, [column] (time),
    [scan_column] (scan_start_time). DATA_SCAN.
    ponytail: equality within rtol 1e-6 (a float32 copy of a float64 time); not checked against a
    particular scan when the run is not time-sorted, only against the range."""
    f, sf = params["file"], params["scans_file"]
    c, sc = params.get("column", "time"), params.get("scan_column", "scan_start_time")
    keys = _ints(ar, f, "index")
    if keys is None or _kind(ar, sf, sc) not in _NUMBER or _kind(ar, sf, "source_index") not in ("int", "uint"):
        return
    lo, hi, find = np.full(len(keys[0]), np.nan), np.full(len(keys[0]), np.nan), _row_finder(keys)
    for s, x in ar.iter_batches(sf, "source_index", sc):
        (sv, sok), (xv, xok) = _numbers(s), _numbers(x)
        xv = xv.astype(np.float64)
        m = sok & xok & ~np.isnan(xv)
        rows = find(sv.astype(np.int64)[m])
        np.fmin.at(lo, rows[rows >= 0], xv[m][rows >= 0])
        np.fmax.at(hi, rows[rows >= 0], xv[m][rows >= 0])
    timed = ~np.isnan(lo)
    if not timed.any():
        return
    name, sev = ar._fname(f), rule.get("severity", "warning")
    if _kind(ar, f, c) not in _NUMBER:
        if c not in ar.pf(f).schema_arrow.names:  # another type or encrypted: not this rule's to judge
            rep.add(rule, sev, f"{name} has no '{c}' column although {ar._fname(sf)} records a {sc} for "
                    f"{int(timed.sum())} row(s) — {c} SHOULD be replicated from the scans table", {"file": name})
        return
    tv, tok = _numbers(ar.column(f, c))
    tv = tv.astype(np.float64)
    seen = tv[tok & ~np.isnan(tv)]
    in_order = bool(np.all(seen[1:] >= seen[:-1]))
    near = lambda a, b: np.isclose(a, b, rtol=1e-6, atol=1e-9)
    with np.errstate(invalid="ignore"):
        good = near(tv, lo) if in_order else (near(tv, lo) | (tv > lo)) & (near(tv, hi) | (tv < hi))
    bad = np.nonzero(timed & ~(tok & good))[0]
    if len(bad):
        i = int(bad[0])
        what = "the minimum" if in_order else "within the range of the"
        got = f"{tv[i]:g}" if tok[i] else "null"
        rep.add(rule, sev, f"{name}: {len(bad)} row(s) have a {c} that is not {what} {sc} of their scans in "
                f"{ar._fname(sf)}, first at row {i} ({c} {got}, {sc} {lo[i]:g}..{hi[i]:g}) — {c} SHOULD be "
                f"replicated from the scans table (the minimum for several scans when the run is in "
                f"acquisition-time order)", {"file": name, "column": c, "row": i})

def p_list_not_null(ar, rule, rep, params):
    """spectra.md:212, wavelength-spectra.md:96: scan_windows "SHOULD be an empty list if no window metadata
    was stored" — a list column holds no null rows. params: file, column. DATA_SCAN."""
    f, c = params["file"], params["column"]
    if _kind(ar, f, c) != "list":
        return                                    # absent, or another type: the columns rule's finding
    nulls, first, offset = 0, None, 0
    for (arr,) in ar.iter_batches(f, c, batch_size=LIST_BATCH):
        if arr.null_count and first is None:
            first = offset + int(np.argmax(pc.is_null(arr).to_numpy(zero_copy_only=False)))
        nulls += arr.null_count
        offset += len(arr)
    if nulls:
        name = ar._fname(f)
        rep.add(rule, rule.get("severity", "warning"), f"{name}.{c}: {nulls} row(s) hold null, first at row {first} — "
                f"it SHOULD be an empty list, not null, when there is nothing to list", {"file": name, "column": c, "row": first})

def p_row_sequence(ar, rule, rep, params):
    """spectra.md:192 (scan_index), :311 (selected_ion_index), :339 (product_index), wavelength-spectra.md:88:
    "the ascending 0-based index, incrementing by 1 per entry" — the column holds 0, 1, 2, … in row
    order, without nulls. The text carries no RFC keyword, so the rule is a warning. params: columns,
    a list of {file, column}; a column that is absent is not checked. DATA_SCAN."""
    sev = rule.get("severity", "warning")
    for spec in params.get("columns", []):
        f, c = (spec.get("file"), spec.get("column")) if isinstance(spec, dict) else (None, None)
        if not (isinstance(f, str) and isinstance(c, str)) or _kind(ar, f, c) not in ("int", "uint"):
            continue
        offset, nulls, first = 0, 0, None
        for (arr,) in ar.iter_batches(f, c):
            v, ok = _numbers(arr)
            off = ok & (v.astype(np.int64) != np.arange(offset, offset + len(v)))
            if off.any() and first is None:
                first = (offset + int(np.argmax(off)), int(v[int(np.argmax(off))]))
            nulls += int((~ok).sum())
            offset += len(v)
        name = ar._fname(f)
        if first or nulls:
            what = f"row {first[0]} holds {first[1]}, expected {first[0]}" if first else f"{nulls} null value(s)"
            rep.add(rule, sev, f"{name}.{c} is not the ascending 0-based index incrementing by 1 per entry: {what}",
                    {"file": name, "column": c, **({"row": first[0]} if first else {})})

def p_precursor_ms_level(ar, rule, rep, params):
    """spectra.md:287-288: the precursor's ms_level "SHOULD be done if the `precursor_index` is `null`" — a
    precursor row whose precursor_index is null (or that has no precursor_index column) carries MS:1000511,
    as a column or in its parameters list. params: file. DATA_SCAN."""
    f = params["file"]
    if not ar.has_file(f) or not ar.num_rows(f) or any(_hidden(ar, f, c) for c in ("precursor_index", "ms_level", "parameters")):
        return                                    # an encrypted column could hold what is looked for
    pi = _ints(ar, f, "precursor_index")
    if pi is None and _kind(ar, f, "precursor_index"):
        return                                    # another type: the columns rule's finding
    open_ = ~pi[1] if pi is not None else np.ones(ar.num_rows(f), bool)
    bad = np.nonzero(open_ & ~_term_ints(ar, f, "MS:1000511", params)[2])[0]
    if len(bad):
        name = ar._fname(f)
        rep.add(rule, rule.get("severity", "warning"), f"{name}: {len(bad)} precursor row(s) have a null precursor_index "
                f"and no ms_level (MS:1000511), first at row {int(bad[0])} — the MS level of the precursor spectrum "
                f"SHOULD be written when precursor_index is null", {"file": name, "row": int(bad[0])})

def p_precursor_order(ar, rule, rep, params):
    """spectra.md:254: "Precursors SHOULD be stored in descending MS level order" — within the rows of one
    source_index, in row order, the MS level of the precursor never rises. The level is the row's
    ms_level (column or parameters list), else the ms_level of the spectrum its precursor_index names
    in the metadata table; rows of unknown level are skipped. params: file, metadata. DATA_SCAN."""
    f, mf = params["file"], params["metadata"]
    src = _ints(ar, f, "source_index")
    if src is None or not len(src[0]):
        return
    lv, known, _ = _term_ints(ar, f, "MS:1000511", params)
    pi, keys = _ints(ar, f, "precursor_index"), _ints(ar, mf, "index")
    if pi is not None and keys is not None and not known.all():
        mlv, mknown, _ = _term_ints(ar, mf, "MS:1000511", params)
        at = _row_finder(keys)(pi[0])
        take = ~known & pi[1] & (at >= 0)
        take[take] &= mknown[at[take]]
        lv[take], known[take] = mlv[at[take]], True
    rows = np.nonzero(src[1] & known)[0]
    rows = rows[np.argsort(src[0][rows], kind="stable")]
    s, level = src[0][rows], lv[rows]
    up = np.nonzero((s[1:] == s[:-1]) & (level[1:] > level[:-1]))[0]
    if len(up):
        j = int(up[0])
        name = ar._fname(f)
        rep.add(rule, rule.get("severity", "warning"), f"{name}: the precursors of {len(np.unique(s[up]))} spectr"
                f"{'um are' if len(np.unique(s[up])) == 1 else 'a are'} not in descending MS level order, first source_index "
                f"{int(s[j])} (row {int(rows[j + 1])}: MS level {int(level[j + 1])} after {int(level[j])}) — precursors "
                f"SHOULD be stored in descending MS level order", {"file": name, "row": int(rows[j + 1])})

def p_precursor_chain(ar, rule, rep, params):
    """spectra.md:252-254: "When higher MSn is done, the writer MUST replicate the chain of selected ions
    from previous MS levels using the same source_index but each previous MS level's precursor_index.
    If file does not contain the precursor spectrum, the precursor_index MUST be null."
    A row (s, p) and a row (p, q) of the same table require a row (s, q) — the one link the next MS level
    down names, which by induction covers the whole chain. Where p's own precursor is not in the archive
    (a row (p, null)), s replicates it as a row (s, null); where both sides state the MS level of those
    rows (ms_level column or MS:1000511 parameter) and every (s, null) row does, each level of p's null
    rows is among s's. Existence, not row counts: co-isolation and ramp records may repeat a level.
    params: files. DATA_SCAN."""
    sev = rule.get("severity", "error")
    for f in params.get("files", []):
        src, pi = _ints(ar, f, "source_index"), _ints(ar, f, "precursor_index")
        if src is None or pi is None:
            continue
        name = ar._fname(f)
        ok = src[1] & pi[1]
        s, p = src[0][ok], pi[0][ok]
        nul = src[1] & ~pi[1]
        if nul.any() and len(s):                  # links across a precursor the archive does not hold
            ns = np.unique(src[0][nul])
            lk = np.unique(np.stack([s, p], 1), axis=0)
            lk = lk[(lk[:, 0] != lk[:, 1]) & np.isin(lk[:, 1], ns)]
            gone = lk[~np.isin(lk[:, 0], ns)]
            lv, known, _ = _term_ints(ar, f, "MS:1000511", params)
            short = np.zeros((0, 3), np.int64)
            if len(lk) and (nul & known).any() and int(lv[nul & known].max(initial=0)) < 1024 and int(lv[nul & known].min(initial=0)) >= 0:
                pairs = np.unique(src[0][nul & known] * 1024 + lv[nul & known])   # (spectrum, level) of null rows
                vague = np.unique(src[0][nul & ~known])                          # a null row without a level
                have = lk[np.isin(lk[:, 0], ns) & ~np.isin(lk[:, 0], vague)]
                ps, pl = pairs // 1024, pairs % 1024
                lo, hi = np.searchsorted(ps, have[:, 1], "left"), np.searchsorted(ps, have[:, 1], "right")
                n = hi - lo
                at = np.repeat(lo - np.cumsum(n) + n, n) + np.arange(n.sum())
                s2, p2, l2 = np.repeat(have[:, 0], n), np.repeat(have[:, 1], n), pl[at]
                miss = ~np.isin(s2 * 1024 + l2, pairs)
                short = np.stack([s2[miss], p2[miss], l2[miss]], 1)
            if len(gone) or len(short):
                g = gone[0] if len(gone) else short[0]
                lvl = f" at MS level {int(short[0][2])}" if not len(gone) else ""
                rep.add(rule, sev, f"{name}: {len(np.unique(gone[:, 0])) + len(np.unique(short[:, 0]))} spectr(a) name a "
                        f"precursor whose own precursor is not in the archive without replicating that link, first: "
                        f"source_index {int(g[0])} names precursor {int(g[1])}, whose own row has a null precursor_index"
                        f"{lvl}, but no row of {int(g[0])} has a null precursor_index{lvl and ' at that level'} — the writer "
                        f"MUST replicate the chain of previous MS levels under the same source_index", {"file": name, "column": "precursor_index"})
        if not np.isin(p, s).any():
            continue                              # no precursor has a precursor of its own: no chain to replicate
        vals, inv = np.unique(np.concatenate([s, p]), return_inverse=True)
        k = max(len(vals), 1)                     # dense ids, a link (s, p) packed into one int64
        link = np.unique(inv[:len(s)] * k + inv[len(s):])
        ls, lp = link // k, link % k              # sorted by ls
        lo, hi = np.searchsorted(ls, lp, "left"), np.searchsorted(ls, lp, "right")
        n = hi - lo                               # the links (p, q) of each link (s, p)
        at = np.repeat(lo - np.cumsum(n) + n, n) + np.arange(n.sum())
        s2, p2, q2 = np.repeat(ls, n), np.repeat(lp, n), lp[at]
        miss = (q2 != s2) & ~np.isin(s2 * k + q2, link)
        if miss.any():
            j = int(np.argmax(miss))
            s_, p_, q_ = int(vals[s2[j]]), int(vals[p2[j]]), int(vals[q2[j]])
            rep.add(rule, sev, f"{name}: {len(np.unique(s2[miss] * k + q2[miss]))} link(s) of an MSn precursor chain are "
                    f"not replicated, first: source_index {s_} names precursor {p_}, whose own row names precursor {q_}, "
                    f"but no row of {s_} names {q_} — the writer MUST replicate the chain of previous MS levels under the "
                    f"same source_index", {"file": name, "column": "precursor_index"})

def p_co_isolation_index(ar, rule, rep, params):
    """spectra.md:304-305: with several selected ions from the same precursor selection (co-isolation)
    "writers SHOULD write the `selected_ion_index` column". Per (source_index, precursor_index): the
    selected ions are the rows, a FAIMS ramp's end record (ion_mobility_type MS:1003451) counted with its
    start (spectra.md:312: one ion, two records); the precursor selections are the rows of the precursors
    table under that key (at least one). More ions than selections is co-isolation: its rows have a
    non-null selected_ion_index (warning). Several rows that are not more ions than selections (a ramp,
    two precursor selections of one ion each) are not told apart from co-isolation: info.
    params: file, [precursors]. DATA_SCAN.
    ponytail: rows with a null precursor_index are not grouped — without the precursor in the archive,
    co-isolation cannot be told from an MSn chain."""
    f = params["file"]
    src, pi = _ints(ar, f, "source_index"), _ints(ar, f, "precursor_index")
    if src is None or pi is None or _hidden(ar, f, "selected_ion_index"):
        return
    sii = _ints(ar, f, "selected_ion_index")
    if sii is None and _kind(ar, f, "selected_ion_index"):
        return                                    # another type: the columns rule's finding
    rows = np.nonzero(src[1] & pi[1])[0]
    if not len(rows):
        return
    pf_ = params.get("precursors")
    ps, pp = (_ints(ar, pf_, "source_index"), _ints(ar, pf_, "precursor_index")) if pf_ else (None, None)
    none = np.zeros(0, np.int64)
    both = ps[1] & pp[1] if ps is not None and pp is not None else None
    a = np.concatenate([src[0][rows], ps[0][both] if both is not None else none])
    b = np.concatenate([pi[0][rows], pp[0][both] if both is not None else none])
    vals, dense = np.unique(np.concatenate([a, b]).astype(np.int64), return_inverse=True)
    k = max(len(vals), 1)                         # dense ids, a key (s, p) packed into one int64
    key = dense[:len(a)].reshape(-1) * k + dense[len(a):].reshape(-1)
    keys, inv, size = np.unique(key[:len(rows)], return_inverse=True, return_counts=True)
    ion = np.ones(len(rows), bool)
    if _kind(ar, f, "ion_mobility_type") == "string":
        typ = ar.column(f, "ion_mobility_type").cast(pa.string())
        ion = ~pc.fill_null(pc.equal(typ, _RAMP[1]), False).to_numpy(zero_copy_only=False).astype(bool)[rows]
    ions = np.bincount(inv[ion], minlength=len(keys))
    sel = np.maximum(np.bincount(np.searchsorted(keys, key[len(rows):][np.isin(key[len(rows):], keys)]), minlength=len(keys)), 1)
    lacking = ~sii[1][rows] if sii is not None else np.ones(len(rows), bool)
    name = ar._fname(f)
    co = (ions > sel)[inv] & lacking
    if co.any():
        need = np.sort(rows[co])
        rep.add(rule, rule.get("severity", "warning"), f"{name}: {len(need)} selected ion row(s) are co-isolated ions (more "
                f"selected ions than precursor selections under their source_index and precursor_index) but have no "
                f"selected_ion_index, first at row {int(need[0])} — writers SHOULD write the selected_ion_index column",
                {"file": name, "row": int(need[0])})
    vague = ((size > 1) & ~(ions > sel))[inv] & lacking
    if vague.any():
        need = np.sort(rows[vague])
        rep.add(rule, "info", f"{name}: {len(need)} selected ion row(s) share their source_index and precursor_index with "
                f"another row without being more ions than precursor selections (a ramp's start and end, or one ion per "
                f"selection), first at row {int(need[0])}; no selected_ion_index — not judged as co-isolation",
                {"file": name, "row": int(need[0])})

_RAMP = ("MS:1003450", "MS:1003451")                 # FAIMS compensation voltage ramp start, ramp end

def p_ion_mobility_ramp(ar, rule, rep, params):
    """spectra.md:208-209: with a FAIMS compensation voltage ramp "the writer SHOULD record multiple `scan`
    records per `spectrum` with the ramp start and ramp end values in this column, with ion_mobility_type
    set to the matching ramp start or ramp end term, using the MS:1000571|sum of spectra combinator".
    For each spectrum with a scan whose ion_mobility_type is MS:1003450 or MS:1003451: it has a scan of
    each, every such scan has an ion_mobility_value, and the spectrum's spectra_combination (column, or
    MS:1000571 in its parameters list; absent or null reads as MS:1000795) is MS:1000571.
    params: file (scans table), metadata. DATA_SCAN."""
    f, mf = params["file"], params["metadata"]
    src = _ints(ar, f, "source_index")
    if src is None or _kind(ar, f, "ion_mobility_type") != "string":
        return
    typ = ar.column(f, "ion_mobility_type").cast(pa.string())
    ramp = pc.fill_null(pc.is_in(typ, value_set=pa.array(_RAMP)), False).to_numpy(zero_copy_only=False).astype(bool) & src[1]
    if not ramp.any():
        return
    valued = _numbers(ar.column(f, "ion_mobility_value"))[1] if _kind(ar, f, "ion_mobility_value") in _NUMBER \
        else np.full(len(typ), _hidden(ar, f, "ion_mobility_value"))
    ends = {}
    for s, t in zip(src[0][ramp].tolist(), typ.filter(pa.array(ramp)).to_pylist()):
        ends.setdefault(s, set()).add(t)
    name, sev, found = ar._fname(f), rule.get("severity", "warning"), []
    half = sorted(s for s, t in ends.items() if len(t) < 2)
    if half:
        found.append(f"{len(half)} spectr{'um has' if len(half) == 1 else 'a have'} a scan for only one end of the "
                     f"ramp (first source_index {half[0]})")
    unvalued = np.nonzero(ramp & ~valued)[0]
    if len(unvalued):
        found.append(f"{len(unvalued)} ramp scan(s) have no ion_mobility_value (first at row {int(unvalued[0])})")
    keys = _ints(ar, mf, "index")
    if keys is not None and _kind(ar, mf, "spectra_combination") in ("", "string") and not _hidden(ar, mf, "spectra_combination"):
        comb = np.full(len(keys[0]), None, dtype=object)
        if _kind(ar, mf, "spectra_combination") == "string":
            comb = np.array(ar.column(mf, "spectra_combination").cast(pa.string()).to_pylist(), dtype=object)
        pe = _param_entries(ar, mf, {"MS:1000571"})
        if pe is not None:
            comb[pe[0]] = "MS:1000571"
        at = _row_finder(keys)(np.array(sorted(ends), np.int64))
        other = [s for s, r in zip(sorted(ends), at.tolist()) if r >= 0 and comb[r] != "MS:1000571"]
        if other:
            found.append(f"{len(other)} ramp spectr{'um is' if len(other) == 1 else 'a are'} not combined with "
                         f"MS:1000571 sum of spectra in {ar._fname(mf)} (first index {other[0]})")
    for text in found:
        rep.add(rule, sev, f"{name}: FAIMS compensation voltage ramp: {text} — the writer SHOULD record a scan for the "
                f"ramp start and one for the ramp end, with their values in ion_mobility_value, combined with "
                f"MS:1000571", {"file": name, "column": "ion_mobility_type"})

def p_column_values(ar, rule, rep, params):
    """Value-level column definitions without an RFC keyword (a warning), from the column specs of every
    metadata table: a column whose spec lists `values` holds no other non-null value (spectra.md:131-132,
    chromatograms.md:46: scan_polarity is 1, -1 or null); a column whose spec says `unique` holds no
    non-null value twice (chromatograms.md:45: id is "a unique string identifier"). DATA_SCAN.
    ponytail: a unique column's values are held in memory, O(rows) of that column."""
    sev, specs = rule.get("severity", "warning"), params.get("_columns_all") or {}
    for t, name, fe in _tables_of(ar, set(KIND_SUFFIX) - set(SIGNAL_KINDS)):
        fields = ar.fields(name)
        for c, cs in specs.get(t, {}).get("columns", {}).items():
            kind = arrow_logical(fields.get(c, ""))
            if "values" in cs and kind in ("int", "uint"):
                allowed, bad, first, offset = pa.array(cs["values"], pa.int64()), 0, None, 0
                for (arr,) in ar.iter_batches(name, c):
                    out = pc.fill_null(pc.invert(pc.is_in(arr.cast(pa.int64(), safe=False), value_set=allowed)), False)
                    m = out.to_numpy(zero_copy_only=False).astype(bool) & pc.is_valid(arr).to_numpy(zero_copy_only=False)
                    if m.any() and first is None:
                        first = (offset + int(np.argmax(m)), arr[int(np.argmax(m))].as_py())
                    bad += int(m.sum()); offset += len(arr)
                if bad:
                    rep.add(rule, sev, f"{name}.{c}: {bad} row(s) hold a value other than {cs['values']} or null, first "
                            f"at row {first[0]} ({first[1]!r}) — the column is defined to hold only those values",
                            {"file": name, "column": c, "row": first[0]})
            if cs.get("unique") and kind == "string":
                vals = pa.chunked_array([a.cast(pa.string()) for (a,) in ar.iter_batches(name, c)], pa.string()).combine_chunks()
                counts = pc.value_counts(vals.drop_null())
                dup = counts.field("values").filter(pc.greater(counts.field("counts"), 1))
                if len(dup):
                    i = int(np.argmax(pc.fill_null(pc.is_in(vals, value_set=dup), False).to_numpy(zero_copy_only=False)))
                    rep.add(rule, sev, f"{name}.{c}: {len(dup)} value(s) occur in more than one row, first {vals[i].as_py()!r} "
                            f"at row {i} — the column is defined as a unique identifier", {"file": name, "column": c, "row": i})

def p_id_reference(ar, rule, rep, params):
    """String references to spectra in metadata tables, a warning each. params: checks, a list of {file,
    column, metadata, [key], mode}. mode "match" (spectra.md:262, chromatograms.md:86-87, keyword-less): where
    `key` (precursor_index) is non-null and names a row of `metadata`, `column` (precursor_id) holds that
    row's id. mode "usi" (spectra.md:195-199, :262-264 SHOULD): where `key` is null or absent, a non-null
    value names an external spectrum by a USI ("mzspec:" prefix; the five-part grammar is not checked,
    :202 lets the spectrum id be left out) — or, with `local`, the id of a spectrum of this archive.
    DATA_SCAN."""
    sev = rule.get("severity", "warning")
    for chk in params.get("checks", []):
        f, c, mf, key = chk.get("file"), chk.get("column"), chk.get("metadata"), chk.get("key")
        if not (isinstance(f, str) and isinstance(c, str)) or _kind(ar, f, c) != "string" \
                or (key and (_hidden(ar, f, key) or _kind(ar, f, key) not in ("int", "uint", ""))):
            continue
        vals = ar.column(f, c).cast(pa.string())
        given = pc.is_valid(vals).to_numpy(zero_copy_only=False)
        k = _ints(ar, f, key) if key else None
        linked = k[1] if k is not None else np.zeros(len(vals), bool)
        ids = ar.column(mf, "id").cast(pa.string()) if _kind(ar, mf, "id") == "string" else None
        name, loc = ar._fname(f), lambda r: {"file": ar._fname(f), "column": c, "row": int(r)}
        if chk.get("mode") == "match":
            keys = _ints(ar, mf, "index")
            if ids is None or keys is None:
                continue
            rows = np.nonzero(given & linked)[0]
            at = _row_finder(keys)(k[0][rows])
            rows, at = rows[at >= 0], at[at >= 0]
            same = pc.fill_null(pc.equal(vals.take(pa.array(rows, pa.int64())), ids.take(pa.array(at, pa.int64()))), False)
            off = ~same.to_numpy(zero_copy_only=False).astype(bool)
            if off.any():
                j = int(np.argmax(off))
                rep.add(rule, sev, f"{name}: {int(off.sum())} row(s) hold a {c} other than the id of the entity their {key} "
                        f"names, first at row {int(rows[j])} ({vals[int(rows[j])].as_py()!r}, but {ar._fname(mf)} row "
                        f"{int(at[j])} has id {ids[int(at[j])].as_py()!r}) — {c} is the id of the referenced entity", loc(rows[j]))
        else:
            rows = np.nonzero(given & ~linked)[0]
            if not len(rows):
                continue
            v = vals.take(pa.array(rows, pa.int64()))
            ok = pc.starts_with(pc.utf8_lower(v), "mzspec:")
            if chk.get("local") and ids is not None:
                ok = pc.or_(ok, pc.is_in(v, value_set=ids.drop_null()))
            off = ~pc.fill_null(ok, False).to_numpy(zero_copy_only=False).astype(bool)
            if off.any():
                j = int(np.argmax(off))
                rep.add(rule, sev, f"{name}: {int(off.sum())} row(s) name a spectrum outside this archive in {c} by "
                        f"{v[j].as_py()!r}, not by a USI, first at row {int(rows[j])} — for external spectra a USI "
                        f"(mzspec:…; USI000000 with a source file id for unpublished collections) SHOULD be used", loc(rows[j]))

_KNOWN_KINDS = {"entity_type": set(ENTITY_TABLE) | {"provenance", "proprietary", "other"},
                "data_kind": set(KIND_SUFFIX) | {"signature", "proprietary", "other", "sdrf"}}

def p_kind_prefix(ar, rule, rep, params):
    """entity-types.md:48-50, data-kinds.md:52-54: an application's own entity_type / data_kind SHOULD carry
    the prefix opt_ "or some other proprietary prefix". A files[] value outside the specification's lists is
    reported as info (treated as `other`, not opened); a warning when it plainly has no prefix (neither opt_
    nor any '<token>_' — another proprietary prefix cannot be told from a name) and the archive declares this
    profile's version (params.version, major.minor): a newer minor version may define it (index-file.md:633-635)."""
    v = declared_version(ar) or ""
    ours = v.split(".")[:2] == str(params.get("version", "")).split(".")[:2]
    seen = {}                                     # (field, value) -> member names
    for fe in _files(ar):
        for field, known in _KNOWN_KINDS.items():
            if isinstance(fe.get(field), str) and fe[field] not in known:
                seen.setdefault((field, fe[field]), []).append(fe["name"])
    for (field, val), names in seen.items():
        plain = not val.startswith("opt_") and not re.match(r"^[A-Za-z0-9]+_.", val)
        where = f"{names[0]}" + (f" and {len(names) - 1} more member(s)" if len(names) > 1 else "")
        loc = {"file": names[0], "path": field}
        if plain and ours:
            rep.add(rule, rule.get("severity", "warning"), f"{where}: {field} {val!r} is not one this specification "
                    f"lists and has no prefix — an application's own {field} SHOULD be prefixed with opt_ (or another "
                    f"proprietary prefix) to prevent name collision", loc)
        else:
            rep.add(rule, "info", f"{where}: {field} {val!r} is not one this specification lists — treated as other, "
                    f"its member is not checked", loc)

def p_entity_files_used(ar, rule, rep, params):
    """wavelength-spectra.md:6-8: the wavelength files "SHOULD be present only if wavelength spectra are
    included in the archive" — the tables of params.entity_type that the index lists all hold no row
    (footer row counts; empty-but-present files are legal, conformance.md:8, so a warning)."""
    ent = params.get("entity_type")
    mine = [(name, ar.num_rows(name)) for t, name, fe in _tables_of(ar) if fe["entity_type"] == ent]
    if mine and not any(n for _, n in mine):
        rep.add(rule, rule.get("severity", "warning"), f"{len(mine)} {ent} table(s) are present ({', '.join(n for n, _ in mine)}) "
                f"but hold no {ent} — these files SHOULD be present only if such entities are included in the archive",
                {"file": mine[0][0]})

_IM_ARRAY, _IM_DECONVOLUTED = "MS:1002893", ("MS:1003154", "MS:1003155", "MS:1003156")

def _im_entities(ar, f, entity, isa, exclude=()):
    """Entity indexes of signal table `f` with a value in an ion mobility array (array_type descends from
    MS:1002893, `exclude` left out) — rows of a point column or a chunk_secondary list holding a non-null
    value; an ion mobility main axis or transform column counts for every entity of the table.
    ponytail: the columns are read in batches; per-row-group statistics could spare the read."""
    if not ar.has_file(f):
        return np.zeros(0, np.int64)
    fields, doc = ar.fields(f), _array_index(ar, f, entity)[0]
    ims = [e for e in _ai_entries(doc) if isinstance(e.get("array_type"), str) and e["array_type"] not in exclude
           and _is_descendant(isa, e["array_type"], _IM_ARRAY) and e["path"] in fields]
    lay = next((l for l in ("point", "chunk") if f"{l}.{entity}_index" in fields), None)
    if not ims or lay is None or arrow_logical(fields[f"{lay}.{entity}_index"]) not in ("int", "uint"):
        return np.zeros(0, np.int64)
    whole = any(e["buffer_format"] not in ("point", "chunk_secondary") for e in ims)
    cols = [] if whole else [e["path"] for e in ims]
    found = []
    for batch in ar.iter_batches(f, f"{lay}.{entity}_index", *cols, batch_size=LIST_BATCH if lay == "chunk" else None):
        keys, m = batch[0], np.zeros(len(batch[0]), bool) if cols else np.ones(len(batch[0]), bool)
        for a in batch[1:]:
            if _is_list(a.type):
                flat = pc.list_flatten(a)
                m[pc.list_parent_indices(a).filter(pc.is_valid(flat)).to_numpy(zero_copy_only=False)] = True
            else:
                m |= pc.is_valid(a).to_numpy(zero_copy_only=False)
        found.append(np.unique(pc.filter(keys, pa.array(m)).drop_null().cast(pa.int64(), safe=False).to_numpy(zero_copy_only=False)))
    return np.unique(np.concatenate(found)) if found else np.zeros(0, np.int64)

def p_im_frame_representation(ar, rule, rep, params):
    """spectra.md:16-19: for timsTOF-style data, centroid in m/z but profiled in ion mobility and stored in
    spectra_peaks, "Writers SHOULD write the column ion_mobility_frame_representation (MS:1003439)". A
    spectrum with a value in an ion mobility array of spectra_peaks (not a deconvoluted one, MS:1003154-6:
    its ion mobility is processed already) carries MS:1003439 or a child: in a column carrying it (non-null),
    a boolean marker of a child (true), its parameters list, or the parameters of the files[] entry of
    spectra_metadata or spectra_peaks. The archive cannot say whether the frame's ion mobility is profiled,
    so a warning that names both readings. params: metadata, peaks. DATA_SCAN."""
    mf, pk, isa = params.get("metadata", "spectra_metadata"), params.get("peaks", "spectra_peaks"), params.get("_cv_isa", {})
    keys = _ints(ar, mf, "index")
    if keys is None or not ar.has_file(pk) or _hidden(ar, mf, "parameters"):
        return
    term = lambda a: isinstance(a, str) and (a == "MS:1003439" or _is_descendant(isa, a, "MS:1003439"))
    for fe in _files(ar):                         # stated for the whole table in its files[] entry
        plist = fe.get("parameters") if isinstance(fe.get("parameters"), list) else []
        if fe["name"] in (ar._fname(mf), ar._fname(pk)) and any(isinstance(x, dict) and term(x.get("accession")) for x in plist):
            return
    has = np.zeros(len(keys[0]), bool)
    spec = (params.get("_columns_all") or {}).get(mf, {}).get("columns", {})
    mapped = {m["path"]: m for m in _column_mappings(ar, mf)}
    for c, typ in ar.fields(mf).items():
        m = mapped.get(c, {})
        acc = m.get("accession") if c in mapped else spec.get(c, {}).get("accession")
        if "." in c or not term(acc):
            continue
        arr = ar.column(mf, c)
        has |= (pc.fill_null(arr, False) if arrow_logical(typ) == "bool" else pc.is_valid(arr)).to_numpy(zero_copy_only=False).astype(bool)
    if not has.all():
        kids = {a for a in (params.get("_cv_isa") or {}) if term(a)} | {"MS:1003439"}
        pe = _param_entries(ar, mf, kids)
        if pe is not None:
            has[pe[0]] = True
    if has.all():
        return
    ents = _im_entities(ar, pk, "spectrum", isa, _IM_DECONVOLUTED)
    at = _row_finder(keys)(ents)
    lack = (at >= 0) & ~has[np.maximum(at, 0)]
    if lack.any():
        n, first = int(lack.sum()), int(np.argmax(lack))
        rep.add(rule, rule.get("severity", "warning"), f"{ar._fname(mf)}: {n} spectr{'um carries' if n == 1 else 'a carry'} "
                f"a per-peak ion mobility array in {ar._fname(pk)} but no ion_mobility_frame_representation (MS:1003439), "
                f"first index {int(ents[first])} — for spectra centroided in m/z but profiled in ion mobility, writers SHOULD "
                f"state whether the ion mobility centroids were picked", {"file": ar._fname(mf), "row": int(at[first])})

def p_im_values_dimension(ar, rule, rep, params):
    """spectra.md:209: several ion mobility values of one spectrum are either "used and combined on the
    instrument" (the writer SHOULD record ramp start / end scans, MS:1003450 / MS:1003451) or "separately
    acquired per frame", when "an ion mobility dimension MUST instead be used in the signal data and/or
    peak data". The archive does not record which, so a heuristic warning: a spectrum with two or more
    scans holding distinct non-null ion_mobility_value outside a ramp has no value in an ion mobility array
    (MS:1002893) of spectra_data or spectra_peaks. params: scans, data, peaks. DATA_SCAN."""
    sc, isa = params.get("scans", "spectra_metadata_scans"), params.get("_cv_isa", {})
    src = _ints(ar, sc, "source_index")
    if src is None or _kind(ar, sc, "ion_mobility_value") not in _NUMBER:
        return
    v, ok = _numbers(ar.column(sc, "ion_mobility_value"))
    ok = ok & src[1] & ~np.isnan(v.astype(np.float64))
    if _kind(ar, sc, "ion_mobility_type") == "string":
        ramp = pc.is_in(ar.column(sc, "ion_mobility_type").cast(pa.string()), value_set=pa.array(_RAMP))
        ok &= ~pc.fill_null(ramp, False).to_numpy(zero_copy_only=False).astype(bool)
    if ok.sum() < 2:
        return
    pairs = np.unique(np.stack([src[0][ok], v[ok].astype(np.float64).view(np.int64)], 1), axis=0)
    ids, n = np.unique(pairs[:, 0], return_counts=True)
    cand = ids[n >= 2]
    if not len(cand):
        return
    for t in (params.get("data", "spectra_data"), params.get("peaks", "spectra_peaks")):
        cand = cand[~np.isin(cand, _im_entities(ar, t, "spectrum", isa))]
    if len(cand):
        name = ar._fname(sc)
        rep.add(rule, rule.get("severity", "warning"), f"{name}: {len(cand)} spectr{'um has' if len(cand) == 1 else 'a have'} "
                f"scans with several distinct ion_mobility_value outside a ramp but no ion mobility array in the signal or "
                f"peak data, first source_index {int(cand[0])} — combined on the instrument, the writer SHOULD record ramp "
                f"start / end scans (MS:1003450 / MS:1003451); separately acquired per frame, an ion mobility dimension MUST "
                f"be used in the signal data (spectra.md:209)", {"file": name, "column": "ion_mobility_value"})

_STATED = {"MS:1000127": 1, "MS:1000128": 2}       # _representations codes; 3 = another value (MS:1000525)

def _representations(ar, f, params):
    """Per row of a spectrum metadata table, the spectrum representation it states, as int8 codes: 0 none,
    1 centroid (MS:1000127), 2 profile (MS:1000128), 3 another value. Read from a string column carrying
    MS:1000525 (spectrum_representation, or a column mapped to it), a boolean term-marker column mapped
    to MS:1000127 / MS:1000128 (its true rows), else an entry of the row's parameters list (MS:1000127,
    MS:1000128, or MS:1000525 itself). Streamed; the result is one byte per row. None when such a column
    or the parameters list is encrypted (what it holds is unknown)."""
    out = np.zeros(ar.num_rows(f), np.int8)
    spec = (params.get("_columns_all") or {}).get(f, {}).get("columns", {})
    mapped = {m["path"]: m for m in _column_mappings(ar, f)}
    carries = lambda c: (mapped[c].get("accession") if c in mapped else spec.get(c, {}).get("accession")) in ("MS:1000525", *_STATED)
    if any(_hidden(ar, f, c) and (c == "parameters" or carries(c)) for c in ar.pf(f).schema_arrow.names):
        return None
    for c, typ in ar.fields(f).items():
        m = mapped.get(c, {})
        acc = m.get("accession") if c in mapped else spec.get(c, {}).get("accession")
        string = acc == "MS:1000525" and arrow_logical(typ) == "string"
        marker = acc in _STATED and arrow_logical(typ) == "bool" and m.get("term_marker") is True
        if "." in c or not (string or marker):
            continue                              # not a representation, or another type: column_mapping_valid's finding
        offset = 0
        for (arr,) in ar.iter_batches(f, c):
            if string:
                arr = arr.cast(pa.string())
                code = np.where(pc.is_valid(arr).to_numpy(zero_copy_only=False), 3, 0).astype(np.int8)
                for term, k in _STATED.items():
                    code[pc.fill_null(pc.equal(arr, term), False).to_numpy(zero_copy_only=False).astype(bool)] = k
            else:
                code = np.where(pc.fill_null(arr, False).to_numpy(zero_copy_only=False).astype(bool), _STATED[acc], 0)
            seg = out[offset:offset + len(code)]
            seg[seg == 0] = code[seg == 0]
            offset += len(code)
    if (out == 0).any():
        pe = _param_entries(ar, f, {"MS:1000525", *_STATED})
        if pe is not None:
            for r, a in zip(pe[0].tolist(), pe[1].tolist()):
                if out[r] == 0:
                    out[r] = _STATED.get(a, 3)
    return out

def p_representation_present(ar, rule, rep, params):
    """schema/table_rules.json spectrum_must (MUST, scope /spectrum: a child of MS:1000525 spectrum
    representation), spectra.md:126-130: every spectrum states its representation — in a column, a
    term-marker column or its parameters list. Judged per row when some rows state one; a table where
    no row does is cv_term_placement_tables' finding. params: [file]. DATA_SCAN."""
    f = params.get("file", "spectra_metadata")
    if not ar.has_file(f):
        return
    codes = _representations(ar, f, params)
    none = codes == 0 if codes is not None else np.zeros(0, bool)
    if none.any() and not none.all():
        i, name = int(np.argmax(none)), ar._fname(f)
        rep.add(rule, rule.get("severity", "error"), f"{name}: {int(none.sum())} spectrum row(s) state no spectrum "
                f"representation (a child of MS:1000525) in a column or the parameters list, first at row {i} — every "
                f"spectrum MUST carry one", {"file": name, "row": i})

def p_representation_disposition(ar, rule, rep, params):
    """spectra.md, Signal data disposition: centroid spectra MUST be written to the peaks table, not
    the data_arrays table. A spectrum whose representation is MS:1000127 (centroid spectrum) — in the
    spectrum_representation column, a column mapped to MS:1000525, a boolean term marker or the
    parameters list (_representations) — and that declares data points but no peaks has its centroids
    in the profile table: error. Declaring both under MS:1000127 is the SHOULD (use MS:1000128 when
    both exist): warning. DATA_SCAN."""
    f = params.get("file", "spectra_metadata")
    kind = lambda c: _kind(ar, f, c)
    if kind("number_of_data_points") not in ("int", "uint") or kind("number_of_peaks") not in ("int", "uint", "") \
            or _hidden(ar, f, "number_of_peaks"):
        return
    codes = _representations(ar, f, params)
    centroid = codes == _STATED["MS:1000127"] if codes is not None else np.zeros(0, bool)
    if not centroid.any():
        return
    dp = _numbers(ar.column(f, "number_of_data_points"))[0] != 0
    pk = _numbers(ar.column(f, "number_of_peaks"))[0] != 0 if kind("number_of_peaks") else np.zeros(len(dp), bool)
    only, both = np.nonzero(centroid & dp & ~pk)[0], np.nonzero(centroid & dp & pk)[0]
    name = ar._fname(f)
    if len(only):
        rep.add(rule, rule.get("severity", "error"), f"{name}: {len(only)} spectrum row(s) are centroid spectra "
                f"(MS:1000127) with their points in the data_arrays table and none in the peaks table, first at row "
                f"{int(only[0])} — centroid spectra MUST be written to the peaks table", {"file": name, "row": int(only[0])})
    if len(both):
        rep.add(rule, "warning", f"{name}: {len(both)} spectrum row(s) hold both profile points and peaks but are "
                f"labelled centroid (MS:1000127), first at row {int(both[0])} — with both representations a writer "
                f"SHOULD use MS:1000128", {"file": name, "row": int(both[0])})

PRIMITIVES = {
    "index_files_present": p_index_files_present, "members_listed": p_members_listed,
    "columns_present": p_columns_present, "key_column_first": p_key_column_first, "entity_keys": p_entity_keys,
    "array_index": p_array_index, "signal_order": p_signal_order, "array_conventions": p_array_conventions,
    "chunk_contents": p_chunk_contents, "chunk_transforms": p_chunk_transforms,
    "parquet_page_index": p_parquet_page_index, "parquet_row_group_health": p_parquet_row_group_health,
    "zip_stored": p_zip_stored, "zip_flags": p_zip_flags, "member_checksum": p_member_checksum,
    "json_schema": p_json_schema, "id_references": p_id_references, "foreign_key": p_foreign_key,
    "column_mapping": p_column_mapping,
    "cv_list_consistency": p_cv_list_consistency, "cv_terms_exist": p_cv_terms_exist,
    "cv_mapping": p_cv_mapping, "cv_mapping_json": p_cv_mapping_json,
    "entity_point_counts": p_entity_point_counts, "count_implies_rows": p_count_implies_rows,
    "aux_arrays": p_aux_arrays, "parameter_once": p_parameter_once,
    "representation_disposition": p_representation_disposition,
    "representation_present": p_representation_present,
    "time_sorted": p_time_sorted, "time_from_scans": p_time_from_scans, "list_not_null": p_list_not_null,
    "row_sequence": p_row_sequence, "precursor_ms_level": p_precursor_ms_level,
    "precursor_order": p_precursor_order, "precursor_chain": p_precursor_chain,
    "co_isolation_index": p_co_isolation_index, "ion_mobility_ramp": p_ion_mobility_ramp,
    "provenance_table": p_provenance_table, "provenance_signatures": p_provenance_signatures,
    "list_order": p_list_order,
    "footer_count_equals_rows": p_footer_count_equals_rows,
    "footer_count_implies_rows": p_footer_count_implies_rows,
    "footer_equals_points_in_file": p_footer_equals_points_in_file,
    "imaging_positions": p_imaging_positions, "imaging_position_pairs": p_imaging_position_pairs,
    "imaging_grid": p_imaging_grid, "imaging_grid_terms": p_imaging_grid_terms,
    "imaging_preferred_unit": p_imaging_preferred_unit, "cv_uri_form": p_cv_uri_form,
    "cv_uri_release": p_cv_uri_release, "param_names": p_param_names, "param_value_present": p_param_value_present,
    "sdrf_sample_names": p_sdrf_sample_names, "index_term_implies": p_index_term_implies,
    "column_values": p_column_values, "id_reference": p_id_reference, "kind_prefix": p_kind_prefix,
    "entity_files_used": p_entity_files_used, "im_frame_representation": p_im_frame_representation,
    "im_values_dimension": p_im_values_dimension,
}
# Primitives that read whole columns; --quick skips them. member_checksum, cv_list_consistency,
# cv_terms_exist, param_names, cv_mapping, column_mapping and the footer counters limit their own reads under --quick.
DATA_SCAN = {"entity_keys", "signal_order", "chunk_contents", "foreign_key", "entity_point_counts", "count_implies_rows",
             "aux_arrays", "parameter_once", "representation_disposition", "imaging_position_pairs",
             "representation_present", "time_sorted", "time_from_scans", "list_not_null", "row_sequence",
             "precursor_ms_level", "precursor_order", "precursor_chain", "co_isolation_index", "ion_mobility_ramp",
             "column_values", "id_reference", "im_frame_representation", "im_values_dimension"}

# -------------------------------------------------------------------------------- profile cache
@functools.lru_cache(maxsize=8)
def _load_profile(profile_dir_str):
    """Parse and cache a Profile by its directory path.
    Profile objects are immutable after construction; caching is safe for the process lifetime.
    Saves ~35 ms of OBO parsing per validation in server / batch usage."""
    return Profile(Path(profile_dir_str))

# -------------------------------------------------------------------------------- run
def run(archive_path, profile=None, profiles_root=PROFILES_ROOT, quick=False, medium=False, progress_cb=None):
    ar = Archive(archive_path)
    try:
        prof_dir, note, note_level = resolve_profile(ar, profiles_root, explicit=profile)
        prof = _load_profile(str(prof_dir))
        rep = Report(prof, archive_path)
        if progress_cb:
            progress_cb({"n": 0, "total": None, "rule": "reading archive"})
        rep.archive_info = _archive_info(ar, progress_cb=progress_cb)
        if ar._http is not None and ar._http.failure:
            raise ar._http.failure
        for fi in rep.archive_info:
            et = fi.get("entity_type") or ""
            dk = fi.get("data_kind") or ""
            tag = f" [{et}/{dk}]" if et or dk else ""
            facet_parts = [
                f"{fac['name']} {fac['leaf_columns']}c {fac['compression']} {'/'.join(fac['encodings'])}"
                for fac in fi.get("facets", [])
            ]
            msg = (f"{fi['name']}{tag}  {fi['rows']:,} rows  {fi['row_groups']} RG"
                   f"  {_fmt_bytes(fi['file_bytes'])}")
            if facet_parts:
                msg += "  |  " + "  |  ".join(facet_parts)
            rep.add(_SUMMARY_RULE, "info", msg, location={"file": fi["name"]})
        if note:
            rep.add({"id": "profile_resolution", "primitive": "profile_resolution"}, note_level, note)
        catalog = prof.manifest.get("rule_primitive_catalog")
        if catalog != CATALOG_VERSION:
            rep.add({"id": "catalog_version", "primitive": "catalog_version"}, "warning",
                    f"profile needs rule catalog {catalog}, engine implements {CATALOG_VERSION}")

        # Pre-process rules into (rule, fn, params) triples, skipping unknowns / quick-skips.
        prepared, skipped = [], []
        v, pv = declared_version(ar), str(_dict(prof.manifest.get("mzpeak_spec")).get("version", ""))
        newer = v if v and _vkey(v)[0] == _vkey(pv)[0] and _vkey(v)[1:2] > _vkey(pv)[1:2] else None   # same major, newer minor
        for rule in prof.rules:
            prim = rule.get("primitive")
            fn = PRIMITIVES.get(prim)
            if fn is None:
                rep.add(rule, "warning", f"unknown primitive '{prim}' (catalog mismatch?)"); continue
            if quick and prim in DATA_SCAN:
                skipped.append(rule.get("id")); continue
            params = dict(rule.get("params", {}))
            params["_quick"] = quick
            if prim == "columns_present":
                params["_columns"] = prof.columns.get(params.get("schema_key") or params.get("file"))
                params["_newer_minor"] = newer
            elif prim in ("json_schema", "array_index"):
                params["_schema"] = prof.json_schemas.get(params.get("schema", "array_index"))
                params["_index_schema"] = prof.json_schemas.get("mzpeak_index")
            elif prim in ("id_references", "foreign_key", "provenance_table"):
                params["_schema"] = prof.json_schemas.get("mzpeak_index")
            elif prim in ("cv_mapping", "cv_mapping_json"):
                params["_mapping"] = prof.mappings.get(params.get("mapping_file"))
            params["_columns_all"] = prof.columns
            params.update(_schema_store=prof._json_schema_store, _index_schema=prof.json_schemas.get("mzpeak_index"),
                          _cv=prof.cv, _cv_isa=prof.cv_isa, _cv_names=prof.cv_names,
                          _cv_obsolete=prof.cv_obsolete, _cv_versions=rep.cv_versions)
            params["_cv_types"] = prof.cv_types
            prepared.append((rule, fn, params))

        if skipped:                               # a quick PASS is not a full PASS: say what was left out
            rep.add({"id": "quick_mode", "primitive": "quick_mode"}, "info",
                    f"--quick: {len(skipped)} of {len(prof.rules)} rules read whole columns and were skipped "
                    f"({', '.join(skipped[:6])}{', …' if len(skipped) > 6 else ''}); run without --quick for the full verdict")

        def _run_rule(rule, fn, params):
            try:
                fn(ar, rule, rep, params)
            except RemoteError:                   # the host failed, not the archive: an engine failure
                raise
            except EncryptedColumn as e:          # conformant (container.md, Encryption): not checkable, no error
                rep.add(rule, "info", f"rule '{rule.get('id')}' not applied: {e} and cannot be read without its key")
            except (OSError, UnicodeDecodeError) as e:   # damaged data (bit rot, truncation, pages pyarrow cannot
                # decode: DamagedMember) or a Parquet STRING / footer string that is not UTF-8: a finding, not a crash
                # ponytail: recognised by pyarrow's message ("Cannot decrypt ..."), not by a type
                if "decrypt" in str(e).lower():   # an encrypted column the footer reader could not place (see encrypted())
                    rep.add(rule, "info", f"rule '{rule.get('id')}' not applied: it reads an encrypted column, which "
                            f"cannot be read without its key ({str(e).strip()[:120]})")
                    return
                rep.add(rule, rule.get("severity", "error"), f"rule '{rule.get('id')}' could not read the data it checks "
                        f"— damaged member? ({type(e).__name__}: {str(e).strip()[:160]})")
            except Exception as e:                # at the rule's severity: an advisory rule never fails an archive
                rep.add(rule, rule.get("severity", "error"), f"rule '{rule.get('id')}' raised {type(e).__name__}: {e}")
            if ar._http is not None and ar._http.failure:   # however the reader on the way handled it
                raise ar._http.failure

        ar._medium = medium

        # Column prefetch for explicitly-requested --medium mode: warm the column() cache
        # in parallel before the sequential rule loop so multiple DATA_SCAN passes share I/O.
        # Skipped by default (auto-medium was removed: reading the full top-level struct per
        # column() call is wasteful when a rule only needs one nested leaf field — the streaming
        # iter_batches path, which pyarrow projects to the leaf, is cheaper in the common case).
        if medium and not quick:
            from concurrent.futures import ThreadPoolExecutor, as_completed
            prefetch = list({(params["file"], params["column"])
                             for r, fn, params in prepared
                             if r.get("primitive") in DATA_SCAN
                             and params.get("file") and params.get("column")
                             and ar.has_file(params["file"])})
            if len(prefetch) > 1:
                with ThreadPoolExecutor(max_workers=min(len(prefetch), 4)) as pool:
                    futs = [pool.submit(ar.column, f, c) for f, c in prefetch]
                    for fut in as_completed(futs):
                        try: fut.result()
                        except Exception: pass

        if progress_cb:
            progress_cb({"n": 0, "total": len(prepared), "rule": ""})

        for i, (rule, fn, params) in enumerate(prepared):
            if progress_cb:
                progress_cb({"n": i + 1, "total": len(prepared), "rule": rule.get("id", "")})
            _run_rule(rule, fn, params)
            if not medium:                        # memory O(one rule's columns), not O(every column read)
                ar._col.clear()

        return rep.to_dict()
    finally:
        ar.cleanup()

def _exit(code):
    """Leave the CLI with `code`, skipping the interpreter's teardown once the report is out: after pyarrow's
    threaded reads that teardown can abort ("terminate called without an active exception", exit 134), which
    turned finished runs into failures in CI."""
    try:
        sys.stdout.flush(); sys.stderr.flush()
    finally:
        os._exit(code)

def main():
    """The CLI. Never returns: it ends the process through os._exit (see _exit). Call run() in-process instead."""
    ap = argparse.ArgumentParser(description="Validate an mzPeak archive against a versioned profile.")
    ap.add_argument("archive", help=".mzpeak file or unpacked directory")
    ap.add_argument("--profile", help="explicit profile directory (overrides version resolution)")
    ap.add_argument("--profiles-dir", default=str(PROFILES_ROOT), help="root holding mzpeak-<version> profiles")
    ap.add_argument("--json", help="write the full JSON report to this path")
    ap.add_argument("--log", help="write the human-readable findings (errors/warnings/info) to this file")
    ap.add_argument("--quick", action="store_true", help="skip full-column data scans (metadata mode)")
    ap.add_argument("--medium", action="store_true",
                    help="hold every column a rule reads in memory for the whole run, so later rules do not "
                         "read it again; uses about the uncompressed size of the scanned columns in RAM")
    a = ap.parse_args()
    for stream in (sys.stdout, sys.stderr):       # member names are UTF-8 and may not fit the console's encoding
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(errors="backslashreplace")
    try:
        report = run(a.archive, profile=a.profile, profiles_root=a.profiles_dir,
                     quick=a.quick, medium=a.medium)
    except Exception as e:
        print(f"ERROR: {type(e).__name__}: {e}", file=sys.stderr); _exit(2)
    if a.json:
        Path(a.json).write_text(json.dumps(report, indent=2))
    s = report["summary"]
    lines = [f"mzPeak validation: {report['verdict']}  ({s['errors']} errors, {s['warnings']} warnings)",
             f"  archive: {report['archive']}",
             f"  profile: {report['profile']}  catalog {report['rule_primitive_catalog']}  CV {report['cv']}"]
    for f in report["findings"]:
        loc = f["location"]
        where = loc.get("file", "") + (f":{loc['column']}" if loc.get("column") else "")
        if loc.get("row") is not None: where += f"#row{loc['row']}"
        rec = f" [recover:{f['recovery']}]" if f.get("recovery") not in (None, "none") else ""
        cnt = f" (x{f['count']})" if f.get("count", 1) > 1 else ""
        lines.append(f"  {f['level'].upper():7} {f['ruleId'] or '-':28} {where}{rec}{cnt}\n           {f['message']}")
        if f.get("fix"):
            lines.append(f"           fix: {f['fix']}")
    print("\n".join(lines))
    if a.log:
        Path(a.log).write_text("\n".join(lines) + "\n", encoding="utf-8", errors="backslashreplace")
    _exit(1 if s["errors"] else 0)

if __name__ == "__main__":
    main()
