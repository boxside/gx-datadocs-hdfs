# app.py
import os
import re
import json
import shutil
from pathlib import Path
from urllib.parse import urlparse
import mimetypes
import posixpath
from typing import Dict, Any, List, Optional, Tuple
from flask import (
    Flask, request, redirect, url_for, jsonify, abort,
    Response, render_template, send_from_directory
)
from html import escape
from urllib.parse import quote
from dataclasses import dataclass
from datetime import UTC, datetime
from collections import OrderedDict

# =========================
# Konfigurasi lokasi files
# =========================
DEFAULT_DIRS = [Path("./gx/expectations"), Path("./gx/exccpectations")]

# Optional: use HDFS via pydoop when EXPECT_BASE_URL is hdfs://...

DOTENV_PATH = Path(".env")

def _read_from_dotenv(key: str = 'EXPECT_BASE_URL') -> str:
    try:
        if not DOTENV_PATH.exists():
            return ""
        # Simple .env parser: KEY=VALUE, ignore # comments
        for line in DOTENV_PATH.read_text(encoding="utf-8", errors="ignore").splitlines():
            line = line.strip()
            if not line or line.startswith('#'):
                continue
            if '=' in line:
                k, v = line.split('=', 1)
                if k.strip() == key:
                    return v.strip().strip('"\'')
        return ""
    except Exception:
        return ""

# If you want a hardcoded fallback, set this constant to your URL.
# Example: DEFAULT_EXPECT_BASE_URL = "hdfs://namenode:8020/gx/expectations"
DEFAULT_EXPECT_BASE_URL = ""

EXPECT_BASE_URL = (
    os.environ.get("EXPECT_BASE_URL")
    or _read_from_dotenv('EXPECT_BASE_URL')
    or DEFAULT_EXPECT_BASE_URL
    or ""
).strip()
def _detect_storage_mode(url: str) -> str:
    if not url:
        return "local"
    u = url.lower()
    if u.startswith("hdfs://"):
        return "hdfs"
    # file:// explicit local
    if u.startswith("file://"):
        return "local"
    # If it's an absolute path and exists locally, treat as local
    try:
        if url.startswith("/") and os.path.isabs(url) and os.path.exists(url):
            return "local"
    except Exception:
        pass
    # Accept path-only absolute HDFS paths like /user/xxx (when not present locally)
    if url.startswith("/"):
        return "hdfs"
    return "local"

STORAGE_MODE = _detect_storage_mode(EXPECT_BASE_URL)

HDFS_HOST = None
HDFS_PORT = None
HDFS_ROOT = None
_HDFS_FS = None
DOCS_BASE_URL = (os.environ.get("DOCS_BASE_URL") or _read_from_dotenv('DOCS_BASE_URL') or "").strip()
DOCS_MODE = _detect_storage_mode(DOCS_BASE_URL)
DOCS_HOST = None
DOCS_PORT = None
DOCS_ROOT = None
_HDFS_FS_DOCS = None
try:
    from pydoop import hdfs as _pyhdfs
except Exception:
    _pyhdfs = None

def _local_path_from_url(url: str) -> Optional[Path]:
    if not url:
        return None
    u = url.lower()
    if u.startswith("file://"):
        try:
            p = urlparse(url).path or "/"
            return Path(p)
        except Exception:
            return None
    if os.path.isabs(url):
        return Path(url)
    return None

if STORAGE_MODE == "hdfs":
    if EXPECT_BASE_URL.lower().startswith("hdfs://"):
        parsed = urlparse(EXPECT_BASE_URL)
        HDFS_HOST = parsed.hostname or None
        HDFS_PORT = parsed.port or 0
        HDFS_ROOT = (parsed.path or "/").rstrip("/") or "/"
    else:
        # path-only, use default cluster config
        HDFS_HOST = None
        HDFS_PORT = 0
        HDFS_ROOT = EXPECT_BASE_URL.rstrip("/") or "/"
    BASE_DISPLAY = EXPECT_BASE_URL
else:
    # Allow overriding local base via EXPECT_BASE_URL (file:// or absolute path)
    _override = _local_path_from_url(EXPECT_BASE_URL)
    if _override is not None:
        EXPECT_BASE = _override.resolve()
    else:
        EXPECT_BASE = next((p.resolve() for p in DEFAULT_DIRS if p.exists()), DEFAULT_DIRS[0].resolve())
    EXPECT_BASE.mkdir(parents=True, exist_ok=True)
    BACKUP_DIR = EXPECT_BASE / "_backups"
    BACKUP_DIR.mkdir(parents=True, exist_ok=True)
    BASE_DISPLAY = str(EXPECT_BASE)

# Parse DOCS_BASE_URL if set for HDFS
if DOCS_MODE == "hdfs":
    if DOCS_BASE_URL.lower().startswith("hdfs://"):
        _p = urlparse(DOCS_BASE_URL)
        DOCS_HOST = _p.hostname or None
        DOCS_PORT = _p.port or 0
        DOCS_ROOT = (_p.path or "/").rstrip("/") or "/"
    else:
        DOCS_HOST = None
        DOCS_PORT = 0
        DOCS_ROOT = DOCS_BASE_URL.rstrip("/") or "/"

AUTO_RELOAD_EXPECT_TYPES = True

def _discover_local_datadocs_base() -> Optional[Path]:
    try:
        root = Path("./gx/uncommitted/data_docs").resolve()
        if not root.exists():
            return None
        candidates: List[Path] = []
        # Prefer a folder named local_site first
        local_site = root / "local_site" / "index.html"
        if local_site.exists():
            return local_site.parent
        # Otherwise, pick the first index.html found one level deep
        for d in root.iterdir():
            if d.is_dir():
                ix = d / "index.html"
                if ix.exists():
                    candidates.append(ix.parent)
        return candidates[0] if candidates else None
    except Exception:
        return None
print(BASE_DISPLAY)
# Docs base: allow override via DOCS_BASE_URL when local, else auto-discover
DATA_DOCS_BASE = Path("./gx/uncommitted/data_docs/").resolve()
_docs_override = _local_path_from_url(DOCS_BASE_URL) if DOCS_MODE == "local" else None
if _docs_override is not None:
    DATA_DOCS_BASE = _docs_override.resolve()
else:
    # If the default location doesn't exist, try to discover another site folder
    if not DATA_DOCS_BASE.exists():
        _auto = _discover_local_datadocs_base()
        if _auto is not None:
            DATA_DOCS_BASE = _auto
INDEX_HTML_PATH = DATA_DOCS_BASE / "index.html"
EXPECT_TYPES_PATH = Path("./expect_types.json").resolve()

app = Flask(__name__)

# =========================
# Load Expectation Types JSON
# =========================
@dataclass
class ValidationRow:
    validation_success: str
    run_time: str
    _run_time_sort: float
    run_name: str
    asset_name: str
    batch_data: str
    batch_identifier: str
    _batch_identifier_sort: str
    expectation_suite_name: str
    _expectation_suite_name_sort: str
    _table_row_link_path: str
    _validation_success_text: str

    def as_dict(self) -> dict[str, Any]:
        return {
            "validation_success": self.validation_success,
            "run_time": self.run_time,
            "_run_time_sort": self._run_time_sort,
            "run_name": self.run_name,
            "asset_name": self.asset_name,
            "batch_data": self.batch_data,
            "batch_identifier": self.batch_identifier,
            "_batch_identifier_sort": self._batch_identifier_sort,
            "expectation_suite_name": self.expectation_suite_name,
            "_expectation_suite_name_sort": self._expectation_suite_name_sort,
            "_table_row_link_path": self._table_row_link_path,
            "_validation_success_text": self._validation_success_text,
        }


@dataclass
class ExpectationDisplay:
    status_icon: str
    status_label: str
    status_class: str
    description_html: str
    observed_summary: str
    unexpected_detail: str | None
    partial_unexpected: list[dict[str, Any]]
    expectation_config_pretty: str
    result_payload_pretty: str
    show_details: bool
    readable_name: str
    kwargs_json: str
    observed_raw: str | None
    parameters_html: str
    is_success: bool
    quantile_table_html: str | None
    observed_quantile_table_html: str | None

    def as_dict(self) -> dict[str, Any]:
        return {
            "status_icon": self.status_icon,
            "status_label": self.status_label,
            "status_class": self.status_class,
            "description_html": self.description_html,
            "observed_summary": self.observed_summary,
            "unexpected_detail": self.unexpected_detail,
            "partial_unexpected": self.partial_unexpected,
            "expectation_config_pretty": self.expectation_config_pretty,
            "result_payload_pretty": self.result_payload_pretty,
            "show_details": self.show_details,
            "readable_name": self.readable_name,
            "kwargs_json": self.kwargs_json,
            "observed_raw": self.observed_raw,
            "parameters_html": self.parameters_html,
            "is_success": self.is_success,
            "quantile_table_html": self.quantile_table_html,
            "observed_quantile_table_html": self.observed_quantile_table_html,
        }


@dataclass
class ExpectationSection:
    section_id: str
    title: str
    rows: list[ExpectationDisplay]

    def as_dict(self) -> dict[str, Any]:
        return {
            "section_id": self.section_id,
            "title": self.title,
            "rows": [row.as_dict() for row in self.rows],
        }
def _load_expect_types() -> List[Dict[str, Any]]:
    """Baca konfigurasi expectation types dari JSON. Jika gagal, pakai defaults."""
    defaults = [
        # ===== TABLE-LEVEL =====
        {
            "etype": "expect_table_row_count_to_be_between",
            "label": "Table row count between",
            "describe": "row count must be between {min_value} and {max_value}.",
            "value": ["min_value", "max_value"],
            "has_column": False
        },
        {
            "etype": "expect_table_columns_to_match_set",
            "label": "Table columns must match set",
            "describe": "table columns must match the configured set.",
            "value": [],
            "has_column": False
        },
        # ===== COLUMN-LEVEL (contoh umum, bisa ditambah di JSON) =====
        {
            "etype": "expect_column_values_to_not_be_null",
            "label": "Not null (no params)",
            "describe": "values must never be null.",
            "value": [],
            "has_column": True
        },
        {
            "etype": "expect_column_value_lengths_to_be_between",
            "label": "Length between (min,max)",
            "describe": "values must always be ≥ {min_value} and ≤ {max_value} characters long.",
            "value": ["min_value", "max_value", "mostly"],
            "has_column": True,
            "strict_flags": True
        },
        {
            "etype": "expect_column_values_to_match_regex",
            "label": "Match regex",
            "describe": "values must match this regular expression: {regex}.",
            "value": ["regex", "mostly"],
            "has_column": True
        },
        {
            "etype": "expect_column_values_to_be_in_set",
            "label": "In set",
            "describe": "values must be in set: {value_set}.",
            "value": ["value_set", "mostly"],
            "has_column": True
        },
        {
            "etype": "expect_column_values_to_be_between",
            "label": "Values between (min,max)",
            "describe": "values must be between {min_value} and {max_value}.",
            "value": ["min_value", "max_value", "mostly", "strict_min", "strict_max"],
            "has_column": True,
            "strict_flags": True
        },
        {
            "etype": "expect_column_unique_value_count_to_be_between",
            "label": "Unique value count between",
            "describe": "unique count must be between {min_value} and {max_value}.",
            "value": ["min_value", "max_value"],
            "has_column": True
        },
        {
            "etype": "expect_column_proportion_of_unique_values_to_be_between",
            "label": "Unique proportion between",
            "describe": "unique proportion must be between {min_value} and {max_value}.",
            "value": ["min_value", "max_value"],
            "has_column": True
        },
    ]
    try:
        if EXPECT_TYPES_PATH.exists():
            with EXPECT_TYPES_PATH.open("r", encoding="utf-8") as f:
                data = json.load(f)
                if isinstance(data, list) and all(isinstance(x, dict) for x in data):
                    return data
    except Exception:
        pass
    return defaults

EXPECT_TYPES: List[Dict[str, Any]] = _load_expect_types()

def get_type_cfg(etype: str) -> Optional[dict]:
    et = (etype or "").strip()
    for c in EXPECT_TYPES:
        if (c.get("etype") or "").strip() == et:
            return c
    return None

# Duplicate helpers removed: using earlier definitions of
# _parse_iso_datetime, _parse_validation_timestamp, _format_run_time, _status_components

# =========================
# Serve Data Docs (file aslinya GX)
# =========================

def _build_validation_rows() -> list[dict[str, Any]]:
    VAL_PATH = Path(BASE_DISPLAY.replace('expectations','uncommitted/validations'))
    if not Path(VAL_PATH).exists():
        return []

    rows: list[ValidationRow] = []

    for json_file in Path(VAL_PATH).rglob("*.json"):
        try:
            data = json.loads(json_file.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue

        try:
            relative_parts = json_file.relative_to(Path(VAL_PATH)).parts
        except ValueError:
            continue

        if len(relative_parts) < 4:
            continue

        expectation_suite_dir, run_name_dir, run_time_dir, batch_file = relative_parts[:4]
        batch_identifier = Path(batch_file).stem

        meta = data.get("meta", {})
        run_id_meta = meta.get("run_id", {})
        run_name = run_id_meta.get("run_name") or run_name_dir

        run_time = _parse_iso_datetime(run_id_meta.get("run_time"))
        if run_time is None:
            run_time = _parse_validation_timestamp(meta.get("validation_time"))

        run_time_label, run_time_sort = _format_run_time(run_time)

        success = bool(data.get("success"))
        status_icon, status_label, _ = _status_components(success)
        validation_success_html = (
            "\n                <span class=\"ge-index-page-table-validation-links-item\" >\n"
            f"                    {status_icon}\n"
            "                </span>\n            "
        )

        batch_spec = meta.get("batch_spec") or {}
        batch_spec_pretty = json.dumps(batch_spec, indent=2, sort_keys=True)
        batch_data_value = str(batch_spec.get("batch_data", ""))
        indented_batch_spec = "\n".join(
            f"        {line}" for line in batch_spec_pretty.splitlines()
        )
        batch_identifier_html = (
            "\n                <span class=\"m-0 p-0 cooltip\" >\n"
            f"                    {escape(batch_identifier)}\n"
            "                    <span class=top>\n"
            "                        Batch Spec:\n\n"
            f"{indented_batch_spec}\n"
            "                    </span>\n"
            "                </span>\n            "
        )

        expectation_suite_name = (
            meta.get("expectation_suite_name") or expectation_suite_dir
        )

        expectation_suite_html = (
            "\n                <a class=\"ge-index-page-table-expectation-suite-link\" "
            f"href=\"expectations/{escape(expectation_suite_dir)}\" "
            "style=\"word-break:break-all;\" >\n"
            f"                    {escape(expectation_suite_name)}\n"
            "                </a>\n            "
        )

        table_row_link_path = "/".join(
            [
                "",
                "validations",
                quote(expectation_suite_dir, safe=""),
                quote(run_name_dir, safe=""),
                quote(run_time_dir, safe=""),
                quote(batch_identifier, safe=""),
            ]
        )

        rows.append(
            ValidationRow(
                validation_success=validation_success_html,
                run_time=run_time_label,
                _run_time_sort=run_time_sort,
                run_name=run_name,
                asset_name=meta.get("active_batch_definition", {}).get(
                    "data_asset_name", ""
                ),
                batch_data=batch_data_value,
                batch_identifier=batch_identifier_html,
                _batch_identifier_sort=batch_identifier,
                expectation_suite_name=expectation_suite_html,
                _expectation_suite_name_sort=expectation_suite_name,
                _table_row_link_path=table_row_link_path,
                _validation_success_text=status_label,
            )
        )

    rows.sort(key=lambda row: row._run_time_sort, reverse=True)
    return [row.as_dict() for row in rows]

def _safe_send(base: Path, subpath: str):
    p = (base / subpath).resolve()
    if p.is_file() and (p == base or base in p.parents):
        subdir = str(p.parent.relative_to(base))
        return send_from_directory(str(base / subdir), p.name)
    abort(404)

def _safe_send_docs(subpath: str):
    """Serve Data Docs from HDFS or local."""
    # Normalize like a POSIX path
    norm = posixpath.normpath("/" + subpath).lstrip("/")
    # Small fallback: some GX builds reference images that might be missing.
    def _cdn_fallback(norm_path: str):
        try:
            if norm_path.startswith("static/images/"):
                fname = norm_path.split("/", 2)[-1].split("/")[-1]
                cdn = f"https://great-expectations-web-assets.s3.us-east-2.amazonaws.com/images/{fname}"
                return redirect(cdn, code=302)
        except Exception:
            pass
        return None
    if DOCS_MODE == "hdfs":
        if DOCS_ROOT is None:
            abort(404)
        pth = _hdfs_join(DOCS_ROOT, norm)
        try:
            fs = _hdfs_fs_docs()
            if not fs.exists(pth):
                fb = _cdn_fallback(norm)
                if fb is not None:
                    return fb
                abort(404)
            data = _hdfs_read_bytes(pth)
        except Exception:
            fb = _cdn_fallback(norm)
            if fb is not None:
                return fb
            abort(404)
        mime, _ = mimetypes.guess_type(pth)
        return Response(data, mimetype=mime or "application/octet-stream")
    # Local filesystem
    p = (DATA_DOCS_BASE / norm)
    if not p.exists():
        fb = _cdn_fallback(norm)
        if fb is not None:
            return fb
    return _safe_send(DATA_DOCS_BASE, norm)

@app.get("/index.html")
def redirect_index():
    return redirect(url_for("index"))

# Serve favicon independently of Data Docs static route
@app.route('/favicon.ico')
def favicon():
    icon_dir = Path(app.root_path) / 'static' / 'images'
    return send_from_directory(str(icon_dir), 'favicon.ico', mimetype='image/vnd.microsoft.icon')

# Local UI assets (avoid clobbering Data Docs /static route)
@app.get('/assets/<path:subpath>')
def ui_assets(subpath: str):
    base = Path(app.root_path) / 'static'
    # prevent path traversal
    norm = posixpath.normpath('/' + subpath).lstrip('/')
    return send_from_directory(str(base), norm)

@app.get("/validations/<path:subpath>")
def serve_validations(subpath: str):
    return _safe_send_docs(f"validations/{subpath}")

@app.get("/expectations/<path:subpath>")
def serve_expectations(subpath: str):
    return _safe_send_docs(f"expectations/{subpath}")

@app.get("/static/<path:subpath>")
def serve_docs_static(subpath: str):
    return _safe_send_docs(f"static/{subpath}")

@app.get("/docs")
@app.get("/datadocs")
def serve_docs_index():
    return _safe_send_docs("index.html")

# =========================
# Util file & backup
# =========================
def _hdfs_fs():
    global _HDFS_FS
    if _HDFS_FS is None:
        if _pyhdfs is None:
            abort(500, "pydoop not available but EXPECT_BASE_URL uses hdfs://")
        # If host/port not provided, use defaultFS from Hadoop config
        if HDFS_HOST is None and not HDFS_PORT:
            _HDFS_FS = _pyhdfs.hdfs()
        else:
            _HDFS_FS = _pyhdfs.hdfs(host=HDFS_HOST, port=HDFS_PORT)
        # ensure backup dir exists
        bdir = _hdfs_join(HDFS_ROOT, "_backups")
        try:
            _HDFS_FS.create_directory(bdir)
        except Exception:
            pass
    return _HDFS_FS

def _hdfs_fs_docs():
    global _HDFS_FS_DOCS
    if _HDFS_FS_DOCS is None:
        if _pyhdfs is None:
            abort(500, "pydoop not available but DOCS_BASE_URL uses hdfs://")
        # If no explicit host/port for docs, use defaultFS from Hadoop config
        if DOCS_HOST is None and (not DOCS_PORT):
            _HDFS_FS_DOCS = _pyhdfs.hdfs()
        else:
            _HDFS_FS_DOCS = _pyhdfs.hdfs(host=DOCS_HOST, port=DOCS_PORT)
    return _HDFS_FS_DOCS

def _hdfs_join(root: str, child: str) -> str:
    return (root.rstrip("/") + "/" + child.lstrip("/"))

def _hdfs_read_text(path: str) -> str:
    # Read text from HDFS using pydoop module-level open
    if _pyhdfs is None:
        abort(500, "pydoop not available for HDFS read")
    try:
        with _pyhdfs.open(path, 'rt') as f:
            return f.read()
    except Exception:
        with _pyhdfs.open(path, 'r') as f:
            data = f.read()
            return data.decode('utf-8') if isinstance(data, (bytes, bytearray)) else data

def _hdfs_read_bytes(path: str) -> bytes:
    if _pyhdfs is None:
        abort(500, "pydoop not available for HDFS read")
    try:
        with _pyhdfs.open(path, 'rb') as f:
            return f.read()
    except Exception:
        with _pyhdfs.open(path, 'r') as f:
            data = f.read()
            return data if isinstance(data, (bytes, bytearray)) else str(data).encode('utf-8')

def _hdfs_write_text(path: str, text: str):
    if _pyhdfs is None:
        abort(500, "pydoop not available for HDFS write")
    try:
        with _pyhdfs.open(path, 'wt') as f:
            f.write(text)
            return
    except Exception:
        with _pyhdfs.open(path, 'w') as f:
            b = text.encode('utf-8') if not isinstance(text, (bytes, bytearray)) else text
            f.write(b)

def _safe_suite_name(name: str) -> str:
    return "".join(c for c in name if c.isalnum() or c in ("-", "_", ".", "/"))

def _suite_path(name: str):
    safe = _safe_suite_name(name)
    if STORAGE_MODE == "hdfs":
        return _hdfs_join(HDFS_ROOT, f"{safe}.json")
    p = (EXPECT_BASE / safe).with_suffix(".json")
    p = p.resolve()
    if EXPECT_BASE not in p.parents:
        abort(400, "Invalid suite name")
    return p

def _load_suite(name: str) -> Dict[str, Any]:
    path = _suite_path(name)
    if STORAGE_MODE == "hdfs":
        fs = _hdfs_fs()
        if not fs.exists(path):
            abort(404, f"Suite '{name}' not found")
        text = _hdfs_read_text(path)
        return json.loads(text)
    if not path.exists():
        abort(404, f"Suite '{name}' not found")
    with path.open("r", encoding="utf-8") as f:
        return json.load(f)

def _atomic_write_json(path, payload: Dict[str, Any]):
    if STORAGE_MODE == "hdfs":
        fs = _hdfs_fs()
        tmp = path + ".tmp"
        _hdfs_write_text(tmp, json.dumps(payload, indent=2, ensure_ascii=False))
        # HDFS rename usually fails if destination exists; remove old first
        try:
            if fs.exists(path):
                fs.delete(path)
        except Exception:
            pass
        fs.rename(tmp, path)
        return
    tmp = path.with_suffix(path.suffix + ".tmp")
    with tmp.open("w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2, ensure_ascii=False)
        f.flush(); os.fsync(f.fileno())
    os.replace(tmp, path)

def _save_suite_post(name: str, payload: Dict[str, Any]) -> Optional[str]:
    path = _suite_path(name)
    if STORAGE_MODE == "hdfs":
        fs = _hdfs_fs()
        backup_path: Optional[str] = None
        try:
            if fs.exists(path):
                ts = datetime.utcnow().strftime("%Y%m%d-%H%M%S")
                stem = name.rsplit("/", 1)[-1].rsplit(".", 1)[0]
                bdir = _hdfs_join(HDFS_ROOT, "_backups")
                backup_path = _hdfs_join(bdir, f"{stem}.{ts}.json")
                # copy old file to backup
                old_text = _hdfs_read_text(path)
                _hdfs_write_text(backup_path, old_text)
            _atomic_write_json(path, payload)
        except Exception:
            return backup_path
        else:
            # delete backup if exists (same behavior as local code)
            if backup_path:
                try:
                    fs.delete(backup_path)
                except Exception:
                    pass
            return None
    # local filesystem
    backup_path: Optional[Path] = None
    try:
        if path.exists():
            ts = datetime.utcnow().strftime("%Y%m%d-%H%M%S")
            backup_path = (EXPECT_BASE / "_backups" / f"{path.stem}.{ts}.json").resolve()
            (EXPECT_BASE / "_backups").mkdir(parents=True, exist_ok=True)
            shutil.copy2(path, backup_path)
        try:
            _atomic_write_json(path, payload)
        except Exception:
            # Fallback to non-atomic write
            with path.open("w", encoding="utf-8") as f:
                json.dump(payload, f, indent=2, ensure_ascii=False)
                f.flush(); os.fsync(f.fileno())
    except Exception:
        return str(backup_path) if backup_path else None
    else:
        if backup_path and backup_path.exists():
            try:
                backup_path.unlink()
            except Exception:
                pass
        return None

# =========================
# Helpers
# =========================
def _columns_from_suite(suite: Dict[str, Any]) -> List[str]:
    cols: List[str] = []
    for e in suite.get("expectations", []):
        if e.get("expectation_type") == "expect_table_columns_to_match_set":
            ks = e.get("kwargs", {})
            if isinstance(ks.get("column_set"), list):
                cols = ks["column_set"]
                break
    if not cols:
        s = {e.get("kwargs", {}).get("column")
             for e in suite.get("expectations", []) if e.get("kwargs", {}).get("column")}
        cols = sorted(s)
    return cols

# Deprecated: not used by current UI
def _read_docs_index() -> Optional[str]:
    if DOCS_MODE == "hdfs":
        try:
            fs = _hdfs_fs_docs()
            pth = _hdfs_join(DOCS_ROOT or "/", "index.html")
            if not fs.exists(pth):
                return None
            return _hdfs_read_text(pth)
        except Exception:
            return None
    if not INDEX_HTML_PATH.exists():
        return None
    try:
        return INDEX_HTML_PATH.read_text(encoding="utf-8")
    except Exception:
        return None

# Deprecated: not used by current UI
def _inject_expectation_edit_column(raw_html: str) -> str:
    injection = r"""
<script>
(function(){
  // Suppress and remove the GX walkthrough modal
  try { localStorage.setItem('ge-walkthrough-modal-dismissed', 'true'); } catch(e) {}
  function nukeWalkthrough(){
    try {
      var m = document.querySelector('.ge-walkthrough-modal');
      if (m && m.parentNode) m.parentNode.removeChild(m);
      var backs = document.querySelectorAll('.modal-backdrop');
      backs.forEach(function(b){ if (b && b.parentNode) b.parentNode.removeChild(b); });
      if (document.body) {
        document.body.classList.remove('modal-open');
        try { document.body.style.removeProperty('padding-right'); } catch(e) {}
      }
    } catch(e) { console.log('GX walkthrough cleanup error:', e); }
  }
  function protectModal(){
    try {
      if (window.jQuery && jQuery.fn && jQuery.fn.modal) {
        var orig = jQuery.fn.modal;
        jQuery.fn.modal = function(){
          try {
            if (this && this.hasClass && this.hasClass('ge-walkthrough-modal')) {
              return this; // no-op for walkthrough modal
            }
          } catch(e) {}
          return orig.apply(this, arguments);
        };
      }
    } catch(e) { console.log('GX walkthrough override error:', e); }
  }
  function init(){ protectModal(); nukeWalkthrough(); setTimeout(nukeWalkthrough, 50); }
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', init);
  else init();
})();
</script>
<script>
(function(){
  // Inject an Edit action column into the suites table
  function editFormatter(value, row){
    if (!row || !row.expectation_suite_name) return '';
    var name = row.expectation_suite_name;
    return '<a class="btn btn-sm btn-primary" href="/suite/'+ encodeURIComponent(name) +'" ' +
           'onclick="event.stopPropagation();" target="_blank">Edit</a>';
  }
  function enhance(){
    try {
      var $t = $('#section-1-content-block-2-2-body-table');
      if (!$t.length || !$t.bootstrapTable) return;
      var opts = $t.bootstrapTable('getOptions');
      var cols = (opts.columns && opts.columns[0]) ? opts.columns[0].slice() : [];
      var has = cols.some(function(c){ return c && c.field === '_edit'; });
      if (!has) {
        cols.push({ field: '_edit', title: 'Actions', align: 'center', formatter: editFormatter });
        $t.bootstrapTable('refreshOptions', { columns: [ cols ] });
      }
    } catch(e) { console.log('GX inject error:', e); }
  }
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', enhance);
  else enhance();
})();
</script>
"""
    return raw_html.replace("</body>", injection + "\n</body>", 1)

# Deprecated: not used by current UI
def _list_suite_names() -> List[str]:
    if STORAGE_MODE == "hdfs":
        fs = _hdfs_fs()
        try:
            entries = fs.list_directory(HDFS_ROOT)
        except Exception:
            entries = []
        names: List[str] = []
        for st in entries:
            try:
                name = st.get("name") or ""
            except AttributeError:
                # some pydoop versions return dicts
                name = st["name"] if isinstance(st, dict) else ""
            if name.endswith(".json"):
                names.append(Path(name).stem)
        return sorted(names)
    return sorted(p.stem for p in EXPECT_BASE.glob("*.json"))

# Deprecated: not used by current UI
def _render_docs_home() -> str:
    raw = _read_docs_index()
    if raw is None:
        items = _list_suite_names()
        links = "".join(f'<li><a href="/suite/{name}">{name}</a></li>' for name in items) or "<li><em>No suite found</em></li>"
        return f"""<!doctype html>
<html><head><meta charset="utf-8"/><title>GX Suites</title>
<style>body{{font-family:system-ui,Arial;padding:24px}}a{{text-decoration:none}}ul{{line-height:1.8}}.muted{{color:#555}}</style>
</head><body><h1>Great Expectations Suites</h1>
<p class="muted">Base: <code>{BASE_DISPLAY}</code></p><ul>{links}</ul></body></html>"""
    return _inject_expectation_edit_column(raw)

def _short(v):
    if isinstance(v, float):
        return f"{v:.6g}"
    return v

def _describe_from_config(etype: str, kwargs: Dict[str, Any]) -> str:
    conf = get_type_cfg(etype)
    if not conf:
        return etype.replace("_", " ")
    tpl = conf.get("describe") or etype
    fmt_kwargs = dict(kwargs)
    if "value_set" in fmt_kwargs and isinstance(fmt_kwargs["value_set"], list):
        fmt_kwargs["value_set"] = ", ".join(map(str, fmt_kwargs["value_set"]))
    for k in list(fmt_kwargs.keys()):
        fmt_kwargs[k] = _short(fmt_kwargs[k])
    try:
        return tpl.format(**fmt_kwargs)
    except Exception:
        return tpl

# =========================
# Normalisasi, Validasi, Duplikat
# =========================
def _num_or_none(s: Optional[str]) -> Optional[float]:
    if s in (None, ""):
        return None
    try:
        return float(s) if "." in s else int(s)
    except Exception:
        return None

def _parse_in_set(s: str) -> List[Any]:
    vals: List[Any] = []
    for part in [p.strip() for p in s.split(",") if p.strip()]:
        try:
            vals.append(float(part) if "." in part else int(part))
        except ValueError:
            vals.append(part)
    return vals

def _parse_csv_strlist(s: str) -> List[str]:
    return [p.strip() for p in (s or '').split(',') if p.strip()]

def _validate_expectation_inputs(etype: str, kwargs: Dict[str, Any]) -> Tuple[bool, str]:
    if "min_value" in kwargs or "max_value" in kwargs:
        mn, mx = kwargs.get("min_value"), kwargs.get("max_value")
        if (mn is None) or (mx is None):
            return False, "min_value dan max_value wajib diisi."
        if not isinstance(mn, (int, float)) or not isinstance(mx, (int, float)):
            return False, "min_value/max_value harus numerik."
        if mn > mx:
            return False, "min_value tidak boleh > max_value."
    if "regex" in kwargs:
        rgx = kwargs.get("regex")
        if not isinstance(rgx, str) or not rgx:
            return False, "regex wajib diisi."
        try:
            re.compile(rgx)
        except re.error as e:
            return False, f"regex tidak valid: {e}"
    if "value_set" in kwargs:
        vs = kwargs.get("value_set")
        if not isinstance(vs, list) or len(vs) == 0:
            return False, "value_set wajib diisi (daftar nilai)."
    if "column_set" in kwargs:
        cs = kwargs.get("column_set")
        if not isinstance(cs, list) or len(cs) == 0:
            return False, "column_set wajib diisi (daftar kolom)."
    if "regex_list" in kwargs:
        rl = kwargs.get("regex_list")
        if not isinstance(rl, list) or len(rl) == 0 or not all(isinstance(x, str) and x for x in rl):
            return False, "regex_list wajib diisi (daftar regex)."
        # Try compile each regex
        try:
            for pat in rl:
                re.compile(pat)
        except re.error as e:
            return False, f"regex_list berisi pola tidak valid: {e}"
    if "type_list" in kwargs:
        tl = kwargs.get("type_list")
        if not isinstance(tl, list) or len(tl) == 0 or not all(isinstance(x, str) and x for x in tl):
            return False, "type_list wajib diisi (daftar tipe)."
    if "value" in kwargs:
        v = kwargs.get("value")
        needs_numeric = etype in {
            "expect_table_row_count_to_equal",
            "expect_table_column_count_to_equal",
            "expect_column_value_lengths_to_equal",
        }
        if v in (None, ""):
            return False, "value wajib diisi."
        if needs_numeric and not isinstance(v, (int, float)):
            return False, "value harus numerik."
    if "quantile_ranges" in kwargs:
        qr = kwargs.get("quantile_ranges") or {}
        if not isinstance(qr, dict):
            return False, "quantile_ranges tidak valid."
        qs = qr.get("quantiles")
        vr = qr.get("value_ranges")
        if not (isinstance(qs, list) and isinstance(vr, list) and len(qs) == len(vr) and len(qs) > 0):
            return False, "quantile_ranges harus berisi quantiles dan value_ranges dengan panjang sama."
        for rng in vr:
            if not (isinstance(rng, (list, tuple)) and len(rng) == 2):
                return False, "Setiap value_range harus [min, max]."
            mn, mx = rng
            if not (isinstance(mn, (int, float)) and isinstance(mx, (int, float))):
                return False, "Nilai min/max quantile harus numerik."
            if mn > mx:
                return False, "Untuk quantiles, min tidak boleh > max."
    return True, ""

def _canonical_key(etype: str, kwargs: Dict[str, Any]) -> Tuple:
    key: Dict[str, Any] = {"etype": etype}
    if "column" in kwargs:
        key["column"] = kwargs["column"]
    for nm in ("min_value", "max_value", "regex", "mostly", "strict_min", "strict_max", "exact_match", "value"):
        if nm in kwargs and kwargs[nm] is not None:
            key[nm] = kwargs[nm]
    if "value_set" in kwargs and kwargs["value_set"] is not None:
        vs = kwargs["value_set"]
        key["value_set"] = tuple(sorted(str(v) for v in vs)) if isinstance(vs, list) else vs
    if "column_set" in kwargs and kwargs["column_set"] is not None:
        cs = kwargs["column_set"]
        if isinstance(cs, list):
            # If exact_match is truthy, preserve order; otherwise treat as set
            if bool(kwargs.get("exact_match")):
                key["column_set"] = tuple(str(v) for v in cs)
            else:
                key["column_set"] = tuple(sorted(str(v) for v in cs))
        else:
            key["column_set"] = cs
    if "quantile_ranges" in kwargs and kwargs["quantile_ranges"] is not None:
        qr = kwargs["quantile_ranges"]
        if isinstance(qr, dict):
            qs = tuple(float(q) for q in (qr.get("quantiles") or []))
            vr = tuple((float(a), float(b)) for a, b in (qr.get("value_ranges") or []))
            key["quantile_ranges"] = (qs, vr)
    if "regex_list" in kwargs and kwargs["regex_list"] is not None:
        rl = kwargs["regex_list"]
        key["regex_list"] = tuple(sorted(str(x) for x in rl)) if isinstance(rl, list) else rl
    if "type_list" in kwargs and kwargs["type_list"] is not None:
        tl = kwargs["type_list"]
        key["type_list"] = tuple(sorted(str(x) for x in tl)) if isinstance(tl, list) else tl
    return tuple(sorted(key.items()))

def _has_existing_type(data: Dict[str, Any], etype: str, skip_idx: Optional[int] = None) -> bool:
    for i, e in enumerate(data.get("expectations", [])):
        if skip_idx is not None and i == skip_idx:
            continue
        if (e.get("expectation_type") or "").strip() == etype:
            return True
    return False

def _parse_iso_datetime(raw: str | None) -> datetime | None:
    if not raw:
        return None
    try:
        normalised = raw.replace("Z", "+00:00")
        return datetime.fromisoformat(normalised)
    except ValueError:
        return None


def _parse_validation_timestamp(raw: str | None) -> datetime | None:
    if not raw:
        return None
    for fmt in ("%Y%m%dT%H%M%S.%fZ", "%Y%m%dT%H%M%SZ"):
        try:
            return datetime.strptime(raw, fmt).replace(tzinfo=UTC)
        except ValueError:
            continue
    return None


def _format_run_time(dt: datetime | None) -> tuple[str, float]:
    if dt is None:
        return "Unknown", 0.0
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    dt_utc = dt.astimezone(UTC)
    return dt_utc.strftime("%Y-%m-%d %H:%M:%S UTC"), dt_utc.timestamp()


def _status_components(success: bool) -> tuple[str, str, str]:
    if success:
        return (
            '<i class="fas fa-check-circle text-success ge-success-icon" ></i>',
            "Success",
            "",
        )
    return (
        '<i class="fas fa-times text-danger ge-failed-icon" ></i>',
        "Failed",
        "table-danger",
    )


def _stringify_value(value: Any) -> str:
    if value is None:
        return "N/A"
    if isinstance(value, (dict, list)):
        try:
            return json.dumps(value, indent=2, sort_keys=True)
        except TypeError:
            return str(value)
    return str(value)


def _format_percentage(value: float) -> str:
    if value.is_integer():
        return f"{int(value)}%"
    return f"{value:.2f}%"


def _to_plain_number_string(val: Any) -> str:
    try:
        from decimal import Decimal, InvalidOperation
        d = Decimal(str(val))
        s = format(d, 'f')
        if '.' in s:
            s = s.rstrip('0').rstrip('.')
        return s
    except Exception:
        return str(val)


def _slugify(value: str) -> str:
    slug = "".join(ch.lower() if ch.isalnum() else "-" for ch in value)
    slug = "-".join(part for part in slug.split("-") if part)
    return slug or "section"


def _format_value_list(values: list[Any]) -> str:
    badges = [
        f"<span class=\"badge badge-secondary mr-1\">{escape(str(v))}</span>"
        for v in values
    ]
    return " ".join(badges)


def _existing_keys(data: Dict[str, Any], skip_idx: Optional[int] = None) -> List[Tuple]:
    keys = []
    for i, e in enumerate(data.get("expectations", [])):
        if skip_idx is not None and i == skip_idx:
            continue
        et = (e.get("expectation_type", "") or "").strip()
        kw = e.get("kwargs", {}) or {}
        keys.append(_canonical_key(et, kw))
    return keys


def _format_value_html(value: Any) -> str:
    if isinstance(value, (list, tuple)):
        items = []
        for v in value:
            vs = _to_plain_number_string(v) if isinstance(v, (int, float)) else str(v)
            items.append(f"<span class=\"badge badge-secondary mr-1\">{escape(vs)}</span>")
        return " ".join(items) or "<span class=\"text-muted\">N/A</span>"
    if isinstance(value, dict):
        return f"<pre class=\"code-snippet mb-0\">{escape(json.dumps(value, indent=2, sort_keys=True))}</pre>"
    if value is None or value == "":
        return "<span class=\"text-muted\">N/A</span>"
    vs = _to_plain_number_string(value) if isinstance(value, (int, float)) else str(value)
    return f"<code>{escape(vs)}</code>"


## Duplicate of _format_params_html removed; using earlier definition

def _load_validation_report(
    expectation_suite: str,
    run_name: str,
    run_time: str,
    batch_identifier: str,
) -> dict[str, Any] | None:
    json_path = (
        Path(BASE_DISPLAY.replace('expectations','uncommitted/validations'))
        / expectation_suite
        / run_name
        / run_time
        / f"{batch_identifier}.json"
    )

    if not json_path.exists():
        return None

    try:
        data = json.loads(json_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None

    meta = data.get("meta", {})
    run_id_meta = meta.get("run_id", {})
    run_name_value = run_id_meta.get("run_name") or run_name

    parsed_run_time = _parse_iso_datetime(run_id_meta.get("run_time"))
    if parsed_run_time is None:
        parsed_run_time = _parse_validation_timestamp(meta.get("validation_time"))
    run_time_label, _ = _format_run_time(parsed_run_time)

    success = bool(data.get("success"))
    status_icon, status_label, status_class = _status_components(success)

    statistics = data.get("statistics", {})
    batch_spec = meta.get("batch_spec") or {}
    batch_spec_pretty = json.dumps(batch_spec, indent=2, sort_keys=True)

    active_batch_definition = meta.get("active_batch_definition", {})
    batch_identifiers = active_batch_definition.get("batch_identifiers", {})
    batch_identifiers_pretty = (
        json.dumps(batch_identifiers, indent=2, sort_keys=True)
        if batch_identifiers
        else ""
    )

    batch_markers = meta.get("batch_markers", {})
    batch_markers_pretty = (
        json.dumps(batch_markers, indent=2, sort_keys=True) if batch_markers else ""
    )

    evaluation_parameters = meta.get("evaluation_parameters") or {}
    evaluation_parameters_pretty = (
        json.dumps(evaluation_parameters, indent=2, sort_keys=True)
        if evaluation_parameters
        else ""
    )

    table_level_expectations: list[ExpectationDisplay] = []
    column_expectations: OrderedDict[str, list[ExpectationDisplay]] = OrderedDict()

    for result in data.get("results", []):
        expectation_config = result.get("expectation_config", {})
        expectation_type = expectation_config.get("expectation_type", "Unknown")
        kwargs = expectation_config.get("kwargs", {})

        result_payload = result.get("result", {})
        success_flag = bool(result.get("success"))
        row_icon, row_label, row_class = _status_components(success_flag)

        description_html = _render_expectation_description(expectation_type, kwargs)
        observed_summary = _compute_observed_summary(
            expectation_type, result_payload, success_flag
        )
        unexpected_detail = _build_unexpected_detail(result_payload)
        partial_unexpected_entries = _extract_partial_unexpected(result_payload)
        observed_raw = (
            _stringify_value(result_payload.get("observed_value"))
            if isinstance(result_payload, dict)
            else None
        )
        params_html = _format_params_html(expectation_type, kwargs)
        quantile_table_html = None
        observed_quantile_table_html = None
        if expectation_type == "expect_column_quantile_values_to_be_between":
            qr = kwargs.get("quantile_ranges") or {}
            quantile_table_html = _build_quantile_expectation_table(qr)
            observed_quantile_table_html = _build_quantile_observed_table(result_payload)

        expectation_display = ExpectationDisplay(
            status_icon=row_icon,
            status_label=row_label,
            status_class=row_class,
            description_html=description_html,
            observed_summary=observed_summary,
            unexpected_detail=unexpected_detail,
            partial_unexpected=partial_unexpected_entries,
            expectation_config_pretty=json.dumps(
                expectation_config, indent=2, sort_keys=True
            ),
            result_payload_pretty=json.dumps(
                result_payload, indent=2, sort_keys=True
            )
            if result_payload
            else "{}",
            show_details=bool(unexpected_detail or partial_unexpected_entries),
            readable_name=expectation_type.replace("_", " "),
            kwargs_json=json.dumps(kwargs, sort_keys=True),
            observed_raw=observed_raw,
            parameters_html=params_html,
            is_success=success_flag,
            quantile_table_html=quantile_table_html,
            observed_quantile_table_html=observed_quantile_table_html,
        )

        column_name = kwargs.get("column")
        if column_name:
            column_expectations.setdefault(column_name, []).append(expectation_display)
        else:
            table_level_expectations.append(expectation_display)

    expectation_sections: list[ExpectationSection] = []
    if table_level_expectations:
        expectation_sections.append(
            ExpectationSection(
                section_id="section-3-table-level",
                title="Table-Level Expectations",
                rows=table_level_expectations,
            )
        )

    for column_name, rows in column_expectations.items():
        expectation_sections.append(
            ExpectationSection(
                section_id=f"section-3-column-{_slugify(column_name)}",
                title=column_name,
                rows=rows,
            )
        )

    original_html_path = (
        Path("gx/uncommitted/data_docs/local_site/validations")
        / expectation_suite
        / run_name
        / run_time
        / f"{batch_identifier}.html"
    )

    return {
        "summary": {
            "status_icon": status_icon,
            "status_label": status_label,
            "status_class": status_class,
            "success": success,
            "expectation_suite_name": meta.get("expectation_suite_name")
            or expectation_suite,
            "run_name": run_name_value,
            "run_time_label": run_time_label,
            "validation_time": meta.get("validation_time"),
            "run_time": run_time,
            "batch_identifier": batch_identifier,
            "data_asset_name": active_batch_definition.get("data_asset_name", ""),
            "datasource_name": active_batch_definition.get("datasource_name", ""),
            "data_connector_name": active_batch_definition.get(
                "data_connector_name", ""
            ),
            "batch_identifiers_pretty": batch_identifiers_pretty,
            "batch_markers_pretty": batch_markers_pretty,
            "batch_spec_pretty": batch_spec_pretty,
            "batch_spec_kv": _kv_list_from_mapping(batch_spec),
            "batch_identifiers_kv": _kv_list_from_mapping(batch_identifiers),
            "batch_markers_kv": _kv_list_from_mapping(batch_markers),
            "evaluation_parameters_pretty": evaluation_parameters_pretty,
            "great_expectations_version": meta.get("great_expectations_version", ""),
            "checkpoint_name": meta.get("checkpoint_name", ""),
        },
        "statistics": {
            "evaluated_expectations": statistics.get("evaluated_expectations", 0),
            "successful_expectations": statistics.get("successful_expectations", 0),
            "unsuccessful_expectations": statistics.get(
                "unsuccessful_expectations", 0
            ),
            "success_percent": statistics.get("success_percent"),
        },
        "expectation_sections": [section.as_dict() for section in expectation_sections],
        "expectation_suite": expectation_suite,
        "run_name": run_name,
        "run_time": run_time,
        "batch_identifier": batch_identifier,
        "original_html_path": str(original_html_path),
        "json_path": str(json_path),
    }


def _render_expectation_description(
    expectation_type: str, kwargs: dict[str, Any]
) -> str:
    def between_text(subject: str, min_value: Any | None, max_value: Any | None) -> str:
        if min_value is not None and max_value is not None:
            if min_value == max_value:
                return f"{subject} must be exactly {escape(_to_plain_number_string(min_value))}."
            return (
                f"{subject} must be between {escape(_to_plain_number_string(min_value))} and {escape(_to_plain_number_string(max_value))}."
            )
        if min_value is not None:
            return f"{subject} must be ≥ {escape(_to_plain_number_string(min_value))}."
        if max_value is not None:
            return f"{subject} must be ≤ {escape(_to_plain_number_string(max_value))}."
        return f"{subject} must be within the configured range."
    expectation_type = expectation_type or "Expectation"
    if expectation_type == "expect_compound_columns_to_be_unique":
        columns = kwargs.get("column_list") or []
        if columns:
            return (
                "Values for given compound columns must be unique together: "
                f"{_format_value_list(columns)}"
            )
        return "Compound columns must be unique."
    if expectation_type == "expect_table_row_count_to_be_between":
        return between_text("Row count", kwargs.get("min_value"), kwargs.get("max_value"))
    if expectation_type == "expect_column_values_to_not_be_null":
        return "values must never be null."
    if expectation_type == "expect_column_values_to_match_regex":
        regex = kwargs.get("regex")
        if regex is not None:
            return (
                "values must match this regular expression: "
                f"<code>{escape(str(regex))}</code>."
            )
        return "values must match the configured regular expression."
    if expectation_type == "expect_column_values_to_be_in_set":
        value_set = kwargs.get("value_set") or []
        if value_set:
            return (
                "values must belong to this set: "
                f"{_format_value_list(value_set)}"
            )
        return "values must be within the configured set."
    if expectation_type == "expect_table_columns_to_match_set":
        column_set = kwargs.get("column_set") or []
        if column_set:
            return (
                "table columns must match this set: "
                f"{_format_value_list(column_set)}"
            )
        return "table columns must match the configured set."
    if expectation_type == "expect_column_values_to_be_between":
        return between_text("values", kwargs.get("min_value"), kwargs.get("max_value"))
    if expectation_type == "expect_column_mean_to_be_between":
        return between_text("column mean", kwargs.get("min_value"), kwargs.get("max_value"))
    if expectation_type == "expect_column_median_to_be_between":
        return between_text("column median", kwargs.get("min_value"), kwargs.get("max_value"))
    if expectation_type == "expect_column_min_to_be_between":
        return between_text("column minimum", kwargs.get("min_value"), kwargs.get("max_value"))
    if expectation_type == "expect_column_max_to_be_between":
        return between_text("column maximum", kwargs.get("min_value"), kwargs.get("max_value"))
    if expectation_type == "expect_column_stdev_to_be_between":
        return between_text("column standard deviation", kwargs.get("min_value"), kwargs.get("max_value"))
    if expectation_type == "expect_column_unique_value_count_to_be_between":
        return between_text("unique value count", kwargs.get("min_value"), kwargs.get("max_value"))
    if expectation_type == "expect_column_quantile_values_to_be_between":
        q = kwargs.get("quantile_ranges", {}) or {}
        quantiles = q.get("quantiles") or []
        if quantiles:
            return (
                f"quantile values at {escape(str(quantiles))} must fall within their ranges."
            )
        return "quantile values must fall within their configured ranges."
    if expectation_type == "expect_column_values_to_be_unique":
        return "values must be unique."
    if expectation_type == "expect_table_columns_to_match_ordered_list":
        ordered_list = kwargs.get("column_list") or []
        if ordered_list:
            return (
                "table columns must match in this order: "
                f"{_format_value_list(ordered_list)}"
            )
        return "table columns must match the configured order."

    # Fallback description
    # Fallback: avoid dumping json parameters; provide a readable name
    readable = expectation_type.replace("_", " ")
    if "min_value" in kwargs or "max_value" in kwargs:
        return between_text(readable, kwargs.get("min_value"), kwargs.get("max_value"))
    return f"{escape(readable)}."

def _format_params_html(expectation_type: str, kwargs: dict[str, Any]) -> str:
    # Selectively present common parameters, hide noisy ones like batch_id
    preferred_order = (
        "column",
        "value_set",
        "regex",
        "min_value",
        "max_value",
        "strict_min",
        "strict_max",
        "quantile_ranges",
        "column_list",
    )
    items: list[tuple[str, Any]] = []
    for key in preferred_order:
        if key in kwargs:
            items.append((key, kwargs[key]))

    # Include any other remaining keys (excluding batch_id) at the end
    for key, val in kwargs.items():
        if key in preferred_order or key == "batch_id":
            continue
        items.append((key, val))

    if not items:
        return "<span class=\"text-muted\">—</span>"

    rows = []

    # Special table for quantile expectations
    if expectation_type == "expect_column_quantile_values_to_be_between" and isinstance(
        kwargs.get("quantile_ranges"), dict
    ):
        qr = kwargs["quantile_ranges"]
        quantiles = qr.get("quantiles") or []
        ranges = qr.get("value_ranges") or []
        if quantiles and ranges:
            header = (
                "<div class=\"mb-1\"><span class=\"text-muted\">quantiles:</span></div>"
            )
            table_rows = []
            for i, qv in enumerate(quantiles):
                r = ranges[i] if i < len(ranges) else [None, None]
                min_v = r[0] if isinstance(r, (list, tuple)) and len(r) > 0 else None
                max_v = r[1] if isinstance(r, (list, tuple)) and len(r) > 1 else None
                table_rows.append(
                    "<tr>"
                    f"<td><code>{escape(str(qv))}</code></td>"
                    f"<td><code>{escape(str(min_v)) if min_v is not None else '-'}</code></td>"
                    f"<td><code>{escape(str(max_v)) if max_v is not None else '-'}</code></td>"
                    "</tr>"
                )
            quantile_table = (
                "<div class=\"table-responsive\">"
                "<table class=\"table table-sm table-dark table-bordered mb-2\">"
                "<thead><tr><th>Quantile</th><th>Min</th><th>Max</th></tr></thead>"
                f"<tbody>{''.join(table_rows)}</tbody>"
                "</table></div>"
            )
            rows.append(header + quantile_table)
            # Remove the raw quantile_ranges from items so we don't duplicate
            items = [(k, v) for (k, v) in items if k != "quantile_ranges"]
    for key, val in items:
        rows.append(
            f"<div class=\"mb-1\"><span class=\"text-muted\">{escape(str(key))}:</span> "
            f"{_format_value_html(val)}</div>"
        )
    return "\n".join(rows)



def _build_quantile_expectation_table(qr: dict[str, Any]) -> str | None:
    if not isinstance(qr, dict):
        return None
    quantiles = qr.get("quantiles") or []
    ranges = qr.get("value_ranges") or []
    if not quantiles or not ranges:
        return None
    trs = []
    for i, qv in enumerate(quantiles):
        rng = ranges[i] if i < len(ranges) else [None, None]
        min_v = rng[0] if isinstance(rng, (list, tuple)) and len(rng) > 0 else None
        max_v = rng[1] if isinstance(rng, (list, tuple)) and len(rng) > 1 else None
        trs.append(
            "<tr>"
            f"<td><code>{escape(_to_plain_number_string(qv))}</code></td>"
            f"<td><code>{escape(_to_plain_number_string(min_v)) if min_v is not None else '-'}</code></td>"
            f"<td><code>{escape(_to_plain_number_string(max_v)) if max_v is not None else '-'}</code></td>"
            "</tr>"
        )
    table = (
        "<div class=\"table-responsive mt-2\">"
        "<table class=\"table table-sm table-dark table-bordered mb-0\">"
        "<thead><tr><th>Quantile</th><th>Min</th><th>Max</th></tr></thead>"
        f"<tbody>{''.join(trs)}</tbody>"
        "</table></div>"
    )
    return table


def _build_quantile_observed_table(result_payload: dict[str, Any]) -> str | None:
    if not isinstance(result_payload, dict):
        return None
    ov = result_payload.get("observed_value")
    if isinstance(ov, dict):
        quantiles = ov.get("quantiles") or []
        values = ov.get("values") or ov.get("quantile_values") or []
        if quantiles and values:
            trs = []
            for i, qv in enumerate(quantiles):
                val = values[i] if i < len(values) else None
                val_s = _to_plain_number_string(val) if val is not None else '-'
                trs.append(
                    "<tr>"
                    f"<td><code>{escape(_to_plain_number_string(qv))}</code></td>"
                    f"<td><code>{escape(val_s)}</code></td>"
                    "</tr>"
                )
            return (
                "<div class=\"table-responsive mt-2\">"
                "<table class=\"table table-sm table-dark table-bordered mb-0\">"
                "<thead><tr><th>Quantile</th><th>Observed</th></tr></thead>"
                f"<tbody>{''.join(trs)}</tbody>"
                "</table></div>"
            )
    return None


def _humanize_key(key: str) -> str:
    return key.replace("_", " ").title()


def _format_possible_timestamp(value: Any) -> str | None:
    if isinstance(value, str):
        dt = _parse_iso_datetime(value)
        if dt is None:
            dt = _parse_validation_timestamp(value)
        if dt is not None:
            label, _ = _format_run_time(dt)
            return label
    return None


def _kv_list_from_mapping(mapping: dict[str, Any]) -> list[dict[str, str]]:
    kvs: list[dict[str, str]] = []
    for k, v in mapping.items():
        label = _humanize_key(k)
        ts = _format_possible_timestamp(v)
        if ts is not None:
            value_html = f"<code>{escape(ts)}</code>"
        elif isinstance(v, (list, tuple)):
            value_html = _format_value_html(v)
        elif isinstance(v, (int, float)):
            value_html = f"<code>{escape(_to_plain_number_string(v))}</code>"
        elif isinstance(v, dict):
            value_html = (
                "<pre class=\"code-snippet mb-0\">"
                + escape(json.dumps(v, indent=2, sort_keys=True))
                + "</pre>"
            )
        else:
            value_html = f"<code>{escape(str(v))}</code>"

        kvs.append({"label": label, "value_html": value_html})
    return kvs


def _compute_observed_summary(
    expectation_type: str, result_payload: dict[str, Any], success: bool
) -> str:
    unexpected_percent = result_payload.get("unexpected_percent")
    percent_value: float | None = None
    if unexpected_percent is not None:
        try:
            percent_value = float(unexpected_percent)
        except (TypeError, ValueError):
            percent_value = None

    if expectation_type == "expect_column_values_to_not_be_null":
        if percent_value is not None:
            safe_percent = max(0.0, 100.0 - percent_value)
            return f"{_format_percentage(safe_percent)} not null"
        return "All values present" if success else "Null values detected"

    if percent_value is not None:
        return f"{_format_percentage(percent_value)} unexpected"

    observed_value = result_payload.get("observed_value")
    if observed_value is not None:
        return _stringify_value(observed_value)

    return "N/A"


def _build_unexpected_detail(
    result_payload: dict[str, Any]
) -> str | None:
    unexpected_count = result_payload.get("unexpected_count")
    if unexpected_count in (None, 0, "0"):
        return None
    try:
        unexpected_count_numeric = float(unexpected_count)
    except (TypeError, ValueError):
        unexpected_count_numeric = None

    element_count = result_payload.get("element_count")
    detail_parts = []
    if unexpected_count_numeric is not None:
        unexpected_count_text = (
            f"{int(unexpected_count_numeric)}" if unexpected_count_numeric.is_integer()
            else f"{unexpected_count_numeric:g}"
        )
        detail_parts.append(f"{unexpected_count_text} unexpected values found.")
    elif unexpected_count not in (None, ""):
        detail_parts.append(f"{unexpected_count} unexpected values found.")

    if unexpected_count_numeric is not None and element_count:
        try:
            percent = (unexpected_count_numeric / float(element_count)) * 100.0
            detail_parts.append(
                f"{_format_percentage(percent)} of {element_count} total rows."
            )
        except (TypeError, ValueError, ZeroDivisionError):
            pass

    if not detail_parts:
        return None
    return " ".join(detail_parts)


def _extract_partial_unexpected(
    result_payload: dict[str, Any]
) -> list[dict[str, Any]]:
    partial_counts = result_payload.get("partial_unexpected_counts") or []
    entries: list[dict[str, Any]] = []
    if partial_counts:
        for item in partial_counts:
            entries.append(
                {
                    "value": _stringify_value(item.get("value")),
                    "count": item.get("count", ""),
                }
            )
        return entries

    partial_list = result_payload.get("partial_unexpected_list") or []
    for item in partial_list:
        entries.append({"value": _stringify_value(item), "count": ""})
    return entries

# =========================
# Routes
# =========================

@app.route("/")
def index():
    validation_rows = _build_validation_rows()
    # Build expectation suites list
    suites: list[dict[str, str]] = []
    if Path(BASE_DISPLAY).exists():
        for p in Path(BASE_DISPLAY).glob("*.json"):
            name = p.stem
            suites.append(
                {
                    "expectation_suite_name": name,
                    "_table_row_link_path": "/expectations/" + quote(name, safe=""),
                }
            )
    suites.sort(key=lambda x: x["expectation_suite_name"].lower())
    return render_template(
        "index.html", validation_rows=validation_rows, expectation_suites=suites
    )


@app.route(
    "/validations/<expectation_suite>/<run_name>/<run_time>/<batch_identifier>"
)
def validation_report(expectation_suite: str, run_name: str, run_time: str, batch_identifier: str):
    report = _load_validation_report(
        expectation_suite, run_name, run_time, batch_identifier
    )
    if report is None:
        abort(404)
    return render_template("validation_report.html", **report)


def _load_expectation_suite(name: str) -> dict[str, Any] | None:
    path_json = Path(BASE_DISPLAY) / f"{name}.json"
    if not path_json.exists():
        return None
    try:
        suite = json.loads(path_json.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None

    expectations = suite.get("expectations", []) or []

    table_level: list[ExpectationDisplay] = []
    by_column: OrderedDict[str, list[ExpectationDisplay]] = OrderedDict()

    for exp in expectations:
        exp_type = exp.get("expectation_type", "")
        kwargs = exp.get("kwargs", {}) or {}
        desc_html = _render_expectation_description(exp_type, kwargs)
        params_html = _format_params_html(exp_type, kwargs)

        disp = ExpectationDisplay(
            status_icon="",
            status_label="",
            status_class="",
            description_html=desc_html,
            observed_summary="",
            unexpected_detail=None,
            partial_unexpected=[],
            expectation_config_pretty=json.dumps(exp, indent=2, sort_keys=True),
            result_payload_pretty="{}",
            show_details=False,
            readable_name=exp_type.replace("_", " "),
            kwargs_json=json.dumps(kwargs, sort_keys=True),
            observed_raw=None,
            parameters_html=params_html,
            is_success=True,
            quantile_table_html=(
                _build_quantile_expectation_table(kwargs.get("quantile_ranges") or {})
                if exp_type == "expect_column_quantile_values_to_be_between"
                else None
            ),
            observed_quantile_table_html=None,
        )

        col = kwargs.get("column")
        if col:
            by_column.setdefault(col, []).append(disp)
        else:
            table_level.append(disp)

    sections: list[dict[str, Any]] = []
    if table_level:
        sections.append(
            ExpectationSection(
                section_id="suite-section-table-level",
                title="Table-Level Expectations",
                rows=table_level,
            ).as_dict()
        )
    for col, rows in by_column.items():
        sections.append(
            ExpectationSection(
                section_id=f"suite-section-column-{_slugify(col)}",
                title=col,
                rows=rows,
            ).as_dict()
        )

    # Overview counts for notes
    total_expectations = len(expectations)
    unique_columns = len([s for s in sections if s["title"] != "Table-Level Expectations"])

    # Extract human descriptions for table-level to show in overview
    table_level_overview = []
    if sections and sections[0]["title"] == "Table-Level Expectations":
        for r in sections[0]["rows"]:
            table_level_overview.append(r["description_html"])  # already HTML

    meta = suite.get("meta", {}) or {}
    ge_version = meta.get("great_expectations_version") or suite.get(
        "great_expectations_version", ""
    )

    return {
        "name": name,
        "sections": sections,
        "raw": suite,
        "overview": {
            "great_expectations_version": ge_version,
            "table_level_descriptions": table_level_overview,
            "total_expectations": total_expectations,
            "unique_columns": unique_columns,
        },
    }

@app.route("/expectations/<suite_name>")
def expectation_suite_report(suite_name: str):
    suite = _load_expectation_suite(suite_name)
    if suite is None:
        abort(404)
    return render_template("expectation_suite.html", **suite)

@app.get("/suite/<path:suite>")
def view_suite(suite: str):
    global EXPECT_TYPES
    if AUTO_RELOAD_EXPECT_TYPES:
        EXPECT_TYPES = _load_expect_types()

    err = request.args.get("error", "")
    ok  = request.args.get("ok", "")
    data = _load_suite(suite)
    cols = _columns_from_suite(data)

    groups: Dict[str, List[Dict[str, Any]]] = {c: [] for c in cols}
    groups["_table"] = []
    for idx, e in enumerate(data.get("expectations", [])):
        k = e.get("kwargs", {}) or {}
        col = k.get("column")
        rec = {"idx": idx, "e": e}
        if col in groups:
            groups[col].append(rec)
        else:
            groups["_table"].append(rec)

    def _options_html(for_column: bool, default_etype: Optional[str] = None) -> str:
        """Bangun <option> dikelompokkan: Numeric vs Other."""
        items_num: List[str] = []
        items_other: List[str] = []
        for c in EXPECT_TYPES:
            is_col = bool(c.get("has_column", True))
            if for_column and not is_col:
                continue
            if (not for_column) and is_col:
                continue
            label = c.get("label") or c.get("etype")
            sel = ' selected="selected"' if default_etype and c.get("etype") == default_etype else ''
            opt = f'<option value="{c.get("etype")}"{sel}>{label}</option>'
            fields = set((c.get("value") or []))
            is_numeric = bool(fields.intersection({"min_value","max_value","mostly","strict_min","strict_max","quantile_ranges"}))
            (items_num if is_numeric else items_other).append(opt)
        if items_num and items_other:
            return (
                f'<optgroup label="Numeric">{"".join(items_num)}</optgroup>'
                f'<optgroup label="Other">{"".join(items_other)}</optgroup>'
            )
        return "".join(items_num or items_other)


    def _slug(s: str) -> str:
        return re.sub(r"[^a-z0-9\-]+", "-", s.lower()).strip("-")

    def _row_edit_form(suite_name: str, idx: int, e: Dict[str, Any]) -> str:
        t = (e.get("expectation_type","") or "").strip()
        k = e.get("kwargs",{}) or {}
        conf = get_type_cfg(t) or {}
        fields: List[str] = conf.get("value", []) or []
        wants_col = bool(conf.get("has_column", False))

        parts = [f'''
<form class="form-inline" method="post" action="{url_for('edit_expectation', suite=suite_name)}">
  <input type="hidden" name="idx" value="{idx}"/>
  <input type="hidden" name="etype" value="{t}"/>
''']

        if wants_col:
            col = k.get("column","") or ""
            parts.append(f'''
  <div class="form-group mr-2 mb-2">
    <label class="mr-1 text-muted">column</label>
    <input class="form-control form-control-sm" name="column" value="{col}" placeholder="(optional)"/>
  </div>''')

        def val(name, default=""):
            v = k.get(name)
            return "" if v is None else v

        if "min_value" in fields:
            parts.append(f'''
  <div class="form-group mr-2 mb-2">
    <label class="mr-1 text-muted">min</label>
    <input class="form-control form-control-sm" name="min_value" size="6" value="{val('min_value')}"/>
  </div>''')
        if "max_value" in fields:
            parts.append(f'''
  <div class="form-group mr-2 mb-2">
    <label class="mr-1 text-muted">max</label>
    <input class="form-control form-control-sm" name="max_value" size="6" value="{val('max_value')}"/>
  </div>''')
        if "regex" in fields:
            parts.append(f'''
  <div class="form-group mr-2 mb-2">
    <label class="mr-1 text-muted">regex</label>
    <input class="form-control form-control-sm" name="regex" size="18" value="{val('regex')}"/>
  </div>''')
        if "regex_list" in fields:
            joined = ",".join(map(str, k.get("regex_list", [])))
            parts.append(f'''
  <div class="form-group mr-2 mb-2">
    <label class="mr-1 text-muted">regex list</label>
    <input class="form-control form-control-sm" name="regex_list" size="30" value="{joined}" placeholder="regex1,regex2"/>
  </div>''')
        if "quantile_ranges" in fields:
            qr = k.get("quantile_ranges") or {}
            qs = qr.get("quantiles") or []
            vr = qr.get("value_ranges") or []
            def pair(q):
                try:
                    idx = qs.index(q)
                    rng = vr[idx] if idx < len(vr) else [None, None]
                except ValueError:
                    rng = [None, None]
                return (rng[0] if rng and len(rng) > 0 else "", rng[1] if rng and len(rng) > 1 else "")
            q1_min, q1_max = pair(0.25)
            md_min, md_max = pair(0.5)
            q3_min, q3_max = pair(0.75)
            are = "checked" if k.get("allow_relative_error") else ""
            parts.append(f'''
  <div class="w-100 mb-2">
    <table class="table table-sm table-bordered m-0" style="max-width:640px">
      <thead class="thead-light"><tr><th>Quantile</th><th>Min Value</th><th>Max Value</th></tr></thead>
      <tbody>
        <tr><td>Q1</td><td><input class="form-control form-control-sm" name="q1_min" size="8" value="{q1_min}"></td>
            <td><input class="form-control form-control-sm" name="q1_max" size="8" value="{q1_max}"></td></tr>
        <tr><td>Median</td><td><input class="form-control form-control-sm" name="median_min" size="8" value="{md_min}"></td>
            <td><input class="form-control form-control-sm" name="median_max" size="8" value="{md_max}"></td></tr>
        <tr><td>Q3</td><td><input class="form-control form-control-sm" name="q3_min" size="8" value="{q3_min}"></td>
            <td><input class="form-control form-control-sm" name="q3_max" size="8" value="{q3_max}"></td></tr>
      </tbody>
    </table>
    <div class="form-group form-check mt-2">
      <input type="checkbox" class="form-check-input" id="are-{idx}" name="allow_relative_error" value="1" {are}/>
      <label class="form-check-label text-muted" for="are-{idx}">allow_relative_error</label>
    </div>
  </div>''')
        if "column_set" in fields:
            joined = ",".join(map(str, k.get("column_set", [])))
            parts.append(f'''
  <div class="form-group mr-2 mb-2">
    <label class="mr-1 text-muted">columns</label>
    <input class="form-control form-control-sm" name="column_set" size="40" value="{joined}" placeholder="col_a,col_b,col_c"/>
  </div>''')
        if "type_list" in fields:
            joined = ",".join(map(str, k.get("type_list", [])))
            parts.append(f'''
  <div class="form-group mr-2 mb-2">
    <label class="mr-1 text-muted">type list</label>
    <input class="form-control form-control-sm" name="type_list" size="30" value="{joined}" placeholder="int,string,decimal"/>
  </div>''')
        if "value_set" in fields:
            joined = ",".join(map(str, k.get("value_set", [])))
            parts.append(f'''
  <div class="form-group mr-2 mb-2">
    <label class="mr-1 text-muted">set</label>
    <input class="form-control form-control-sm" name="value_set" size="30" value="{joined}" placeholder="comma,separated"/>
  </div>''')
        if "mostly" in fields:
            parts.append(f'''
  <div class="form-group mr-2 mb-2">
    <label class="mr-1 text-muted">mostly</label>
    <input class="form-control form-control-sm" name="mostly" size="5" value="{val('mostly', 1.0)}"/>
  </div>''')
        if "value" in fields:
            parts.append(f'''
  <div class="form-group mr-2 mb-2">
    <label class="mr-1 text-muted">value</label>
    <input class="form-control form-control-sm" name="value" size="10" value="{val('value')}"/>
  </div>''')
        for flag in ("strict_min","strict_max"):
            if flag in fields:
                checked = "checked" if k.get(flag) else ""
                parts.append(f'''
  <div class="form-group form-check mr-2 mb-2">
    <input type="checkbox" class="form-check-input" id="{flag}-{idx}" name="{flag}" value="1" {checked}/>
    <label class="form-check-label text-muted" for="{flag}-{idx}">{flag}</label>
  </div>''')
        if "exact_match" in fields:
            checked = "checked" if k.get("exact_match") else ""
            parts.append(f'''
  <div class="form-group form-check mr-2 mb-2">
    <input type="checkbox" class="form-check-input" id="exact_match-{idx}" name="exact_match" value="1" {checked}/>
    <label class="form-check-label text-muted" for="exact_match-{idx}">exact_match</label>
  </div>''')

        parts.append('''
  <button class="btn btn-sm btn-primary mb-2">Save</button>
  <a class="btn btn-sm btn-outline-secondary mb-2 ml-1" href="#" onclick="this.closest('.editwrap').classList.remove('open');return false;">Cancel</a>
</form>''')
        return "".join(parts)
    def _add_row_form(column: Optional[str], for_column: bool) -> str:
        col_value = column or ""
        default_et = 'expect_column_values_to_not_be_null' if for_column else None
        opts = _options_html(for_column, default_et)  # <-- pilih opsi sesuai section
        # untuk column-section kita tampilkan input hidden column (nilai default = nama kolom),
        # sedangkan untuk table-section tidak ada input column sama sekali
        column_input = f'<input type="hidden" name="column" value="{col_value}"/>' if for_column else ''
        return f"""
    <tr class="bg-dark">
    <td colspan="4" class="p-2">
        <details>
        <summary class="text-info">＋ Add expectation</summary>
        <form method="post" action="{url_for('add_expectation', suite=suite)}" class="form-inline add-form mt-2">
            {column_input}
            <div class="form-group mr-2 mb-2">
            <label class="mr-1 text-muted">Type</label>
            <select name="etype" class="form-control form-control-sm etype">
                {opts}
            </select>
            </div>

            <span class="param-slot d-inline-flex align-items-center mr-2 mb-2"></span>

            <button class="btn btn-sm btn-success mb-2">Add</button>

            <!-- templates untuk slot parameter -->
            <template data-template="min"><div class="form-group mr-2 mb-2">
            <label class="mr-1 text-muted">min</label>
            <input type="text" class="form-control form-control-sm" name="min_value" size="6" placeholder="e.g. 4"/></div>
            </template>
            <template data-template="max"><div class="form-group mr-2 mb-2">
            <label class="mr-1 text-muted">max</label>
            <input type="text" class="form-control form-control-sm" name="max_value" size="6" placeholder="e.g. 10"/></div>
            </template>
            <template data-template="regex"><div class="form-group mr-2 mb-2">
            <label class="mr-1 text-muted">regex</label>
            <input type="text" class="form-control form-control-sm" name="regex" size="18" placeholder="^\\d{{4}}$"/></div>
            </template>
            <template data-template="regex_list"><div class="form-group mr-2 mb-2">
            <label class="mr-1 text-muted">regex list</label>
            <input type="text" class="form-control form-control-sm" name="regex_list" size="30" placeholder="regex1,regex2"/></div>
            </template>
            <template data-template="quantile_ranges"><div class="w-100 mb-2">
            <table class="table table-sm table-bordered m-0" style="max-width:640px">
              <thead class="thead-light"><tr><th>Quantile</th><th>Min Value</th><th>Max Value</th></tr></thead>
              <tbody>
                <tr><td>Q1</td><td><input class="form-control form-control-sm" name="q1_min" size="8"/></td>
                    <td><input class="form-control form-control-sm" name="q1_max" size="8"/></td></tr>
                <tr><td>Median</td><td><input class="form-control form-control-sm" name="median_min" size="8"/></td>
                    <td><input class="form-control form-control-sm" name="median_max" size="8"/></td></tr>
                <tr><td>Q3</td><td><input class="form-control form-control-sm" name="q3_min" size="8"/></td>
                    <td><input class="form-control form-control-sm" name="q3_max" size="8"/></td></tr>
              </tbody>
            </table>
            </div>
            </template>
            <template data-template="column_set"><div class="form-group mr-2 mb-2">
            <label class="mr-1 text-muted">columns</label>
            <input type="text" class="form-control form-control-sm" name="column_set" size="40" placeholder="col_a,col_b,col_c"/></div>
            </template>
            <template data-template="type_list"><div class="form-group mr-2 mb-2">
            <label class="mr-1 text-muted">type list</label>
            <input type="text" class="form-control form-control-sm" name="type_list" size="30" placeholder="int,string,decimal"/></div>
            </template>
            <template data-template="inset"><div class="form-group mr-2 mb-2">
            <label class="mr-1 text-muted">set</label>
            <input type="text" class="form-control form-control-sm" name="value_set" size="30" placeholder="comma,separated,values"/></div>
            </template>
            <template data-template="value"><div class="form-group mr-2 mb-2">
            <label class="mr-1 text-muted">value</label>
            <input type="text" class="form-control form-control-sm" name="value" size="10" placeholder="e.g. 10"/></div>
            </template>
            <template data-template="mostly"><div class="form-group mr-2 mb-2">
            <label class="mr-1 text-muted">mostly</label>
            <input type="text" class="form-control form-control-sm" name="mostly" size="5" placeholder="1.0"/></div>
            </template>
            <template data-template="strict_min"><div class="form-group form-check mr-2 mb-2">
            <input type="checkbox" class="form-check-input" id="strict_min-new" name="strict_min" value="1"/>
            <label class="form-check-label text-muted" for="strict_min-new">strict_min</label></div>
            </template>
            <template data-template="strict_max"><div class="form-group form-check mr-2 mb-2">
            <input type="checkbox" class="form-check-input" id="strict_max-new" name="strict_max" value="1"/>
            <label class="form-check-label text-muted" for="strict_max-new">strict_max</label></div>
            </template>
            <template data-template="exact_match"><div class="form-group form-check mr-2 mb-2">
            <input type="checkbox" class="form-check-input" id="exact_match-new" name="exact_match" value="1"/>
            <label class="form-check-label text-muted" for="exact_match-new">exact_match</label></div>
            </template>
            <template data-template="allow_relative_error"><div class="form-group form-check mr-2 mb-2">
            <input type="checkbox" class="form-check-input" id="are-new" name="allow_relative_error" value="1"/>
            <label class="form-check-label text-muted" for="are-new">allow_relative_error</label></div>
            </template>
        </form>
        </details>
    </td>
    </tr>
    """


    def _render_section(title: str, items: List[Dict[str, Any]], column: Optional[str]) -> str:
        rows = []
        for rec in items:
            e = rec["e"]; idx = rec["idx"]
            desc = _describe_from_config(e.get("expectation_type",""), e.get("kwargs",{}) or {})
            edit_form = _row_edit_form(suite, idx, e)
            rows.append(f"""
<tr>
  <td class="text-muted">—</td>
  <td>
    <div>{desc}</div>
    <div class="editwrap">
      <details><summary class="linklike">Edit</summary>
        <div class="border rounded p-2 mt-2">{edit_form}</div>
      </details>
    </div>
  </td>
  <td class="text-muted">—</td>
  <td>
    <form method="post" action="{url_for('delete_expectation', suite=suite)}" onsubmit="return confirm('Delete this expectation?')">
      <input type="hidden" name="idx" value="{idx}"/>
      <button class="btn btn-sm btn-outline-danger" title="Delete">🗑</button>
    </form>
  </td>
</tr>""")
        rows.append(_add_row_form(column, for_column=(column is not None)))
        return f"""
<div class="card mb-10" id="{_slug(title)}">
  <div class="card-header pt-4"><h5 class="m-0">{title}</h5></div>
  <div class="card-body p-0">
    <div class="px-3 pt-3 text-right">
      <input class="form-control form-control-sm d-inline-block w-25 search" placeholder="Search"/>
    </div>
    <div class="table-responsive">
      <table class="table table-sm table-hover m-0">
        <thead class="thead-dark">
          <tr><th style="width:110px">Status</th><th>Expectation</th><th style="width:220px">Observed Value</th><th style="width:90px">Action</th></tr>
        </thead>
        <tbody>{"".join(rows)}</tbody>
      </table>
    </div>
  </div>
</div>"""

    sections = []
    if groups["_table"]:
        sections.append(_render_section("table", groups["_table"], None))
    for c in cols:
        sections.append(_render_section(c, groups[c], c))
    sections_html = "\n".join(sections)

    sidebar_items = (['<li class="list-group-item p-2"><a href="#table">table</a></li>'] if groups["_table"] else [])
    sidebar_items += [f'<li class="list-group-item p-2"><a href="#{_slug(c)}">{c}</a></li>' for c in cols]
    sidebar_html = "".join(sidebar_items) or '<li class="list-group-item p-2 text-muted">no columns</li>'

    banner = ""
    if err:
        banner = f'<div class="alert alert-danger py-2 px-3 mb-3">⚠️ {err}</div>'
    elif ok:
        banner = f'<div class="alert alert-success py-2 px-3 mb-3">✓ {ok}</div>'

    return render_template(
        "view_suite.html",
        suite=suite,
        suite_path=str(_suite_path(suite)),
        sidebar_html=sidebar_html,
        banner=banner,
        sections_html=sections_html,
        expect_types=EXPECT_TYPES
    )

@app.post("/suite/<path:suite>/delete")
def delete_expectation(suite: str):
    idx = request.form.get("idx", type=int)
    if idx is None:
        return redirect(url_for("view_suite", suite=suite, error="idx required"))
    data = _load_suite(suite)
    exps = data.get("expectations", [])
    if not (0 <= idx < len(exps)):
        return redirect(url_for("view_suite", suite=suite, error="idx out of range"))
    exps.pop(idx)
    data["expectations"] = exps
    bkp = _save_suite_post(suite, data)
    if bkp is not None:
        return redirect(url_for("view_suite", suite=suite, error=f"Gagal menyimpan. Backup disimpan di {bkp}"))
    return redirect(url_for("view_suite", suite=suite, ok="deleted"))

@app.post("/suite/<path:suite>/add")
def add_expectation(suite: str):
    global EXPECT_TYPES
    if AUTO_RELOAD_EXPECT_TYPES:
        EXPECT_TYPES = _load_expect_types()

    etype = (request.form.get("etype") or "").strip()
    conf = get_type_cfg(etype)
    if not conf:
        return redirect(url_for("view_suite", suite=suite, error=f"unsupported type: {etype}"))
    data = _load_suite(suite)
    if "expectations" not in data or not isinstance(data["expectations"], list):
        data["expectations"] = []

    kwargs: Dict[str, Any] = {}
    if conf.get("has_column"):
        _col_raw = request.form.get("column")
        col = (_col_raw or "").strip()
        if col:
            kwargs["column"] = col

    fields: List[str] = conf.get("value", []) or []
    if "min_value" in fields: kwargs["min_value"] = _num_or_none(request.form.get("min_value"))
    if "max_value" in fields: kwargs["max_value"] = _num_or_none(request.form.get("max_value"))
    if "regex" in fields:     kwargs["regex"] = request.form.get("regex") or ""
    if "regex_list" in fields: kwargs["regex_list"] = _parse_csv_strlist(request.form.get("regex_list") or "")
    if "column_set" in fields: kwargs["column_set"] = _parse_in_set(request.form.get("column_set") or "")
    if "type_list" in fields: kwargs["type_list"] = _parse_csv_strlist(request.form.get("type_list") or "")
    if "quantile_ranges" in fields:
        q1_min = _num_or_none(request.form.get("q1_min"))
        q1_max = _num_or_none(request.form.get("q1_max"))
        md_min = _num_or_none(request.form.get("median_min"))
        md_max = _num_or_none(request.form.get("median_max"))
        q3_min = _num_or_none(request.form.get("q3_min"))
        q3_max = _num_or_none(request.form.get("q3_max"))
        if None not in (q1_min, q1_max, md_min, md_max, q3_min, q3_max):
            kwargs["quantile_ranges"] = {
                "quantiles": [0.25, 0.5, 0.75],
                "value_ranges": [[q1_min, q1_max], [md_min, md_max], [q3_min, q3_max]]
            }
    if "allow_relative_error" in fields:
        kwargs["allow_relative_error"] = bool(request.form.get("allow_relative_error"))
    if "value_set" in fields: kwargs["value_set"] = _parse_in_set(request.form.get("value_set") or "")
    if "value" in fields:
        rawv = request.form.get("value")
        num = _num_or_none(rawv)
        kwargs["value"] = num if num is not None else (rawv or "")
    if "mostly" in fields:
        mv = request.form.get("mostly"); kwargs["mostly"] = float(mv) if mv not in (None, "") else 1.0
    for flag in ("strict_min","strict_max"):
        if flag in fields: kwargs[flag] = bool(request.form.get(flag))
    if "exact_match" in fields: kwargs["exact_match"] = bool(request.form.get("exact_match"))

    # Hard rule: only one table-level columns-to-match-set expectation allowed
    if etype == "expect_table_columns_to_match_set":
        data_for_check = _load_suite(suite)
        if _has_existing_type(data_for_check, etype):
            return redirect(url_for("view_suite", suite=suite, error="Hanya boleh 1 rule 'table columns must match set' per suite."))

    ok, msg = _validate_expectation_inputs(etype, kwargs)
    if not ok:
        return redirect(url_for("view_suite", suite=suite, error=msg))
    if _canonical_key(etype, kwargs) in _existing_keys(data):
        return redirect(url_for("view_suite", suite=suite, error="Expectation duplikat: rule dengan parameter sama sudah ada."))

    data["expectations"].append({"expectation_type": etype, "kwargs": kwargs, "meta": {}})
    bkp = _save_suite_post(suite, data)
    if bkp is not None:
        return redirect(url_for("view_suite", suite=suite, error=f"Gagal menyimpan. Backup disimpan di {bkp}"))
    return redirect(url_for("view_suite", suite=suite, ok="added"))

@app.post("/suite/<path:suite>/edit")
def edit_expectation(suite: str):
    try:
        idx = int(request.form.get("idx"))
    except Exception:
        return redirect(url_for("view_suite", suite=suite, error="idx invalid"))

    global EXPECT_TYPES
    if AUTO_RELOAD_EXPECT_TYPES:
        EXPECT_TYPES = _load_expect_types()

    data = _load_suite(suite)
    exps = data.get("expectations", [])
    if not (0 <= idx < len(exps)):
        return redirect(url_for("view_suite", suite=suite, error="idx out of range"))

    e = exps[idx]
    etype = (request.form.get("etype") or e.get("expectation_type","") or "").strip()
    conf = get_type_cfg(etype)
    if not conf:
        return redirect(url_for("view_suite", suite=suite, error=f"unsupported type: {etype}"))

    k = e.get("kwargs", {}) or {}
    new_kwargs: Dict[str, Any] = {}

    if conf.get("has_column"):
        col = (request.form.get("column") or k.get("column") or "").strip()
        if col:
            new_kwargs["column"] = col

    fields: List[str] = conf.get("value", []) or []
    if "min_value" in fields: new_kwargs["min_value"] = _num_or_none(request.form.get("min_value"))
    if "max_value" in fields: new_kwargs["max_value"] = _num_or_none(request.form.get("max_value"))
    if "regex" in fields:     new_kwargs["regex"] = request.form.get("regex") or k.get("regex","")
    if "regex_list" in fields:
        raw_rl = request.form.get("regex_list")
        new_kwargs["regex_list"] = _parse_csv_strlist(raw_rl) if raw_rl is not None else k.get("regex_list", [])
    if "column_set" in fields:
        raw_cs = request.form.get("column_set")
        new_kwargs["column_set"] = _parse_in_set(raw_cs) if raw_cs is not None else k.get("column_set", [])
    if "type_list" in fields:
        raw_tl = request.form.get("type_list")
        new_kwargs["type_list"] = _parse_csv_strlist(raw_tl) if raw_tl is not None else k.get("type_list", [])
    if "quantile_ranges" in fields:
        q1_min = _num_or_none(request.form.get("q1_min"))
        q1_max = _num_or_none(request.form.get("q1_max"))
        md_min = _num_or_none(request.form.get("median_min"))
        md_max = _num_or_none(request.form.get("median_max"))
        q3_min = _num_or_none(request.form.get("q3_min"))
        q3_max = _num_or_none(request.form.get("q3_max"))
        if None not in (q1_min, q1_max, md_min, md_max, q3_min, q3_max):
            new_kwargs["quantile_ranges"] = {
                "quantiles": [0.25, 0.5, 0.75],
                "value_ranges": [[q1_min, q1_max], [md_min, md_max], [q3_min, q3_max]]
            }
        else:
            # fallback to existing if user didn't fill
            if k.get("quantile_ranges") is not None:
                new_kwargs["quantile_ranges"] = k.get("quantile_ranges")
    if "allow_relative_error" in fields:
        new_kwargs["allow_relative_error"] = bool(request.form.get("allow_relative_error")) if request.form.get("allow_relative_error") is not None else k.get("allow_relative_error", False)
    if "value_set" in fields:
        raw = request.form.get("value_set")
        new_kwargs["value_set"] = _parse_in_set(raw) if raw is not None else k.get("value_set", [])
    if "value" in fields:
        rawv = request.form.get("value")
        if rawv is not None:
            num = _num_or_none(rawv)
            new_kwargs["value"] = num if num is not None else rawv
        else:
            new_kwargs["value"] = k.get("value")
    if "mostly" in fields:
        mv = request.form.get("mostly")
        new_kwargs["mostly"] = float(mv) if mv not in (None, "") else k.get("mostly", 1.0)
    for flag in ("strict_min","strict_max"):
        if flag in fields:
            new_kwargs[flag] = bool(request.form.get(flag))
    if "exact_match" in fields:
        new_kwargs["exact_match"] = bool(request.form.get("exact_match"))

    ok, msg = _validate_expectation_inputs(etype, new_kwargs)
    if not ok:
        return redirect(url_for("view_suite", suite=suite, error=msg))
    # Enforce unique rule for columns_to_match_set (one per suite)
    if etype == "expect_table_columns_to_match_set" and _has_existing_type(data, etype, skip_idx=idx):
        return redirect(url_for("view_suite", suite=suite, error="Hanya boleh 1 rule 'table columns must match set' per suite."))
    if _canonical_key(etype, new_kwargs) in _existing_keys(data, skip_idx=idx):
        return redirect(url_for("view_suite", suite=suite, error="Update ditolak: akan menjadi duplikat rule lain."))

    e["expectation_type"] = etype
    e["kwargs"] = new_kwargs
    exps[idx] = e
    data["expectations"] = exps
    bkp = _save_suite_post(suite, data)
    if bkp is not None:
        return redirect(url_for("view_suite", suite=suite, error=f"Gagal menyimpan. Backup disimpan di {bkp}"))
    return redirect(url_for("view_suite", suite=suite, ok="updated"))

# Health
@app.get("/health")
def health():
    return jsonify(status="ok", base=BASE_DISPLAY)

if __name__ == "__main__":
    port = int(os.environ.get("CDSW_APP_PORT", os.environ.get("PORT", 8080)))
    app.run(host="127.0.0.1", port=port, debug=True)
