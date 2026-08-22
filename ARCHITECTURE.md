# Slate — Internal Architecture Documentation

> Internal developer documentation for **Slate**, a macOS-first DIT (Digital Imaging
> Technician) desktop application for checksum-verified offloading of camera media,
> report generation, and MHL manifest verification.
>
> Built with Python 3 + PySide6 (Qt). Packaged with PyInstaller.
> See `GEMINI.md` for a higher-level project overview; this document goes deeper.

---

## 1. High-Level Overview

Slate manages the film-set media offload workflow:

```
Camera cards (sources)          Delivery drives (destinations)
        │                               │
        ▼                               ▼
   ┌─────────────────────────────────────────┐
   │ TransferWorker                          │
   │  single read pass → hash + fan-out      │
   │  write to N destinations simultaneously │
   │  then verify each copy                  │
   └─────────────────────────────────────────┘
        │                               │
        ▼                               ▼
   PostProcessWorker               Report outputs
   (thumbnails, ffprobe            (PDF report, contact sheet,
    metadata via ffmpeg)            MHL manifest, CSV log)
```

Core capabilities:

- **Project-based workflow** — projects live in `~/DIT_Projects/<name>/` with state in `.dit_project/project_state.json`.
- **Verified copies** — xxHash64 (fast) or MD5; verification modes: full hash, size-only, none.
- **Job queue** — sequential or N-concurrent jobs; pause/resume/cancel; per-job and aggregate progress with rolling-average speed/ETA.
- **MHL support** — verify existing media against an MHL v1.0/1.1 XML manifest; export verified transfers as MHL manifests.
- **Post-processing** — video/image thumbnails (OpenCV → ffmpeg fallback; rawpy/Pillow for stills incl. camera RAW) and ffprobe metadata.
- **Reporting** — branded PDF transfer reports, contact sheets, CSV logs (ReportLab).
- **Templates** — destination folder templates with tokens (`{date_yyyymmdd}`, `{camera_id}`, `{card_num}`, …); save/load job templates (`.dittemplate`).
- **Drive monitoring** — polls mounted volumes every 3s; prompts to add new drives as sources; cleans up lists when drives vanish.

---

## 2. Module Map

| File | Lines | Responsibility |
|---|---|---|
| `main.py` | ~817 | Entry point; `MainWindow`: UI construction, menus/toolbar, project lifecycle, settings & recent projects, drive monitor, sound playback, eject orchestration. |
| `config.py` | 25 | Constants (`APP_NAME`, `APP_VERSION`, `PROJECTS_BASE_DIR`) and PyInstaller-safe resource paths (`sys._MEIPASS`) for bundled `ffmpeg`/`ffprobe`. |
| `models.py` | — | ⚠️ Dead code (never imported) — **deleted 2026-08-21.** Replaced by `app_models.py` (below). |
| `app_models.py` | ~84 | **Typed engine model**: `JobStatus` enum (label-preserving: values are the exact UI/persistence strings, incl. MHL's "Completed with issues"/"Failed") + `Job` dataclass. `to_dict`/`from_dict` round-trip legacy `project_state.json`; `coerce()` accepts Job-or-dict; dict-compat shims (`__getitem__`/`get`) let older call sites read Jobs transparently. |
| `preset_manager.py` | ~35 | **Offload Presets** persistence (`~/DIT_Projects/presets/*.json`): list/save/load/delete; sanitized filenames. |
| `job_manager.py` | ~345 | Queue orchestrator (`QObject`). Owns queue/completed/post-process state, spawns workers, aggregates progress (rolling 10s speed window), routes signals to UI. |
| `workers.py` | ~469 | All background work as `QThread` subclasses: `ScanWorker`, `TransferWorker`, `MHLVerifyWorker`, `PostProcessWorker`, `EjectWorker`, `ReportWorker`. |
| `ui_components.py` | ~730 | Reusable widgets/dialogs: `ToggleSwitch`, `ModernDropdown`, `DropFrame`, `PathListWidget`/`AnimatedPathListWidget`, `PathListItem`, `JobListItem`, plus `SettingsDialog`, `ProjectManagerDialog`, `MetadataDialog`, `MHLVerifyDialog`. |
| `report_manager.py` | ~340 | PDF generation (transfer report w/ branding + thumbnails/filmstrips, contact sheet, MHL verify report), MHL manifest writer, CSV log writer. Delegates heavy work to `ReportWorker`. |
| `utils.py` | ~90 | Icon resolution (SF Symbols on macOS via `QIcon.fromTheme`, qtawesome fallback), byte/ETA formatting, ffmpeg presence check (cached), path-template token resolution, **`paths_overlap`/`find_source_dest_conflicts` overlap guards**. |
| `services.py` | ~110 | **MainWindow decompression, phase 1**: `DriveMonitorService` (owns the 3 s volume poll; emits `drives_added`/`drives_removed`/`error`) and `EjectService` (pending-eject queue + single-flight chain). No widget imports — dialogs stay in `MainWindow` slots. |
| `camera_detect.py` | ~90 | **Card auto-identification** (pure heuristics + `CameraDetectWorker` QThread): recognizes ARRI / RED / Blackmagic / Sony / Canon / DJI folder structures and reel IDs from volume/dir naming; falls back to Generic when media exists, None otherwise. Fired on source-add (`PathListWidget.path_added`), pre-fills `source_metadata[path].camera` (never overwrites manual entries). |
| `db.py` | ~180 | **SQLite persistence backbone** (`~/DIT_Projects/slate.db`, WAL mode, thread-safe via `RLock`): `jobs` table journals every queue transition (uid+project unique; payload/report JSON columns); `file_hashes` checksum cache keyed `(path, size, mtime, hash_type)` for instant re-verification. Interrupted-job queries power crash recovery. |
| `app_logger.py` | 35 | Rotating file logger (`~/Library/Logs/Slate/slate.log`, 1 MB × 3); all modules log via `get_logger()`. |
| `style.qss` | 172 | Dark-theme stylesheet incl. `qproperty-*` styling for custom `ToggleSwitch`. |
| `resources.qrc` / `resources_rc.py` | — | Compiled Qt resources (fonts, sounds). ⚠️ `resources_rc.py` is ~83 MB Git-LFS-tracked — far larger than the declared `.qrc` contents warrant; audit what got compiled in. |
| `sounds.qrc` / `sounds_rc.py` | — | Success/error sounds under `qrc:/sounds/…`. |
| `Slate.spec` | 52 | PyInstaller spec: onedir + macOS `.app` BUNDLE, bundles `style.qss`, `ffmpeg`, `ffprobe`, `resources/`; custom hook `hook-PySide6.py`; hidden imports `numpy`, `cv2`. |

### Junk at repo root (cleanup candidates)

~~8 accidental virtualenv directories (~6,365 files) were tracked in git.** Removed from
disk and index on 2026-08-21 (staged, uncommitted); `.gitignore` hardened with anchored
patterns + `pyvenv.cfg`. `requirements.txt` is now version-pinned; dead `models.py` deleted.
Run `tests/test_transfer_logic.py` (`venv/bin/python tests/test_transfer_logic.py`) for
regression coverage of the transfer engine, MHL parsing, and path-overlap guards.

---

## 3. Runtime Architecture

### 3.1 Threading model

Everything heavy runs on dedicated `QThread`s (no `QThreadPool`/`Runnable` pattern);
threads communicate **exclusively via Qt signals** back to the GUI thread:

```
MainWindow (GUI thread)
 ├── JobManager (QObject, GUI thread — owns state, does no blocking work)
 │     ├── ScanWorker(QThread)          one at a time; blocks "Add Job" while scanning
 │     ├── TransferWorker(QThread)      up to max_concurrent_jobs (settings)
 │     ├── MHLVerifyWorker(QThread)     same slot machinery as TransferWorker
 │     ├── PostProcessWorker(QThread)   strictly serial (single instance member)
 │     └── ReportWorker(QThread)        one at a time (report_manager.report_worker)
 └── EjectWorker(QThread)              owned by MainWindow, one at a time
```

Key signal chains:

- `TransferWorker.progress(job_id, bytes, speed, eta)` → `JobManager._on_worker_progress_updated`
  → rolling-average recompute → `overall_progress_updated` → toolbar progress bar.
- `worker.job_finished(report_dict)` → `JobManager.on_job_finished` → moves job dict to
  `completed_jobs`, fires post-processing, success/error sounds, optional eject prompt,
  MHL issue dialog.
- Pause/resume is cooperative: worker run-loops poll `self.is_paused` /
  `self.is_cancelled` between chunks (`time.sleep(0.5)` while paused).

### 3.2 Job representation

Jobs are typed `app_models.Job` dataclasses inside the engine (`JobManager` queues,
workers). `JobStatus` enum values double as the canonical display/persistence strings.
The **UI boundary remains dict-based**: `JobManager.get_all_jobs()` returns
`to_dict()` copies, so `main.py`/`ui_components.py` keep working unchanged;
main.py serializes completed jobs via `to_dict()` and `_normalize_queues()` lazily
coerces any raw dicts assigned from legacy `project_state.json`. Report payloads
(`job.report`) stay plain dicts (they are generated/consumed as serialized data).

```python
Job(id="Job_20260822_101500_1", status=JobStatus.RUNNING, job_type="copy",
    sources=[...], destinations=[...], resolved_dests={src: [dst, ...]},
    destination_roles={dst_root: "Primary"|"Secondary"|"Tertiary"},
    checksum_method="xxHash (Fast)", verification_mode="full",   # full | size | none
    eject_on_completion=..., skip_existing=..., resume_partial=...,
    report={...})                                                # filled on finish
```

**Destination roles:** every destination carries a role (first added defaults
Primary, rest Secondary; right-click ▸ Destination Role to change). Roles ride
through jobs into per-file report entries (`destinations[].role`) and surface in
PDF/CSV reports. Role lookup in `TransferWorker` uses longest-prefix matching
against destination roots. Copy/verification semantics remain all-dests strict —
roles currently inform operators and reports; delivery gating (complete when
Primary verifies) is the planned follow-up.

Status flow: `QUEUED → RUNNING → COMPLETED / COMPLETED_WITH_ERRORS / CANCELLED`,
then optionally `POST_PROCESSING → PROCESSED`; MHL verify uses
`COMPLETED_WITH_ISSUES` / `FAILED`.

### 3.3 The copy core (`TransferWorker._copy_and_hash_file`)

The performance-critical trick (v1.0 "simultaneous hashing"):

1. Opens **all** destination files up-front, reads source once in 4 MiB chunks.
2. Per chunk: update hasher (xxHash64/MD5) → write buffer to every open dest handle.
3. Source hash computed during the copy itself; each destination then gets a second-pass
   read-hash for full verification (`_calculate_hash`).
4. `shutil.copystat` preserves timestamps after close.
5. Verification modes: `full` (hash both sides), `size` (byte count only), `none`.

MHL verify uses the same chunked hashing with an 8 MiB chunk size and parses manifests
namespace-tolerantly (`mhl:` namespaced or bare elements).

### 3.4 Persistence layout

```
~/DIT_Projects/
├── slate.db                           # SQLite (WAL): jobs journal + checksum cache
│     jobs:        (job_uid, project_path) UNIQUE — status transitions journaled at
│                  add/run-finish/cancel/remove; payload_json holds sources/dests/
│                  resolved_dests/flags; report_json holds the full transfer report
│     file_hashes: (path, size, mtime, hash_type) → hash — populated by TransferWorker
│                  (source hashes) and both workers' _calculate_hash (cache-first reads)
├── presets/*.json                     # Offload Presets
├── settings.json                      # global settings + recent projects + transfer_options
└── <ProjectName>/
    └── .dit_project/
        ├── project_state.json         # UI session state ONLY now: sources, destinations,
        │                              # checksum method, metadata, naming preset, card counter
        │                              # (completed_jobs moved to SQLite; legacy files are
        │                              #  imported once on load, then the key is stripped)
        └── thumbnails/
```

**Crash resilience:** a hard kill leaves rows in `Queued`/`Running`; on next project open
Slate counts them (`JobManager.count_interrupted`) and offers *"Re-queue N unfinished
transfer(s)?"*. Re-queued Jobs rebuild from `payload_json` and self-resume: complete
files are skipped (`skip_existing`), partials cleaned or re-copied per `resume_partial`,
and destination verification is fast on repeat runs thanks to the checksum cache.
Declining marks them `Cancelled`. File ▸ "Requeue Interrupted Transfers…" re-opens the
offer manually. All engine DB calls are failure-tolerant — persistence problems can
never kill a running transfer.

---

## 4. Key Flows

### Add Job → Queue
`Add Job` button → `JobManager.create_job_from_ui()` → collects sources/dests/options from
UI → `ScanWorker` walks all sources (`os.walk`), computes total bytes, resolves per-file
destinations applying naming template / source-folder rule → emits params → dict job queued,
`card_counter` incremented.

### Start/Pause/Resume/Cancel
`start_or_pause_queue()` snapshots total queue size, resets speed history, starts up to
`max_concurrent_jobs` workers. Pause flips worker flags and shifts monotonic timers by the
paused duration. Cancel marks running+queued jobs `Cancelled` (cancelled running jobs are
re-queued at front and flushed to completed on next start).

### Finish → Post-process → Reports
On job finish: errors → error sound; else if not deferred → `PostProcessWorker`
(thumbnails + ffprobe metadata, results patched back into `report.files`). Right-click a
completed job → save PDF report / contact sheet / MHL manifest / CSV. `Session Report`
merges all completed copy jobs into one consolidated report.

---

## 5. Known Issues & Tech Debt

**Hardening pass 2026-08-21 — the following were found and FIXED** (uncommitted):

| Original issue | Fix |
|---|---|
| Source/dest overlap could truncate source media | `find_source_dest_conflicts` guard in `create_job_from_ui` (job_manager.py) blocks the job with a dialog |
| No fsync before declaring "Verified" | `flush()` + `os.fsync()` on every destination handle before close (workers.py `_copy_and_hash_file`) |
| `skip_existing` collected but ignored | Implemented: complete destinations skipped; partially-present files re-copied only where missing/incomplete |
| `resume_partial` collected but ignored | Implemented: `True` → stale mismatched dest files removed and re-copied; `False` → conflict error, file untouched |
| `eject_on_completion` never triggered | `TransferWorker` now emits `ejectable_sources_on_success` (mount-point sources, clean jobs only) |
| Cancel mid-file logged as per-file Error | Dedicated `TransferCancelled` exception; partials cleaned; no phantom errors |
| Cancelled jobs duplicated in `completed_jobs`/session reports | Queue reinsertion removed + identity dedupe on flush (job_manager.py) |
| MHL verify false-pass (hardcoded namespace, 0-file "success") | Namespace-agnostic parser; empty manifests raise → job `Failed` loudly |
| Absolute paths in MHL verified wrong tree | Absolute paths used as-is + `warnings` entry in report |
| "Completed with errors" showed green success icon | Status-icon lookup reordered (most-specific status first) |
| Multi-drive eject silently skipped | Pending-eject queue; drives ejected sequentially |
| Shoot-Day `QInputDialog` on worker thread | Prompt moved to GUI thread before report worker starts |
| `eval()` on ffprobe fps | `fractions.Fraction` parsing |
| `ReportWorker.finished` shadowed `QThread.finished` | Renamed to `done` |
| Per-chunk progress signal storm | Throttled to ≥100 ms with final 100% emit |
| QSS loaded from CWD | Loads via `config.get_resource_path` |
| Context-menu signal connected on every list update | Connected once in `_setup_ui` |
| Double quit confirmation | `cancel_queue(force=True)` from closeEvent |
| Errored queue completion showed green bar | Exact-match `"queue completed"` |
| Drive/source prefix-match bugs (`/A` vs `/AB`) | Separator-boundary + longest-match logic (workers.py, main.py) |
| Option toggles reset every launch | Persisted in `settings.json` (`transfer_options`) |
| `print()` diagnostics | `app_logger` rotating file log; all modules migrated |
| PDF filmstrip spawned ffprobe/ffmpeg checks per file | `check_command` cached; module-level `is_video_file()` used |
| MHL writer omitted XML namespace | Writes `xmlns="http://www.movielabs.com/ASC/MHL/v1.0"` |
| Post-processing competed with transfers by default | `defer_post_process` now defaults `True` |
| Dead `models.py`, junk venv dirs, unpinned deps | Deleted / removed / pinned |

**Remaining / accepted risks:**

1. **macOS icon rendering**: `get_icon` uses `QIcon.fromTheme(SF-symbol-name)` on darwin — nonstandard; verify icons actually render on a real deployment, else route macOS through qtawesome too.
2. **MHL interop validation**: gen-1 writer uses the ASC v1.0 namespace and the gen-2 *reader* was tested against synthetic shapes only — validate both against real-world manifests (Silverstack / ShotPut Pro / YoYotta / asc-mhl CLI) before trusting in production.
3. **~83 MB `resources_rc.py`** in LFS — contents unaudited; regenerate from `resources.qrc` when convenient.
4. **Windows paths** (PowerShell eject, `os.startfile`) exist but are untested; CI covers ubuntu/macos only.
5. `resources_rc.py` must be materialized (`git lfs pull`) before the app can run from a fresh clone.

**Pre-release checklist (industry distribution):**
- [ ] macOS codesign + notarize (`codesign --deep --force --options runtime`, then notarytool); unsigned apps are Gatekeeper-blocked
- [ ] Validate MHL interop against real vendor manifests (see risk 2)
- [ ] GUI walkthrough: presets, roles, resume prompt, retry, .ascmhl verify
- [ ] Regenerate `resources_rc.py` from `resources.qrc`; audit the 83 MB payload
- [ ] Decide version bump (`config.APP_VERSION` still says "1.0.1 (Shippable)")
- [ ] Windows smoke test if multi-platform is a goal

**Added 2026-08-22 (overhaul waves):**
- **Offload Presets**: save/apply/delete full transfer setups (`preset_manager.py`, toolbar + File menu, `OffloadPresetDialog`). Presets store destinations, checksum, all four toggles, and the naming preset.
- **Typed Job model adopted engine-wide** (`app_models.py`): enum statuses replace string matching; legacy JSON stays loadable; UI boundary unchanged.
- **SQLite backbone + crash-resilient queue** (`db.py`): every job transition journaled atomically; completed-job history moved out of `project_state.json` (legacy import-once); startup resume prompt for interrupted transfers; `(path,size,mtime)`-keyed checksum cache makes re-verification near-instant. *Cache trust model: a cache hit implies identical path+size+mtime — standard for offload tools; delete `slate.db` to force full re-reads.*
- **Destination roles** (2026-08-22): Primary/Secondary/Tertiary badges on destination cards, context-menu switching, persisted in project state/presets/templates, stamped into reports and PDF/CSV columns.
- **Per-file retry** (2026-08-22): right-click a completed job with failures ▸ "Retry N Failed Files" — rebuilds a minimal follow-up job containing only failed sources (`JobManager.retry_failed_files`); skip_existing keeps good copies untouched.
- **Card auto-detection** (2026-08-22): adding a source triggers `camera_detect.detect_card` on a worker thread; identified system/reel/clip-count shows in the status bar and pre-fills source metadata for reports and naming tokens.
- **ASC MHL gen-2 verification** (2026-08-22): `MHLVerifyWorker` accepts an `.ascmhl` folder as the manifest — picks the latest generation file, parses tolerantly (namespaced or not; hash as child element `<xxh64>/<md5>/<hash>` or attribute; size via `<size>`), verifies against the folder's parent. Dialog gained an ".ascmhl folder" picker. **Gen-2 export intentionally deferred** until validated against real Pomfort/asc-mhl output.
- **Service extraction** (2026-08-22): drive monitoring + ejection moved out of MainWindow into `services.py` (phase 1 of decomposition).
- **Live scan feedback** (2026-08-22): `ScanWorker.scan_progress` → status bar shows "Scanning <card>: N files (X GB)" while the Add-Job scan runs.
- **CI**: `.github/workflows/ci.yml` — ruff (E9,F via `ruff.toml`) + test suites on macOS & Ubuntu, Python 3.11.
- **Tests**: `tests/test_transfer_logic.py` (12 checks), `tests/test_job_manager_flow.py` (JobManager integration incl. crash→requeue→complete simulation, DB-row assertions), `tests/test_db.py` (schema, journal lifecycle, import dedupe, hash-cache keys). Run with `venv/bin/python tests/<file>`.

---

## 6. Build & Run

```bash
python3 -m venv venv && source venv/bin/activate
pip install -r requirements.txt
python main.py                     # dev run (macOS: loads SF Symbols font from resources)

# Package (macOS .app):
pyinstaller Slate.spec
```

Bundled binaries `./ffmpeg` and `./ffprobe` must exist at repo root for dev-run
post-processing (resolved via `config.get_resource_path` → `sys._MEIPASS` under PyInstaller).
