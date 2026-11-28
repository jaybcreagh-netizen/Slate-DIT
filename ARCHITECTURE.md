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
   │ ScanWorker ──files──▶ TransferWorker    │
   │  copy starts while the card is scanned  │
   │  copy_engine: one read, one writer      │
   │  thread per drive, temp name until the  │
   │  copy is read back and matches          │
   └─────────────────────────────────────────┘
        │                               │
        ▼                               ▼
   PostProcessWorker               Report outputs
   (thumbnails, ffprobe            (PDF report, contact sheet,
    metadata via ffmpeg)            MHL manifest, CSV log)
```

Core capabilities:

- **Project-based workflow** — projects live in `~/DIT_Projects/<name>/` with state in `.dit_project/project_state.json`.
- **Verified copies** — xxHash64 (fast) or MD5; verification modes: full hash, size-only, none. A copy is read back from the drive and only gets its real name once it matches; an existing file is never overwritten, only checked.
- **Proof on every drive** — an ASC MHL history (`ascmhl/`) is written in each destination folder.
- **Crash recovery** — unfinished jobs are journaled in `slate.db` and offered again on the next launch.
- **Job queue** — sequential or N-concurrent jobs; pause/resume/cancel; per-job and aggregate progress with rolling-average speed/ETA.
- **MHL support** — verify existing media against an MHL v1.0/1.1 XML manifest; export verified transfers as MHL manifests.
- **Post-processing** — video/image thumbnails (OpenCV → ffmpeg fallback; rawpy/Pillow for stills incl. camera RAW) and ffprobe metadata.
- **Reporting** — branded PDF transfer reports, contact sheets, CSV logs (ReportLab).
- **Templates** — destination folder templates with tokens (`{date_yyyymmdd}`, `{camera_id}`, `{card_num}`, …); save/load job templates (`.dittemplate`).
- **Drive monitoring** — polls mounted volumes every 3s; prompts to add new drives as sources; cleans up lists when drives vanish.

---

## 2. Module Map

| File | Responsibility |
|---|---|
| `main.py` | Entry point; `MainWindow`: UI, menus/toolbar, project lifecycle, settings & recent projects, presets, card detection, crash-recovery prompt, sounds. |
| `config.py` | Constants (`APP_NAME`, `APP_VERSION`, `PROJECTS_BASE_DIR`) and PyInstaller-safe resource paths for bundled `ffmpeg`/`ffprobe`. |
| `copy_engine.py` | **The copy core, no Qt.** `copy_file()` copies one file to N destinations and proves each copy (see 3.3). Also `hash_file()` and `find_path_conflict()` (source/destination overlap guard). |
| `manifest.py` | Writes the ASC MHL history (`<dest folder>/ascmhl/NNNN_*.mhl`) with the `ascmhl` package. |
| `job_manager.py` | Queue orchestrator (`QObject`): queue/completed/post-process state, starts scans and workers, rolling-average speed/ETA, job journal calls, retry of failed files, crash recovery. |
| `workers.py` | `QThread`s: `ScanWorker`, `TransferWorker`, `MHLVerifyWorker` (`.mhl` files and `ascmhl` history folders), `PostProcessWorker`, `EjectWorker`, `ReportWorker`. Also `resolve_dest_roots()`. |
| `db.py` | **Job journal** `~/DIT_Projects/slate.db` (SQLite, WAL, `RLock`): one row per copy job, journaled on add/finish/cancel/remove. Unfinished rows (`Scanning`/`Queued`/`Running`) power crash recovery. No checksum cache, on purpose. |
| `keep_awake.py` | Stops the Mac sleeping while a queue runs (`caffeinate`). |
| `app_log.py` | Log file `~/DIT_Projects/logs/slate.log` (rotating), crash hooks for the main and worker threads. |
| `preset_manager.py` | **Offload Presets** (`~/DIT_Projects/presets/*.json`): list/save/load/delete. |
| `services.py` | `DriveMonitorService` (3 s volume poll) and `EjectService` (eject queue, one at a time). |
| `camera_detect.py` | Card identification (ARRI / RED / Blackmagic / Sony / Canon / DJI / Generic) on a `CameraDetectWorker`; pre-fills `source_metadata[path].camera`. |
| `ui_components.py` | Widgets and dialogs: path lists with destination-role badges, job list items, Settings, Project Manager, Metadata, MHL Verify, Offload Presets. |
| `report_manager.py` | PDF transfer report and contact sheet, legacy MHL export, CSV log (with destination roles). |
| `utils.py` | Icons, byte/ETA formatting, cached ffmpeg check, path-template tokens, job status colours. |
| `style.qss` | Dark theme. |
| `Slate.spec`, `resources/`, `ffmpeg`, `ffprobe` | **Not in git**; only the main checkout can build the app. `hook-ascmhl.py` makes packaged builds able to write manifests. |

---

## 3. Runtime Architecture

### 3.1 Threading model

```
MainWindow (GUI thread)
 ├── JobManager (QObject, GUI thread — owns state, does no blocking work)
 │     ├── ScanWorker(QThread)          walks a card and feeds a queue.Queue of files;
 │     │                                one per job, the copy starts before it ends
 │     ├── TransferWorker(QThread)      up to max_concurrent_jobs; takes files from the queue
 │     │     └── copy_engine threads    one writer thread per destination for large files
 │     ├── MHLVerifyWorker(QThread)     same slot machinery as TransferWorker
 │     ├── PostProcessWorker(QThread)   strictly serial
 │     └── ReportWorker(QThread)        signal `done` (not `finished`, which QThread owns)
 ├── CameraDetectWorker(QThread)        one per card added; kept until the thread ends
 └── EjectService → EjectWorker         one at a time
```

- `ScanWorker.scan_progress(files, bytes, card)` → queue bar total grows + status bar "Scanning A001: N files".
- `TransferWorker.progress(job_id, bytes, speed, eta)` (throttled to 100 ms, moves inside a file during copy and read-back) → `JobManager._on_worker_progress_updated` → `overall_progress_updated` → toolbar bar.
- `worker.job_finished(report)` → `JobManager.on_job_finished` → journal, sounds, post-processing, eject offer, project save.
- Pause/cancel are cooperative via `copy_engine.Control.checkpoint()` between chunks.

### 3.2 Job representation

Jobs are plain dicts end to end. Keys that only exist while Slate runs
(`file_queue`, `abort_reason`, `all_source_files`, `resolved_dests`) are stripped
by `job_manager.saveable()` before anything is saved.

```python
{"id": "Job_20261128_101500_1", "status": "Running", "job_type": "copy",
 "sources": [...], "destinations": [...],
 "dest_roots": {source: [folder on each destination, in order]},   # fixed when the job is made
 "destination_roles": {dest: "Primary" | "Secondary" | "Tertiary"},
 "checksum_method": "xxHash (Fast)", "verification_mode": "full",   # full | size | none
 "eject_on_completion": False, "author": "...", "metadata": {...},
 "retry_of": "Job_…",                                                 # only on retry jobs
 "report": {...}}                                                     # filled on finish
```

`dest_roots` is worked out once, when the job is made (`resolve_dest_roots`), so a
copy that runs past midnight stays in one dated folder, and a job that is run again
(crash recovery, retry) writes into exactly the folders it used the first time.

**Destination roles:** first destination defaults to Primary, the rest Secondary;
right-click ▸ Destination Role to change. Roles are stamped on every copy in the
report (`files[].destinations[].role`) and appear in PDF/CSV. They inform people
and reports only; every destination must still pass.

Status flow: `Scanning → Running → Completed / Completed with errors / Cancelled`,
then optionally `Post-processing → Processed`; MHL checks end `Completed`,
`Completed with issues` or `Failed`.

### 3.3 The copy core (`copy_engine.copy_file`)

1. The source is read once in 4 MiB chunks; the checksum is computed from what was read.
2. Each destination is written by its own thread (files over one chunk) under
   `<name>.slate-partial`, then `fsync`ed.
3. In `full` mode every copy is read back **from the drive** (`F_NOCACHE` on macOS) and
   its checksum compared. Only then is it renamed to its real name and given the
   source's timestamps. Anything that fails is deleted, never left under its real name.
4. A file already at the destination is never overwritten: same size → it is read
   back and checked; different → the destination is marked failed.
5. One failing drive does not stop the others. `size` mode checks byte counts only;
   `none` copies without checking.

This replaced the August line's `skip_existing` / `resume_partial` toggles: the engine
always checks what is already there and never overwrites, and half-written files
cannot be mistaken for finished ones because of the temporary name.

### 3.4 Persistence layout

```
~/DIT_Projects/
├── slate.db                  # job journal (see db.py); safe to delete, loses only crash recovery
├── logs/slate.log            # rotating log
├── presets/*.json            # Offload Presets
├── settings.json             # global settings, recent projects, transfer_options
└── <ProjectName>/
    └── .dit_project/
        ├── project_state.json   # sources, destinations, destination_roles, checksum method,
        │                        # metadata, naming preset, card counter, completed_jobs
        └── thumbnails/
```

Job history stays in `project_state.json` so it travels with the project folder.
`slate.db` holds only the journal. On project open, unfinished rows are offered:
*"Re-queue N unfinished transfer(s)?"*. Yes → each job is scanned again into its saved
`dest_roots`; finished files are checked, not copied again. No → marked `Cancelled`.
File ▸ "Requeue Interrupted Transfers…" re-opens the offer. Journal errors are logged
and never stop a copy.

---

## 4. Key Flows

### Add Job → Queue
`Add to Queue` → `JobManager.create_job_from_ui()` → overlap check → job dict with
`dest_roots` and roles → `ScanWorker` starts feeding files → the queue starts at once
(adding a job starts the queue; pressing Start again pauses it).

### Retry failed files
Right-click a job that finished with errors ▸ "Retry N Failed Files" →
`retry_failed_files()` → a new job over the same sources and `dest_roots`, with
`only_files` = the files that failed. Copies that are already good are checked, not
rewritten. A destination holding a different file still fails: Slate never overwrites.

### Start/Pause/Resume/Cancel
`start_or_pause_queue()` sets the bar total from the queued copy jobs (and keeps it
updated as scans grow it), resets speed history, starts up to `max_concurrent_jobs`
workers. Cancel stops scans and workers; half-written files are removed; queued jobs
are marked `Cancelled` (also in the journal).

### Finish → Post-process → Reports
On job finish: manifest written per destination folder; errors → error sound and the
problems dialog; else, unless deferred, `PostProcessWorker` (thumbnails + ffprobe).
Right-click a completed job → PDF report / contact sheet / legacy MHL / CSV / show manifest.

---

## 5. Known Issues & Tech Debt

**2026-11-28: the two code lines were merged.** The November line (copy_engine,
never-overwrite, ASC MHL proof, free-space check, keep-awake, async scan) is the
engine; the August line's features were rebuilt on it: presets, destination roles,
card detection, crash journal, retry of failed files, `ascmhl` folder checks, drive
and eject services, live scan status, CI. Dropped on purpose: the `Job` dataclass
(`app_models.py`), the second logger (`app_logger.py`), the checksum cache, the
`skip_existing`/`resume_partial` toggles, and moving job history into SQLite.
The August hardening table below is history; where it names `_copy_and_hash_file`
or the toggles, `copy_engine` now covers the same ground.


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
- **ASC MHL gen-2 verification** (2026-08-22, reworked 2026-11-28 to read the standard `ascmhl` folder and every generation in it): `MHLVerifyWorker` accepts an `.ascmhl` folder as the manifest — picks the latest generation file, parses tolerantly (namespaced or not; hash as child element `<xxh64>/<md5>/<hash>` or attribute; size via `<size>`), verifies against the folder's parent. Dialog gained an ".ascmhl folder" picker. **Gen-2 export intentionally deferred** until validated against real Pomfort/asc-mhl output.
- **Service extraction** (2026-08-22): drive monitoring + ejection moved out of MainWindow into `services.py` (phase 1 of decomposition).
- **Live scan feedback** (2026-08-22): `ScanWorker.scan_progress` → status bar shows "Scanning <card>: N files (X GB)" while the Add-Job scan runs.
- **CI**: `.github/workflows/ci.yml` — ruff (E9,F via `ruff.toml`) + test suites on macOS & Ubuntu, Python 3.11.
- **Tests** (as of 2026-11-28): `QT_QPA_PLATFORM=offscreen venv/bin/python -m pytest -q tests`. `tests/conftest.py` points the job journal at a temporary folder, so tests never touch `~/DIT_Projects/slate.db`. `test_faults.py` breaks copies on purpose, `test_manifest.py` checks manifests with the ASC reference tool, `test_progress.py` the queue bar, `test_merged_features.py` roles / ascmhl checks / retry / crash recovery / scan feedback, `test_db.py` the journal.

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
