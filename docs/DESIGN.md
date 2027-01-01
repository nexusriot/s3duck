# S3 Duck — Design and technical notes

The [README](../README.md) says what S3 Duck does and how to run it, and
[CONFIGURE.md](CONFIGURE.md) how to set it up. This
document holds the rest: how each feature behaves at the edges, how the code is
laid out, how it is tested and built, and what the app writes to disk.

- [Feature behaviour](#feature-behaviour)
- [Project architecture](#project-architecture)
- [Testing](#testing)
- [Continuous integration](#continuous-integration)
- [Requirements](#requirements)
- [Building](#building)

## Feature behaviour

The full feature list, with the details and the reasons behind them.

- **Multi-profile management** — create, edit, copy, and delete named connection profiles; credentials are encrypted at rest using Fernet symmetric encryption. Each row shows its endpoint, region and pinned bucket, with colour-coded `[read-only]` / `[TLS unverified]` badges beside the name, and the list is keyboard-driven (`Enter` opens, `F2` edits, `Del` removes, `Ctrl+Up` / `Ctrl+Down` reorder). Connecting runs off the UI thread behind a cancellable dialog, so an unreachable endpoint no longer freezes the launcher. A row whose last connect failed carries an `[unreachable]` badge, and its tooltip says when each profile last connected from this machine and what went wrong; a filter box appears once the list outgrows a screen, the context menu can **Sort by last used**, and a profile cannot be saved under a name another one already has
- **Check profile** (launcher context menu) — proves a profile works before you open it. With no bucket set it lists buckets and with a read-only profile it lists the bucket; otherwise it writes a temporary, randomly named empty object to the bucket root and deletes it again, so it needs write and delete permission and leaves a delete marker behind on a versioned bucket
- **Profile export / import** — move profiles between machines as a bundle whose credentials are encrypted with a passphrase you choose (never written in the clear)
- **Read-only profiles** — mark a profile read-only to block every write and delete; the toolbar and context menus hide mutating actions, the title bar shows `[read-only]`, and the data layer refuses writes as a backstop
- **Temporary credentials** — session-token support for STS / SSO / assumed-role / MFA keys, with one-click import of any profile from `~/.aws/credentials`
- **Credential expiry** — a temporary key's lifetime is stored with the profile, badged in the launcher (`[expires in 12m]` / `[expired]`), counted down in the status bar, and checked before a transfer starts instead of failing half way through it
- **Credential refresh** (Tools → Refresh credentials, or the launcher's context menu) — mints a new session from the profile's `credential_process` (the AWS SDKs' own SSO / assume-role mechanism) or by re-reading the `~/.aws` profile it was imported from, without reconnecting or losing the current listing. A profile whose keys have lapsed is refreshed automatically when you open it
- **Automatic renewal** — keys that can be renewed (a `credential_process`, temporary `~/.aws` keys, an assumed role) are renewed ahead of expiry, or once for all threads when the service answers that they expired, and the refused request is signed again. Running jobs carry on, down to the next part of a multipart upload. A presigned link still dies with the session that signed it
- **Assume role and MFA** — a profile can name a role ARN (with external ID, session name and duration) and an MFA device; the session is started on top of the profile's own keys, and only those are ever stored. A one-time code is asked for in the window, and a running job waits up to 15 minutes for it; `s3duck-cli` asks on a terminal and refuses without one
- **CloudFront invalidation** — a profile that names a distribution has the paths its jobs, edits and CLI runs changed cleared from the cache, coalesced and folded into at most 10 paths; a failure is logged and never fails the job. By hand too (Tools → Invalidate CDN cache…)
- **Access points and S3 Express** — an access point ARN or alias, or a directory bucket name, works wherever a bucket name does on AWS: the profile, Go to location, `s3://` links and the CLI. What such a location cannot do is refused with the reason. An access point does not say which bucket it fronts, so a move or a sync through one is refused where the keys overlap
- **Credential storage** (launcher context menu → Credential storage…) — the key that protects saved credentials can live in the settings file (the default, and the historical behaviour), in the OS secret store via `keyring`, or sealed under a passphrase you enter once per launch; switching re-homes the same key so stored profiles stay readable
- **Icons that survive a minimal Qt** — the toolbar prefers your desktop icon theme, but falls back to bundled art whenever the theme has no entry *or* paints nothing visible; each bundled SVG has a PNG twin, so icons still appear on a Qt build without the SVG plugin (Debian/Mint's `python3-pyqt6` ships none). Run `python3 tools/icon_report.py` to see what your desktop resolves
- **Per-profile accent colour** — mark a profile with a colour; the launcher row and the open window both carry it, so prod is distinguishable from dev at a glance
- **Public base URL** — point a profile at the CloudFront distribution or custom domain in front of its bucket, and every public link and properties URL is shown against that instead of the raw endpoint. Presigned links deliberately keep the real endpoint, because their signature covers the host
- **Requester-pays buckets** — a per-profile toggle that adds `RequestPayer=requester` to every request that accepts one, without which such a bucket refuses every read
- **Diagnostics** (Tools → Diagnostics…) — Qt plugin availability, how every icon resolves, library versions and the active transfer settings, in one copyable report
- **Report a problem** (Tools → Report a problem…) — that report plus the last failure's request id and the tail of the session log, ready to copy or save. The log is also written to `~/.config/s3duck/s3duck.log` (rotated at 2 MB, switchable off in Transfer settings), because the log view is capped and dies with the window
- **Log view** — every operation is logged with a timestamp in the pane below the listing; its context menu clears it or saves what is on screen to a file
- **Open a location from anywhere** — `s3duck s3://bucket/prefix/` from a terminal, or an `s3://` link from a browser or file manager; an already-running window takes it as a new tab, while a bare launch still opens its own window. `s3duck -p NAME s3://bucket/prefix/` (or `--profile=NAME`) opens it with that profile in a new instance — it is never handed to a running window, which would open it under its own profile — and a name that matches no profile is refused with a message rather than falling back to another one. `s3duck --help` prints the usage
- **Quick open** (`Ctrl+P`) — type-to-jump across buckets and bookmarks, using the command palette's matcher
- **Sync to another profile** — compare this prefix against one in a different account or provider, review the dry-run plan, then run it; the bytes stream through this machine because no server-side copy can span two credentials
- **Command palette** (`Ctrl+K`) — type-to-run index of every toolbar and menu action, built from the live actions so it cannot drift (context-menu entries are built on demand when the menu opens, so they are not in it)
- **Copy to another profile** — stream objects (or whole prefixes) into a different account or provider; a server-side copy cannot use two sets of credentials, so the bytes travel through this machine. Ticking "Delete the originals once every copy succeeds (move)" makes it a **cross-profile move**: the deletes wait for every copy, so a failure leaves both copies of some objects, never neither
- **Bucket browser** — list, create, and delete buckets; recursive delete runs through the transfer queue (progress + cancel, UI stays responsive)
- **Empty bucket** — delete every object, version, delete marker and in-flight upload while keeping the bucket, queued with progress and cancel
- **Incomplete uploads** — find and abort in-flight multipart uploads that are invisible to normal listings but keep their parts billed; shows how much space they waste and can abort everything older than N days. Each upload is marked *resumable here* (a paused, failed or running transfer of this app holds its resume record, and aborting it throws that progress away) or *orphaned* (nothing here can ever finish it); **Abort orphaned** clears the latter in one go, leaving uploads from the last 24 hours alone while transfers are running. **Auto-clean rule…** adds a whole-bucket lifecycle rule (`s3duck-abort-incomplete-uploads`) so S3 aborts them by itself after N days, keeping the bucket's other rules; the dialog says when such a rule already exists
- **Object browser** — navigate prefixes as a virtual folder tree with sorting by name, size, and modified date; optional Storage-class and ETag columns via the header context menu (both come free with the listing). Revisited folders use a session cache bounded to 32 folders and 50,000 entries; cached views are labelled, and F5 / Ctrl+R fetches current data. Transfers, edits and profile changes invalidate the cache; changes made by other clients appear after Refresh
- **Thumbnail view** (Tools → Thumbnail view) — the listing as a grid of image thumbnails, fetched in the background for PNG/JPEG/GIF/BMP/WebP objects up to 8 MB (at most 300 per folder) and cached for the session; it shares the list's selection, so every menu, key and transfer works the same in either view, and the choice is remembered
- **Upload** — single/multiple files via dialog or drag-and-drop from the OS file manager; whole directory trees via "Upload folder" (`Ctrl+Shift+U`) or drag-and-drop
- **Download** — single files or entire folder prefixes, recreating the directory tree locally
- **Download as ZIP** — stream a selection (files and whole folders) into one temporary archive beside the destination, then replace the destination only after the ZIP closes successfully. Cancellation or failure preserves an existing archive and removes the temporary file
- **Drag out** — drag objects from the list onto a file manager; the selection is downloaded to a temp folder first, with progress and a size warning. Staged payloads are removed when the app exits, and a crashed run's leftovers are reclaimed on the next start
- **Resumable uploads** — a large upload is sent part by part with its upload id recorded, so an interrupted transfer resumes instead of restarting; a cancelled one deliberately leaves the parts on the server (clean them up from Incomplete uploads). Changes detected in the local source during transfer refuse completion, abort the mixed parts where possible, and discard the resume record
- **Resumable downloads** — large files download as parallel ranges into a `.s3duckpart` file with a progress sidecar, so an interrupted transfer picks up where it stopped instead of restarting (a changed ETag discards the stale partial). This applies to every download route — a single file, a whole folder, a sync, a drag-out — because they all go through one per-object path rather than each deciding for itself
- **Upload rules by destination** — `archive/* -> class=GLACIER, tag:team=infra`: a small app-wide table (one set of rules shared by every profile, edited in Transfer settings) that decides the storage class and tags from the key an upload is heading for, so a storage policy is applied rather than remembered
- **Content-Type detection** — every upload is stamped with a type derived from the file extension, so a public link renders in a browser instead of downloading as `binary/octet-stream`; the table is overridable per extension, and the object context menu's "Fix Content-Type from extension" re-stamps objects that were uploaded before (or by something else)
- **Additional checksums** — upload with CRC32/SHA1/SHA256, plus CRC32C and CRC64NVME (AWS's own current default) where `awscrt` is installed. Every CRC is requested as a whole-object checksum, so multipart objects stay verifiable unlike a multipart ETag — where the installed boto3 is old enough not to know `ChecksumType`, the upload drops to a per-part composite rather than failing. The list is built from what this machine can *recompute*, not from what S3 accepts: an algorithm we could send but not reproduce would make every verified download a verification that never happened, so the two halves appear and disappear together (Tools → Diagnostics…, which names the ones available here)
- **Checksum verification** — optionally compare each downloaded file against the object's stored digest and fail the transfer on a mismatch, for every file of a whole-folder download as much as for a single object. A multipart object is settled by asking the service for its real part boundaries (`GetObjectAttributes`) and rebuilding the composite digest from them, so "multipart, not comparable" is now the exception rather than the rule; where a backend does not implement that call, verification still degrades to reporting the object as not comparable rather than failing it (the end-to-end suite calls it against MinIO and prints how many parts came back, but passes either way)
- **Parallel transfers** — configurable number of files moving at once *and* multipart connections within each file; applies to uploads, downloads (including whole prefixes) and sync
- **Jobs side by side** — the queue runs up to *Jobs run at once* (Transfer settings, default 2, at most 8) jobs together, so a quick rename no longer waits behind a 50 GB upload. Each job declares the key prefixes and local paths it reads and writes (`core/job_footprint.py`), and two jobs overlap only when neither writes what the other touches; a job that would see another's effects keeps its queue order exactly as before. A job the planner cannot describe — a cross-profile copy, an unfamiliar row shape — runs alone. The status bar sums every running job into one bar. A waiting row says **why** it waits — the job it shares a prefix or local path with ("waits for “Upload 3 item(s)” — both touch bkt/logs/"), a job that must run alone, or a full set of slots — and its right-click menu reorders the queue: **Run next**, Move up, Move down, Move to end. Order decides which of two conflicting jobs goes first and who gets the next free slot, and a restored queue comes back in the order you left it
- **Transfer settings** — jobs run at once, files in flight, connections per file, bandwidth limit, storing modification times in metadata, folder objects for empty folders only, keeping per-object encryption on copy (per profile), side-by-side folder walks, throttle-aware pacing, multipart part size and threshold, resumable uploads, automatic retry of transient failures, the per-listing entry limit, the session log file, Content-Type detection with its override table, the upload rules by destination, download verification, completion notifications, plus the storage class, checksum and server-side encryption (SSE-S3 / SSE-KMS) applied to uploads — all persisted across sessions and shared by every profile
- **Overwrite protection** — uploads (dialog, folder upload, drag-in and the dual pane's `F5`), downloads (single files *and* whole folders), copies, moves, renames and pastes all detect existing destinations and offer Skip / Overwrite / Cancel. For uploads the answer is then *enforced by the service*: unless you chose Overwrite, every write carries an `If-None-Match` precondition, so an object that appears after the check — the gap a check-then-write always leaves — is refused and reported as skipped instead of being replaced. A backend without conditional writes — or an installed boto3 too old to send the header, which is what a distribution package often pins — degrades to the old check-then-write and says so in the log. The answer travels with the job, so a retry — an automatic one included — and a re-run from history keep it instead of overwriting on the second attempt
- **Sync with a local folder** (`Ctrl+E`) — compare a directory against a prefix in either direction, review a dry-run plan (upload / download / delete / skip with a reason per file), then run it through the queue; supports exclude globs (`*.tmp`, `node_modules/`; quote a name with spaces, `"My Documents/"`, and brackets without a wildcard are taken literally) and optionally deleting extras at the destination
- **Symlinked folders** are not entered by a sync, a two-way sync or a watch, and what the bucket holds under their name is neither deleted nor overwritten: the scan names them (`LocalTree.linked`) and the planners in `core/sync_plan.py` and `core/two_way.py` keep those paths out of every plan, so a folder that was not looked at cannot pass for one that is gone. They are listed in the preview, the log or on stderr
- **Two-way sync** ("Both ways" in the Sync dialog) — copies what changed on either side to the other and propagates deletions, using a small state file per folder/prefix pair (`~/.config/s3duck/two_way/`) written after successful runs, so "missing here" can be told apart as "new there" or "deleted here". A file changed on both sides — or changed on one and deleted on the other — is a **conflict**: listed, never overwritten, and resolved per file with Keep local / Keep bucket. The first run never deletes anything; a file on both sides with no history is settled by its MD5 where the ETag allows it, and is a conflict otherwise. Failed, cancelled, paused or rejected runs keep the previous history, and excluded or unplanned paths are not marked synchronized
- **Transfer queue** — queued jobs with per-row progress, cancel, and retry for failed or cancelled entries; "Retry failed" re-queues every failure at once, and a job the service itself asked us to repeat (throttling, 5xx, a dropped connection) is retried once automatically. A retry runs in the bucket and profile the job was made in, not whichever one is open by then. **Pause / resume** (`⏸` / `▶` per row, or Pause all / Resume all) parks a job without losing what it did: the rows the worker finished are dropped from the resumed job, and the file in flight picks up from its resume record (multipart upload parts or a `.s3duckpart`)
- **The queue survives a restart** — every unfinished job (queued, running or paused) is written down as it changes, so closing the window or a crash loses nothing — the rows a running job has finished are written down every couple of seconds as well, so after a crash a restored 10 000-file upload continues where it was rather than at file one; the next launch of the same profile offers the last session's work in a bar above the queue (Restore / Discard), never restarting it unasked. The saved jobs stay saved until you answer the bar, whatever this session queues meanwhile. A job queued against a connection that has since changed (endpoint, region, or the access key of a profile with fixed keys — a credential_process or `~/.aws` profile keeps its jobs across new session keys) is not offered; a job queued under an SSE-C key comes back paused and resumes only once the same key is set again; and a profile switch keeps its paused jobs with the profile they belong to (one too large to save stays in the queue instead)
- **Saved sync jobs** (Save as job… in the Sync dialog, Tools → Saved sync jobs…) — the folder, prefix, direction, excludes and delete setting of a previewed sync under a name, per profile (`core/sync_jobs.py`). The window reopens one as a fresh preview, whichever bucket is open; `s3duck-cli run NAME` runs it with the code `sync` uses, two-way jobs included, sharing the window's state files. A stored job that is not fully readable is left out rather than completed by guesswork, since it may delete files with nobody watching
- **Transfer history** — a persisted log of past jobs (when, what, bytes, outcome) with one-click re-run for small jobs, from the queue panel. A re-run goes to the bucket the job ran in and is refused under another profile; a sync is never replayed, because its plan was worked out from both sides as they were then — open Sync again for a fresh comparison
- **Versions and deleted objects** (Tools → Versions and deleted objects…) — a window of its own over a prefix, one level at a time or with subfolders, showing every old version and delete marker; a multi-selection can be downloaded, restored (undeleting included) or permanently deleted. Separate from the listing on purpose: every listing action means the *current* object. A purge names a version ID in every request, re-checks a "null" version first in case it was replaced since, needs the word DELETE typed, and is never kept across a restart or replayed from history
- **Bulk metadata** (Tools → Edit selection) — set or remove Cache-Control, Content-Disposition, Content-Encoding, Content-Language, Expires, Content-Type and user metadata across files and folders. Each object is rewritten from its own HEAD, so what the edit does not name stays, and one that is already as asked is not rewritten; archived objects are skipped and counted. As with the single-object editor, a rewrite does not carry the object's ACL or Object Lock settings
- **Bulk ACL, legal hold and retention** (Tools → Edit selection) — the selection is counted before you confirm. A public ACL needs a tick, COMPLIANCE has to be typed because nobody can undo it, and governance is bypassed only when ticked. A refusal that would hit every object ends the job; one about a single key is listed at the end
- **Filtered uploads and downloads** (Tools → Upload folder with filter…, Tools → Download with filter…) — ordered `+ pattern` / `- pattern` rules where the last match wins, plus size and age limits. The filter is applied before the job is queued, so pausing, restarting or running it again cannot forget it
- **Batch job offer** — tagging, restoring or re-classing more than about 50,000 objects on AWS offers S3 Batch Operations with the form filled in. It saves time, not money, and the offer says so; counting stops at the threshold, and a smaller folder's listing is handed to the ordinary job
- **Bandwidth limit** — optional ceiling on total transfer throughput, shared across every parallel file and chunk. A **schedule** of windows of the day (`09:00-18:00 = 500`, `22:00-06:00 = 0`) replaces it inside each window; the window checks the clock every half minute and the change reaches transfers already running
- **Requests and their cost** — every job shows the requests it sent (LIST, PUT/COPY/POST, GET/HEAD, DELETE) in its queue row and in the history, with an estimate at list prices on an AWS endpoint; the sync preview says roughly how many a plan will send before it runs, and a session total is broken down by operation (Tools → Requests this session…). Jobs running side by side are counted apart although they share one client (`core/request_meter.py`)
- **Sync by content** — the Sync dialog's *Compare contents (checksum)* settles same-size files on their ETag instead of the clocks. Without it, a file that only looks newer because the last sync wrote it is still checked against the ETag before it is sent again, so switching the direction of a sync transfers nothing that has not changed. An SSE-KMS or SSE-C object, or a multipart one of unknown part size, cannot be compared and is transferred
- **Share links for a selection** (context menu → Share link… on a multi-selection, or Tools → Share links for selection…) — one presigned download link per selected file with a common expiry, copied to the clipboard one per line or saved as CSV (`key, url, expires_utc`); signing is local and costs no requests
- **Completion notifications** — a desktop notification when the queue drains while the window is in the background (toggle in Transfer settings)
- **Delete** — objects and folder prefixes (recursive, batched 1000 keys per call, and cancellable inside the walk rather than only between selected rows); confirmation shows the scanned object count and total size; recursive bucket delete also purges noncurrent versions, delete markers and in-flight uploads
- **Undo delete** (`Ctrl+Z`) — on a versioning-enabled bucket a delete only writes a delete marker, so the last delete can be rolled back by removing the markers *that delete* wrote — anything deleted from the same folder earlier stays deleted. A delete made while versioning was suspended removed the object outright and is reported as not restorable
- **Clipboard** (`Ctrl+C` / `Ctrl+X` / `Ctrl+V`) — copy or cut a selection and paste it into any folder or bucket; copying also puts the `s3://` URIs on the system clipboard for use elsewhere
- **Copy / Move** — server-side copy or move of a multi-selection, within a bucket or **across buckets**; when the destination lives in another region or account (where a server-side copy is impossible) the object is streamed through instead of failing. Copies, moves, renames and pastes keep each object in its **own storage class** — a plain `CopyObject` carries none and S3 would create the new object as STANDARD, re-tiering an IA or Glacier-IR object nobody asked to re-tier. The class comes from the listing, which already knows it, so nothing is spent discovering it; routes without a listing — an object picked in the other pane, a pane comparison, a job replayed from an older history entry — ask `HeadObject` for the class. Multipart copies also fetch a fresh HEAD to pin the source revision and size. It holds on all three routes — the single copy, the multipart rebuild past 5 GiB, and the cross-region stream — and metadata, content type and cache headers ride along as they always did. A backend that names a class in its own listing and then refuses it on a copy (`InvalidStorageClass`, `NotImplemented`) gets the plain copy it used to get, and the log says the class was not preserved: the tier is worth one request, never the copy itself. A source that is archived in GLACIER or DEEP_ARCHIVE and **not restored** cannot be copied at all: the service refuses to read it, and the failure now says so and points at Restore from Glacier instead of reporting `InvalidObjectState`. Folder moves delete only the exact keys that were copied, so new objects arriving in the source during the move are kept
- **Objects over 5 GiB** — S3 refuses a `CopyObject` whose source is larger than that, which used to be a hard failure for every copy onto itself: rename, bulk rename, paste, change storage class, edit metadata and "Fix Content-Type". Such an object is now rebuilt at the destination from `UploadPartCopy` ranges, which the service still performs itself — not the streaming fallback, and no part of it travels through this machine. Where the listing already knows the size, the doomed single copy is skipped. A fresh HEAD supplies the size and version ID or ETag used by every part; a changed unversioned source fails the copy and aborts its multipart upload rather than assembling mixed revisions
- **Rename** — in-place rename of a file or folder (server-side copy + delete), on the context menu or `F2`
- **Bulk rename** (`Shift+F2`) — rename a whole selection by find-and-replace (optionally regex, with backreferences) or a `{name}/{ext}/{n}` numbering template, with a live preview and duplicate/invalid-name checks. A plan in which a new name is another selected item's current name (renumbering 1,2,3 to 2,3,4, or a swap) is refused: a rename is copy-then-delete, so it would overwrite objects before moving them — rename via temporary names instead
- **Create folder** — creates an S3 prefix placeholder
- **Preview / open** — double-click a file to preview images, text, **PDFs** and syntax-highlighted code in-app, with a **hex dump** for binaries; anything can still be opened with the OS default application
- **Table preview** — a CSV, TSV or JSON Lines object opens as a table: click a column to sort (again to reverse, a third time for the file's own order), type under it to filter, `Ctrl+C` copies the selected cells. A filter is text to look for, or `>10`, `<=2026-01-31`, `=exact`, `!=this`, and `=` alone for empty; filters on several columns all have to match. Numbers sort by value, a CSV's separator (comma, semicolon, tab or bar) is recognised, and every cell is shown as it is written in the file, so an ID keeps its leading zeros. Like the text preview it reads the first 1 MB; for a larger object it says so, leaves out the record that was cut, and sorting and filters cover only the rows read — S3 Select queries the whole object. "Show as text" switches to the raw text, and editing happens there (`core/table.py`, `ui/widgets/data_table.py`)
- **Browse archives** — double-clicking a ZIP (also `.jar`, `.war`, `.apk`, `.whl`, `.cbz` and similar) lists what is in it: walk its folders, find a file by name, preview one, or extract a selection or everything. Only the parts needed are read, as byte ranges: the table of contents from the end of the object, then the bytes of the files asked for, neighbouring small ones together. Every read is pinned to the version that was opened, each file is checked against its checksum and appears under its own name only when complete. Files that cannot be taken out are named with the reason: encrypted ones, unusual packing methods, symbolic links, and names that would land outside the chosen folder. Extraction runs in the archive's own window, not in the transfer queue, and cannot be resumed (`core/archive.py`, `s3/archive.py`, `ui/dialogs/archive.py`)
- **Audio and video preview** — common audio and video formats play in the preview with play/pause and a seek bar. The player streams from a presigned link instead of downloading first, so only what is watched is transferred and seeking is a ranged GET (needs QtMultimedia; `python3-pyqt6.qtmultimedia` on Debian)
- **S3 Select** ("Query with S3 Select…" on a CSV, TSV or JSON object, or the preview's Query button) — run SQL where the object is stored and get back only the matching rows, capped at 1 MiB; a backend without S3 Select says so
- **Edit in an external app** ("Edit in external app" on a file) — the object is downloaded and opened in its default application, and every save there is uploaded automatically with an `If-Match` on the ETag it was opened at. A save refused because someone else changed the object offers Overwrite, Save as a copy (beside it, named `… (conflict <time>)`) or Not now; changes not yet sent when the window closes or the profile switches are offered for upload first. Watching ends from the Tools menu (Tools → Stop external edits). Objects up to 100 MiB; a read-only profile opens a local copy only
- **Edit in place** — a text object that arrived whole can be edited in the preview and written back with an `If-Match` precondition, so a concurrent save is refused rather than silently overwritten (backends without conditional writes — and an installed boto3 too old to send `If-Match` on a PUT — fall back to an ETag check). The save keeps the object's Content-Type, Cache-Control and other headers, user metadata, storage class, encryption and tags. Text the editor cannot hand back byte-for-byte — CR or CRLF line endings, a byte-order mark, non-breaking spaces — is shown read-only, since saving would rewrite them throughout the file
- **Recursive search** — search a whole bucket/prefix by key substring or regular expression (`Ctrl+Shift+F` or "Search here…"), filtered by size range, extension and modified date, **tags** (`team=infra, archived`) and **Content-Type** (`image/`, `text/csv`), with jump-to-location on any result. Tags and type are not in a listing, so they cost a request per candidate the other filters leave, and a search stops after 2 000 such lookups and says so
- **Act on search results** — select any number of matches and download, delete, tag, re-type, restore or change the storage class of all of them through the transfer queue, or copy their keys and `s3://` URIs
- **Saved searches** — name a query with its filters and re-run it from a drop-down; stored per profile, so a recurring cleanup is one click rather than a re-typed form
- **Object versioning** — enable/suspend bucket versioning from the UI; list every version and delete marker of an object, download a specific version, promote an older version to current, or delete individual versions
- **Restore to a point in time** (Tools → Restore to a point in time…, or on a folder) — pick a moment, preview the plan, and every key under the prefix is put back as it was then: a changed or deleted object gets its old version copied back on top, an object that did not exist yet gets a delete marker. Nothing is destroyed, so the restore itself can be rolled back the same way
- **Diff two versions** — select any two versions of a text object and see a coloured unified diff of what changed, which is the question a version list is usually opened with
- **Storage class** — view an object's storage class and change it (Standard, IA, Intelligent-Tiering, Glacier, Deep Archive, …); works on a multi-selection or whole folders and runs through the transfer queue
- **Glacier restore** — initiate a restore of archived objects (single, multi-select, or whole prefixes) with a chosen retrieval tier and retention window, queued like other transfers; restore status shown in properties
- **Bulk tagging** — add, overwrite or strip tags across a whole selection, expanding folders to every object beneath them
- **Edit metadata** — set `Content-Type`, `Cache-Control`, `Content-Disposition`, `Content-Encoding`, and custom `x-amz-meta-*` user metadata
- **Object properties** — key, size, ETag, storage class, Intelligent-Tiering archive tier, restore status, Object Lock retention and legal hold (probed in the background, since most buckets have none), encryption at rest (SSE-S3, SSE-KMS or SSE-C with the key's MD5), replication status, and public URL
- **Object Lock retention** ("Retention…" on a file) — set GOVERNANCE or COMPLIANCE retention and its date. Shortening GOVERNANCE retention is offered only with the explicit governance bypass, a COMPLIANCE date can only move later, and choosing COMPLIANCE at all needs an "I understand" tick, because nothing — the account root included — can undo it before the date
- **Permissions (ACL)** (on a file, and Bucket settings → Access → Bucket ACL…) — view and edit grants to canonical users, email addresses and the public groups; saving asks first when a grant goes to everyone or the owner would lose FULL_CONTROL, and a bucket whose Object Ownership disables ACLs is explained rather than reported as a bare error
- **Customer-provided encryption (SSE-C)** (Tools → Customer encryption key, SSE-C) — generate or paste a 256-bit key and every read and write in the window uses it, uploads, ranged downloads, copies, previews and S3 Select alike; the title bar says `[SSE-C]`. Share links and upload forms are refused while a key is set, because the key would be signed into the link and the recipient would have to send it. The key is held in memory only and cleared by a profile switch
- **Legal hold** — the object context menu's Legal hold… entry places or clears an Object Lock legal hold on one object after reading its current state; while it is on the object cannot be deleted or overwritten. A bucket without Object Lock says so instead (it can only be enabled when the bucket is created)
- **Presigned links** — generate a temporary download (GET) or **upload (PUT)** link with a configurable expiry (up to the 7-day S3 maximum), and show a download link as a **QR code** to hand it to a phone (encoded in-app, no extra dependency)
- **Upload form (POST)** — the same dialog mints a browser upload form whose limits the *service* enforces: a largest size, a required Content-Type, and optionally letting the uploader choose the file name under this object's folder. Copy gives a curl command; the HTML form beside it works in any browser
- **Make public** — set `public-read` ACL and copy direct URL; when the ACL is refused, Block Public Access and Object Ownership settings are reported as the reason
- **Location tabs** (`Ctrl+T`) — keep several buckets/prefixes a click apart in one window, reorder them by dragging, and reopen them next time; `Ctrl+W` closes one, `Ctrl+Tab` cycles. They are remembered locations for one shared listing view, not independent views, so switching tabs navigates
- **Compare panes** (Tools → Compare panes…) — what differs between the two panes, recursively: only-here, only-there, differs, identical, with the selected differences copyable either way. This is also how two prefixes in one account get compared, which previously had to go through a local folder. Files of the same size are judged on content rather than timestamps — ETags against each other, or a local file's MD5 (or rebuilt multipart ETag, up to 512 MiB) against the remote one — so a folder compared with its own upload, or a prefix with its server-side copy, shows as identical. A pair whose content cannot be compared (an encrypted object's ETag, a multipart one at an unknown part size) is shown as "same size, different time" and is not hidden as identical
- **Dual pane** (`F3`) — a second pane showing a local folder, another remote prefix, or a prefix in **another profile's** account, with `F5` to copy the focused pane's selection to the other side and `F6` to move it, all through the transfer queue. Between two profiles the bytes stream through this machine and read-only is checked per side. `F5` belongs to Refresh while there is only one pane, and Refresh keeps `Ctrl+R` either way
- **Local pane as a file manager** — the local side sorts by name, size or modified date (folders stay on top), and has its own context menu and keys: Open, Upload to the main pane, Rename… (`F2`), New folder… (`F7`), Move to trash (`Del`, to the desktop trash; a permanent delete only after a second question where there is none), Copy path and Show in file manager
- **Watch a folder** (Tools → Watch folder…) — mirror a local folder up to a prefix, or a prefix **down** to a local folder, on an interval; each pass compares the two and queues only what differs, and a pass is skipped while the queue is still busy. A pass whose local folder is missing or unreadable is skipped and flagged rather than read as empty; so is an upload pass with "Delete objects that no longer exist locally" on whose folder is empty while the prefix is not — the signature of an unmounted drive. A download watch that deletes local files asks before it starts. In either direction, a pass that would delete more than 5 files or 10% of the destination (excluded files not counted) is refused and stops the watch, so an emptied bucket cannot empty the folder unattended, nor an unmounted folder the prefix. The settings are remembered, but a watch is never resumed on its own at startup
- **Trash** (Tools → Delete moves to .trash/) — a per-profile switch that turns delete into a move under `.trash/` at the same relative key, for buckets without versioning; "Restore from trash" inside it moves things back, deleting something already in the trash is a real delete, and Empty trash (Tools → Empty trash…) removes it all after showing what that is
- **Back / forward** (`Alt+←` / `Alt+→`) — a real navigation trail per tab, across buckets, that a new move truncates the way a browser does
- **Clickable breadcrumb** — jump straight to any parent prefix, the bucket root, or the bucket list from the path bar
- **Go to location** (`Ctrl+L`) — paste an `s3://bucket/prefix` (or a bare prefix) and jump straight there, across buckets
- **Restore last location** — each profile reopens the bucket and prefix you left it in, and the launcher preselects the profile you used last
- **Bookmarks** (`Ctrl+B`) — save any bucket/prefix and return to it from the toolbar menu, with rename/remove management; stored per profile
- **Quick filter** (`Ctrl+F`, or just start typing in the listing) — narrow it by name, or use a glob (`*.log`, `2026-0?-*`); the bar shows how many of the rows match, so an over-narrow filter is not mistaken for an empty folder
- **Large prefixes** — a listing reports its running count while it loads and stops at a configurable limit, saying so rather than silently showing the first N of a much bigger prefix
- **Remembered layout** — splitter position, column widths and sort order persist between sessions
- **Listing summary** — folder/file counts and total size of the current listing in the status bar
- **Keyboard shortcuts** (`Ctrl+/`) — a reference table built from the window's QActions plus a hand-kept list of the keys that have no QAction (`core/commands.py`), since plain letters are reserved for type-to-search. Besides the ones named above: `Ctrl+D` download, `Ctrl+U` upload, `Ctrl+N` or `Insert` create a bucket or folder, `Del` delete, `Ctrl+S` bucket usage, `Ctrl+Q` show or hide the transfer queue, `Alt+↑` or `Backspace` up one level, `Alt+Home` or `Home` back to the bucket list, `Ctrl+Shift+Tab` previous tab, `Esc` clears the quick filter (a second press cancels transfers), and `F1` in the listing opens About
- **Theme** — Light, Dark, or system-default appearance, remembered across sessions
- **Duplicate finder** (Tools → Find duplicates, `Ctrl+Shift+D`) — group objects holding identical content by size + ETag at the cost of a listing, showing reclaimable space; select all-but-newest/oldest and delete the redundant copies. Objects whose ETags cannot settle the question (multipart vs single-part) are listed separately and never auto-selected — "Confirm candidates" then settles them from each object's stored digests, without downloading either copy, where the backend can supply one. It can read an S3 Inventory report instead of listing; then nothing is deleted before a live HEAD of the object *and* of a copy being kept, because the report is up to a week old
- **Bucket usage stats** — total size and object count, breakdown by file category with a pie chart, top folder groups, a storage-class breakdown and the largest objects. Calculated explicitly with the usage action; moving the selection never starts a scan. On AWS a whole bucket's totals come from CloudWatch first, for no listing at all (a daily figure, dated in the dialog; needs `cloudwatch:GetMetricData`), and the full breakdown can be read from an inventory report or by scanning. Report rows never enter the listing cache the other tools share
- **Inventory report** (Tools → Inventory report…) — read the bucket's latest S3 Inventory report (CSV) instead of listing it: totals and storage classes by prefix, plus confirmed duplicates when the report carries ETags. A handful of GETs instead of a listing of a hundred million objects, at the price of being up to a day or a week old, which the dialog says
- **S3 Batch Operations** (Tools → Batch operations…, Tools → Batch jobs…, AWS only) — hand S3 a change across millions of objects and let it do the work server-side: replace or delete tags, restore from Glacier/Deep Archive, change storage class, or copy to another bucket or prefix. The objects come from a prefix (S3 builds the list, optionally only Glacier/Deep Archive or one class), the latest inventory report, or a CSV manifest. Jobs are created waiting for confirmation, so nothing changes until S3 has counted the objects and you press Run in the job monitor, which also cancels, re-prioritises and shows each job's failures and report location. The dialog writes the IAM trust and permission policy the job's role needs, scoped to exactly the buckets involved
- **Command line** (`s3duck-cli`) — `ls`, `cp`, `mv`, `rm`, `sync`, `jobs`, `run`, `du`, `presign`, `cat`, `stat`, `verify` and `restore` with the app's saved profiles (or `--endpoint` and environment keys), the same sync planner and the same path-traversal guard; this is how a sync runs at 02:00 with the app closed: a crontab line. A saved profile brings the Transfer settings with it — files at once, connections per file, part size, storage class, encryption, checksum, upload rules, bandwidth limit, download verification (`core/transfer_settings.py`) — so an upload from cron lands the way the same file dragged into the window would. Sources take wildcards (`s3://b/logs/*.gz`) and ordered `--include` / `--exclude` rules where the last match wins; `cp`, `mv` and `sync` between two `s3://` locations of the profile are server-side copies; `sync --checksum` compares content by ETag instead of modification time and transfers whatever an ETag cannot vouch for; `rm` asks first, and refuses without `--force` when there is no terminal to ask on; `--json` prints one JSON object per line on stdout (`Cli.emit`, `Cli.result`, `Cli.summary`), while messages for people stay on stderr; `verify` compares local files with the stored digests without downloading, and says "unverified" where a download would pass (`digest_verdict` in `s3/download.py`)
- **Size explorer** (Tools → Size explorer…) — a treemap of the bucket by prefix, drilling down on a click. Area is the only encoding that makes a 400 GB folder look like one, which a breakdown by file category cannot. "From inventory report…" draws it without listing the bucket
- **Encrypted vault** (Tools → Encrypted vault…) — a prefix whose names and contents are encrypted on this machine in rclone's `crypt` format (scrypt, EME-AES-256 names, XSalsa20-Poly1305 bodies), so an rclone remote with the same password reads it and the other way round. Uploads stream, a download appears only once every block has authenticated, and a password or option that does not fit what is already there cannot write. The password is never stored, and a lost one cannot be recovered. Deleting is permanent and bypasses `.trash/`. Needs PyNaCl (optional)
- **Access logs** (Tools → Access logs…) — the server access log records of the open bucket for a window of time, filtered by text, status and operation, and saved as CSV. Finds the files in the configured logging target, in the simple and both partitioned layouts, starting the listing at the window by the time in the file name. Reads at most 1,000 files, 64 MB and 50,000 names, and says so when a cap is reached
- **Integrity manifest** (Tools → Export manifest…, then Tools → Verify against manifest…) — record what a prefix holds as a CSV, then later ask what has gone missing, been added, or changed. Both directions cost one listing, so it is affordable on a bucket you would never hash
- **Usage history** (Tools → Usage history…, or History… in Bucket usage) — every usage scan is kept with the size of each folder directly under the place counted, and so is every inventory report read, under the report's own date. The view charts the total over time and, for any two counts (the newest and one a month older to begin with), lists which folders grew or shrank; choosing a folder charts it. Opening it starts no scan. `s3duck-cli du --save` adds to the same history from cron. CloudWatch's totals are left out: they include old versions, and beside a scan would read as growth. The largest 500 folders are kept by name and the rest as one sum, and a folder that may be in that sum is shown as unknown, never as empty (`core/usage_history.py`)
- **Cost estimate** — on an AWS endpoint the usage report also prices the storage per class and shows what the STANDARD bytes would cost in IA, Glacier IR or Deep Archive, with the minimum-duration catch spelled out beside each one (storage only, us-east-1 list price)
- **Bucket health check** (Tools → Bucket health check…, or on a bucket in the list) — one report on public access, default encryption, versioning, uploads abandoned for more than a week with the space they hold, and what the lifecycle rules leave uncovered: abandoned uploads, and old versions of a versioned bucket. Each finding is a problem, worth a look, fine or not checked, and has a button to the dialog that settles it. It only reads. A setting the credentials may not read is reported as not checked, with the permission that is missing, never as fine; single objects' own ACLs and the account-wide Block Public Access are not looked at, and the report says so where it matters (`core/bucket_health.py`, `s3/health.py`)
- **Bucket settings** (Tools → Bucket settings…) — lifecycle rules with a real editor (transitions, expiration, noncurrent versions, aborting incomplete uploads), the CORS document, the bucket policy (read-only until you tick "Allow editing", and JSON-checked before it is sent), default encryption, the bucket's own tags, static-website hosting, transfer acceleration, **Object Ownership**, **Intelligent-Tiering archive tiers** (each configuration is its own document, so saving one leaves the others alone), a read-only view of the event notifications, **Block Public Access** (all four flags, or removing the bucket-level setting), **server access logging**, a read-only view of the **replication** rules, and Object Lock state — all read in one background pass. The policy tab's **Insert template…** merges a reviewed statement (make a prefix publicly readable, allow another AWS account, refuse plain HTTP) into the document by `Sid` instead of handing you a blank box. A rule filtered by tag or object size is listed and summarized but not editable here, because rebuilding it from the prefix form would silently widen it. **Preview…** counts what a rule would delete or move now and later, before it is saved: it follows S3's timing (ages rounded up to midnight UTC, old versions aged from their replacement, the 128 KB transition minimum) and lists what a listing cannot tell it, such as Object Lock
- **Runtime profile switch** — switch S3 accounts without restarting the app
- **Cached bucket bindings** — the proven endpoint/region/addressing combination per bucket is remembered, so reopening an off-region bucket skips the probe round trips
- **Automatic region/endpoint detection** — when an operation fails due to a region or endpoint mismatch the app probes the server for the correct region, rebuilds the client, and retries transparently; applies to bucket open, listing, upload, download, and delete
- **HTTP proxy and private CAs** — a per-profile proxy, and a CA bundle to trust so a corporate MITM certificate or a self-signed MinIO one can be verified by path instead of switching verification off entirely; a bundle that is not there is reported before it becomes an opaque SSL error
- **Failure details** — a failed transfer keeps the error code, HTTP status, request id and host id the service returned, shown behind the row's ℹ button and copyable in one click. `str(exception)` alone can never be traced back to a request on the provider's side
- **S3-compatible storage** — path-style addressing option for MinIO and similar backends
- **Cross-platform** — Linux, macOS, Windows

## Project architecture

```
s3duck/
├── s3duck               Shell launcher installed as /usr/bin/s3duck by the .deb
├── s3duck-cli           Installed launcher for s3duck_cli.py
├── s3duck.py            Entry point — QApplication bootstrap, command line,
│                        Profiles dialog
├── s3duck_cli.py        s3duck-cli — ls / cp / mv / rm / sync / du / presign, for cron
├── main_window.py       MainWindow itself — assembly, actions, the operations
│                        that are not any one mixin's
├── model.py             The S3 front door — a facade over the s3/ mixins
├── settings.py          Profile create/edit dialog
├── properties_window.py Object properties dialog
├── profile_switcher.py  Runtime profile-switch dialog
├── theme.py             Light / Dark / system palette switching
├── settings_store.py    Typed QSettings access — groups, coercions, per-profile keys
├── version.py           The app version — read by the Makefile and build_deb.sh
│
├── core/                Pure domain logic — no Qt, no boto3 import, no client
│                        of its own (parts._multipart_upload_size is the one
│                        helper that is handed one)
│   ├── naming.py        File categories, human sizes, epoch coercion
│   ├── errors.py        The failures the S3 layer raises by name
│   ├── checksums.py     Block-at-a-time digest primitives
│   ├── integrity.py     ETags, checksums, fingerprint comparison
│   ├── parts.py         Multipart and server-side-copy part sizing
│   ├── endpoints.py     Endpoint URL reading, region swap, redirect conflicts
│   ├── objects.py       Restore state, tag merging, delete results
│   ├── search.py        Search form → one predicate over listing rows
│   ├── pricing.py       Storage cost estimate, colder-class options
│   ├── lifecycle.py     Lifecycle rule read / summarise / build
│   ├── upload_rules.py  Per-pattern upload settings, content-type overrides
│   ├── transfer_settings.py  The saved Transfer settings, read and applied to a model
│   ├── sync_plan.py     Tree comparison and the plan it produces
│   ├── sync_jobs.py     Saved sync jobs and their storage form
│   ├── manifest.py      Manifest write, parse and verify
│   ├── dedup.py         Duplicate grouping and redundant-key selection
│   ├── bulk_rename.py   Bulk rename planning
│   ├── bookmarks.py     Saved places and their storage form
│   ├── locations.py     bucket/prefix strings, quick-open rows
│   ├── commands.py      Command palette ranking, shortcut sheet rows
│   ├── transfer_jobs.py Drag/paste → transfer rows
│   ├── treemap.py       Squarified treemap layout and prefix tree
│   ├── usage_history.py Saved usage counts and what grew between two
│   ├── formatting.py    Number and byte rendering
│   ├── archive.py       Reading a ZIP by byte ranges
│   ├── table.py         CSV, TSV and JSON Lines as a table: parse, sort, filter
│   ├── entries.py       Item, FSObjectType, PrefixDownloadPlan
│   ├── profile.py       ProfileSettings — one connection, by name not position
│   ├── queue_state.py   The transfer queue as JSON: what survives a restart
│   ├── job_footprint.py What a queued job reads and writes; which may run together
│   ├── local_files.py   The local pane's ordering and name rules
│   ├── acl.py           ACL grants: parse, build, spot the public ones
│   ├── retention.py     Which Object Lock retention changes are allowed
│   ├── policy_templates.py  Reviewed bucket-policy statements, merged by Sid
│   ├── replication.py   Replication rules, summarised
│   ├── trash.py         The .trash/ convention: delete as a move, and back
│   ├── bandwidth_schedule.py  Bandwidth limits by time of day
│   ├── share_links.py   Links for a selection as clipboard text or CSV
│   ├── inventory.py     S3 Inventory manifests and CSV reports
│   ├── batch_ops.py     S3 Batch Operations: a job as CreateJob, its IAM policy, its status
│   ├── point_in_time.py What restoring a prefix to a moment changes
│   ├── two_way.py       Two-way sync planning and its state file
│   ├── request_meter.py Requests counted by kind, and what they cost
│   ├── listing_patch.py A finished job applied to the cached listing
│   ├── transfer_filter.py  Include/exclude, size and age rules for a transfer
│   ├── bulk_edit.py     What a bulk metadata/ACL/hold/retention edit changes
│   ├── object_versions.py  Version rows, and what purging them leaves
│   ├── batch_offer.py   When a bulk job is worth handing to S3 Batch Operations
│   ├── bucket_health.py  Verdicts on a bucket's settings
│   ├── bucket_metrics.py  Bucket totals out of CloudWatch answers
│   ├── report_source.py Choosing an inventory report; settling a stale selection
│   ├── lifecycle_preview.py  What a lifecycle rule would hit
│   ├── tiering.py       Archive tier configurations, Object Ownership wording
│   ├── access_log.py    Server access log names, lines, filters and CSV
│   ├── credentials.py   Assumed-role settings, expiry windows, STS endpoints
│   ├── bucket_names.py  Bucket, access point or directory bucket: what a name is
│   ├── cdn.py           Changed keys as CloudFront invalidation paths
│   ├── vault.py         The rclone crypt format: keys, names, bodies
│   ├── vault_check.py   Whether a password and options fit a vault
│   └── qr.py            QR code encoder for presigned links
│
├── s3/                  The boto3 layer — Model's mixins
│   ├── common.py        What the pieces share: checksum table, progress, limiter
│   ├── binding.py       Client, addressing style, region probing and re-binding
│   ├── credentials.py   Keys that renew themselves under running jobs
│   ├── locations.py     Client hooks for access points and directory buckets
│   ├── cdn.py           The CloudFront invalidation request
│   ├── listing.py       Reading a bucket or a prefix
│   ├── upload.py        Multipart, resume, and the rules that shape a PUT
│   ├── download.py      Getting bytes out, and proving they arrived intact
│   ├── copy.py          Server-side copy and the stream-through fallback
│   ├── delete.py        Objects, versions, prefixes and whole buckets
│   ├── bucket_admin.py  Policy, CORS, lifecycle, encryption, locking
│   ├── object_admin.py  Metadata, tags, class, versions, integrity
│   ├── access.py        ACLs, Block Public Access, logging, replication,
│   │                    retention, presigned POST
│   ├── reports.py       Inventory reports and S3 Select
│   ├── health.py        Reading what the bucket health check judges
│   ├── insights.py      CloudWatch totals, report scans, lifecycle preview
│   ├── storage_rules.py Object Ownership and Intelligent-Tiering configurations
│   ├── access_logs.py   Finding and reading server access logs
│   ├── bulk.py          Bulk object edits and permanent version deletes
│   ├── archive.py       Opening a ZIP object and extracting from it
│   ├── vault.py         Encrypting uploads and decrypting downloads
│   └── batch.py         S3 Batch Operations over s3control, account ID from STS
│
├── workers/             QObjects that run on a QThread, talking by signal only
│   ├── navigation.py    NavigationWorker, BucketEnterWorker
│   ├── transfer.py      Worker — upload, download, copy, move, sync, zip, tags
│   └── usage.py         UsageWorker — bucket size by category and class
│
├── ui/                  The Qt layer
│   ├── constants.py     Values the window and its dialogs both rely on
│   ├── context_menu.py  The listing's right-click menu, entry + handler as one
│   ├── window/          MainWindow's mixins — one per cluster of its state
│   │                    navigation, history, tabs, transfers, quickfind,
│   │                    bookmarks, watch, usage, credentials, access,
│   │                    trash, reports, external_edit, two_way,
│   │                    thumbnails, point_in_time, batch, bulk_edit,
│   │                    version_browser, filtered_transfers, access_logs,
│   │                    vault, cdn, sync_jobs
│   ├── widgets/         Listing view, charts, breadcrumb, second pane, queue
│   │                    panel, profile picker, highlighters, click guard,
│   │                    data table, usage chart
│   └── dialogs/         Dialogs grouped by area (38 modules, 71 dialogs)
├── diagnostics.py       Qt plugin / icon / library report (Tools → Diagnostics)
├── utils.py             Shared helpers — Crypto and CredentialStore, Qt thread
│                        plumbing, ~/.aws parsing, credential expiry, local tree scan
│
├── icons/               24 px toolbar and menu icons — every SVG with a PNG
│                        twin, for Qt builds that ship no SVG plugin
├── resources/           App icon (ico/icns/png), .desktop file, and
│                        screenshots/ (the images in the README)
├── DEBIAN/              Debian package metadata (control, postinst, prerm)
├── tests/               Three suites: offscreen unit, model e2e, GUI e2e
│   ├── support.py       Shared fakes, stubs and helpers
│   ├── unit/            One module per area, mirroring the tree above
│   ├── e2e/             Model end-to-end suite + its MinIO compose harness
│   └── e2e_gui/         GUI end-to-end suite: the real window, headless
├── tools/               CI helpers, the icon report, the shared .deb/.rpm payload
├── packaging/           Pinned Docker builds: windows/ (.exe via Wine, installer), rpm/, appimage/
│
├── Makefile             Front door: make test / e2e / all / deb / rpm / win / clean
├── requirements.txt     Python dependencies
├── run_e2e.sh           End-to-end suites against a throwaway MinIO
├── build_deb.sh         Build .deb package
├── build_rpm.sh         Build .rpm package (Docker)
├── build_appimage.sh    Build .AppImage, x86-64 (Docker)
├── build_linux_bin.sh   Build Linux self-contained binary
├── build_macos_bin.sh   Build macOS self-contained binary
├── build_pkg.sh         Universal macOS app + .pkg installer
├── build_dmg.sh         Pack macOS binary into .dmg
└── build_win.cmd        Build Windows self-contained binary
```

### Layers

```
┌─────────────────────────────────────────────────────────────────┐
│  Entry / Profile layer   s3duck.py                              │
│  Profiles dialog, SettingsItem, credential refresh              │
├─────────────────────────────────────────────────────────────────┤
│  Credential layer        utils.py                               │
│  Crypto (Fernet), CredentialStore (settings / keyring /         │
│  passphrase), credential_process, expiry_state                  │
├─────────────────────────────────────────────────────────────────┤
│  UI layer                main_window.py + ui/window/            │
│  MainWindow, assembled from one mixin per cluster of its state: │
│  navigation, history, tabs, transfers, quickfind, bookmarks,    │
│  watch, usage, credentials                                      │
├─────────────────────────────────────────────────────────────────┤
│  Widget layer            ui/widgets/                            │
│  Tree, UpTopProxyModel, SecondPane, PieWidget, TreemapWidget,   │
│  Breadcrumb, TransferQueuePanel, ProfilePicker                  │
├─────────────────────────────────────────────────────────────────┤
│  Dialog layer            ui/dialogs/                            │
│  One module per feature — bucket settings, preview, versions,   │
│  search, duplicates, compare, sync … plus SettingsWindow,       │
│  PropertiesWindow and ProfileSwitchWindow at the top level      │
├─────────────────────────────────────────────────────────────────┤
│  Worker / Threading layer   workers/                            │
│  NavigationWorker  BucketEnterWorker  Worker  UsageWorker       │
│  (each runs in a QThread, communicates via pyqtSignal)          │
├─────────────────────────────────────────────────────────────────┤
│  Data / S3 layer         model.py + s3/                         │
│  Model — a facade; binding, listing, upload, download, copy,    │
│  delete, bucket_admin and object_admin are its mixins           │
├─────────────────────────────────────────────────────────────────┤
│  Domain layer            core/                                  │
│  Planning, parsing, comparison and pricing. No Qt, no boto3     │
│  import — testable without a QApplication or a client, and      │
│  guarded as such by CorePurityTests. One helper,                │
│  parts._multipart_upload_size, is handed a client to page.      │
└─────────────────────────────────────────────────────────────────┘
```

### Key components

| Component | File | Responsibility |
|---|---|---|
| `Profiles` | s3duck.py | CRUD for connection profiles; launches MainWindow |
| `Crypto` | utils.py | Fernet encrypt/decrypt of stored credentials |
| `CredentialStore` | utils.py | Where the credential key lives — settings file, OS secret store, or sealed under a passphrase |
| `run_credential_process` | utils.py | Mints a session from a profile's `credential_process`, the AWS SDKs' own SSO / assume-role refresh |
| `MainWindow` | main_window.py | Root window — toolbar, splitter (tree + log), statusbar |
| `Tree` | ui/widgets/listing.py | Drag-and-drop `QTreeView`; hands drops to upload worker |
| `UpTopProxyModel` | ui/widgets/listing.py | Proxy that pins `[..]` to top and sorts BUCKET < FOLDER < FILE |
| `NavigationWorker` | workers/navigation.py | Off-thread bucket/prefix listing; uses a private `Model` clone to avoid client races |
| `BucketEnterWorker` | workers/navigation.py | Off-thread bucket entry with hints-based region/endpoint retry |
| `Worker` | workers/transfer.py | Off-thread upload / download / delete with byte-level progress and cancellation |
| `UsageWorker` | workers/usage.py | Off-thread bucket size aggregation by file category, storage class and estimated cost |
| `SecondPane` | ui/widgets/second_pane.py | The other half of the dual pane — a local folder (sortable, with rename / new folder / trash), a remote prefix, or another profile's prefix |
| `PaneProfileDialog` | ui/widgets/second_pane.py | Picks the profile, bucket and prefix the second pane shows |
| `GrantDialog` | ui/dialogs/access.py | One ACL grant: a canonical user, an email address or a group, and its permission |
| `AclDialog` | ui/dialogs/access.py | View and edit an object's or bucket's ACL grants, asking before a public grant or losing owner control |
| `RetentionDialog` | ui/dialogs/access.py | Object Lock retention mode and date, gated by what the service would allow |
| `PolicyTemplateDialog` | ui/dialogs/access.py | Reviewed bucket-policy statements to merge into the policy |
| `SseCKeyDialog` | ui/dialogs/access.py | The session's customer-provided encryption key |
| `InventoryDialog` | ui/dialogs/reports.py | Usage and duplicates from the latest S3 Inventory report |
| `SelectDialog` | ui/dialogs/reports.py | S3 Select over one CSV or JSON object |
| `BatchJobDialog` | ui/dialogs/batch.py | Describe an S3 Batch Operations job — operation, objects, role, report — and create it waiting for confirmation |
| `BatchJobsDialog` | ui/dialogs/batch.py | The region's recent batch jobs: run one awaiting confirmation, cancel, re-prioritise, read its failures |
| `PolicyDialog` | ui/dialogs/batch.py | The trust and permission policy a job's IAM role needs, ready to copy |
| `BatchOpsMixin` | s3/batch.py | CreateJob, ListJobs, DescribeJob and status/priority updates on the account's s3control endpoint, with the profile's keys, proxy and CA bundle |
| `QrCodeDialog` | ui/dialogs/presigned.py | A presigned link as a QR code |
| `PointInTimeDialog` | ui/dialogs/point_in_time.py | Restore a prefix to a moment: plan preview, then the queue |
| `ThumbnailGrid` | ui/widgets/thumbnails.py | Icon-mode view sharing the listing's model and selection |
| `ThumbnailLoader` | ui/widgets/thumbnails.py | Background thumbnail fetches, dropped when the folder changes |
| `Cli` | s3duck_cli.py | The command-line tool's ls / cp / mv / rm / sync / du / presign |
| `PieWidget` | ui/widgets/charts.py | Custom `QPainter` pie chart for usage breakdown |
| `Model` | model.py + s3/ | The one front door to boto3. The class itself keeps only construction, the read-only write guard, the three throughput setters and `get_os_family`; every call that touches a bucket lives in an s3/ mixin — `binding.py` probes addressing styles and auto-corrects region mid-session, `object_admin.py` supplies the part boundaries that make a multipart object verifiable |
| `job_runner` | workers/transfer.py | The contract every background operation shares: cancellation is not a failure, a real failure is reported three ways, and `finished` always fires — it is what releases the thread and re-enables the toolbar |
| `describe_client_error` | utils.py | Error code, HTTP status, request id and host id from a botocore failure |
| `PreviewDialog` | ui/dialogs/preview.py | In-app image/text/PDF preview, in-place editing of whole text objects, "open with default app" via a temp download |
| `VersionsDialog` | ui/dialogs/versions.py | Per-object version manager (list / download / make-current / delete); lists off-thread |
| `IncompleteUploadsDialog` | ui/dialogs/incomplete_uploads.py | Find and abort orphaned multipart uploads still holding billed parts |
| `TransferSettingsDialog` | ui/dialogs/transfer_settings.py | Concurrency, upload storage class / encryption / checksum, Content-Type detection and the per-listing entry limit |
| `BucketHealthDialog` | ui/dialogs/health.py | The health check's findings, each with a way to settle it |
| `HealthMixin` | s3/health.py | Reads a bucket's settings for the health check, telling unset from unreadable |
| `BucketSettingsDialog` | ui/dialogs/bucket_settings.py | Lifecycle, CORS, policy, encryption, tags, acceleration, website, events and Object Lock, read in one background pass |
| `PaneCompareDialog` | ui/dialogs/compare.py | What differs between the two panes, and a copy either way |
| `VersionDiffDialog` | ui/dialogs/versions.py | Coloured unified diff between two versions of one object |
| `UsageHistoryDialog` | ui/dialogs/usage_history.py | Size over time of a counted location, and the folders that grew between two counts |
| `UsageChart` | ui/widgets/usage_chart.py | One size-over-time line, with a readout under the pointer |
| `SizeExplorerDialog` | ui/dialogs/usage.py | Treemap of a bucket by prefix, drilling down on a click |
| `TreemapWidget` | ui/widgets/charts.py | One level of a prefix tree as proportional rectangles |
| `LogFile` | utils.py | Rotating session log behind Tools → Report a problem |
| `InstanceServer` | utils.py | Hands an `s3://` location to an already-running window |
| `LifecycleRuleDialog` | ui/dialogs/bucket_settings.py | One lifecycle rule — scope plus transition / expiration / noncurrent / abort actions |
| `WatchFolderDialog` | ui/dialogs/compare.py | Configures the interval mirror of a local folder up to a prefix |
| `OverwriteDialog` | ui/dialogs/history.py | Skip / Overwrite prompt for existing destinations |
| `ShortcutsDialog` | ui/dialogs/shortcuts.py | Keyboard reference built from the live QActions plus `LISTVIEW_KEY_HELP` (core/commands.py) for the keys with no QAction |
| `TransferHistoryDialog` | ui/dialogs/history.py | Past transfers with re-run |
| `RateLimiter` | s3/common.py | Shared token bucket capping total throughput |
| `BulkTagsDialog` | ui/dialogs/bulk.py | Add / replace / remove tags across a selection |
| `BookmarksDialog` | ui/dialogs/bookmarks.py | Rename / remove saved locations |
| `DuplicateFinderDialog` | ui/dialogs/duplicates.py | Size+ETag duplicate scan with guarded deletion |
| `DataTable` | ui/widgets/data_table.py | A read-only table with a filter box under each column header, used by the preview |
| `CodeHighlighter` | ui/widgets/highlighters.py | Language-agnostic syntax highlighting in previews |
| `BulkRenameDialog` | ui/dialogs/bulk.py | Find-replace / template rename with live preview |
| `SyncDialog` | ui/dialogs/compare.py | Local↔remote comparison, dry-run plan, queued execution |
| `SyncJobsDialog` | ui/dialogs/sync_jobs.py | Saved sync jobs: preview, copy the command, delete |
| `MetadataDialog` | ui/dialogs/tags.py | Edit Content-Type / caching headers and custom user metadata |
| `SearchDialog` | ui/dialogs/search.py | Recursive key search over a bucket/prefix; results are multi-select and feed the transfer queue |
| `PresignedLinkDialog` | ui/dialogs/presigned.py | Generate GET/PUT presigned links with a configurable expiry |
| `ShareLinksDialog` | ui/dialogs/share_links.py | Presigned download links for every selected file, to the clipboard or a CSV |
| `BulkMetadataDialog`, `BulkAclDialog`, `BulkLegalHoldDialog`, `BulkRetentionDialog` | ui/dialogs/bulk_edit.py | One edit for a whole selection, counted before it is confirmed |
| `TransferFilterDialog` | ui/dialogs/transfer_filter.py | Name, size and age rules for an upload or download |
| `TypedConfirmDialog` | ui/dialogs/typed_confirm.py | A confirmation that has to be typed, for what cannot be undone |
| `ArchiveDialog` | ui/dialogs/archive.py | What is in a ZIP object: folders, find, preview, extract |
| `ArchivePreviewDialog` | ui/dialogs/archive.py | The preview for a file inside an archive, without editing, streaming or S3 Select |
| `ArchiveMixin` | s3/archive.py | Opens a ZIP through pinned ranged reads |
| `VersionBrowserDialog` | ui/dialogs/version_browser.py | Old versions and delete markers under a prefix: download, restore, delete for good |
| `LifecyclePreviewDialog` | ui/dialogs/lifecycle_preview.py | What a lifecycle rule would delete or move, and what the count leaves out |
| `TieringDialog` | ui/dialogs/tiering.py | One Intelligent-Tiering archive configuration |
| `AccessLogDialog` | ui/dialogs/access_logs.py | The bucket's access log records for a window of time |
| `MfaCodeDialog` | ui/dialogs/mfa.py | The one-time code that starts an MFA session |
| `CdnInvalidateDialog` | ui/dialogs/cdn.py | Paths to clear from CloudFront by hand |
| `CredentialSource` | s3/credentials.py | The renewable keys of one profile, shared by every client; botocore reads it at signing time |
| `VaultDialog` | ui/dialogs/vault.py | Unlock, browse, upload to and download from an encrypted vault |
| `Breadcrumb` | ui/widgets/breadcrumb.py | Clickable path bar for jumping to parent prefixes |
| `apply_theme` | theme.py | Light / Dark / system palette switching |
| `SettingsWindow` | settings.py | Profile form — name, URL, region, bucket, keys, session expiry, credential process, public base URL, requester-pays, HTTP proxy, CA bundle, assumed role and MFA device, CloudFront distribution and the safety flags |
| `PropertiesWindow` | properties_window.py | Object metadata: key, size, ETag, storage class, restore status, Object Lock state (probed off-thread), public URL |
| `ProfileSwitchWindow` | profile_switcher.py | Runtime profile switch without app restart |

### Data flow

```
User action
  │
  ▼
MainWindow  ──spawn──►  QThread + Worker/NavigationWorker
                              │   (private Model clone or shared Model)
                              │
                              ▼
                         Model.method()
                              │  boto3 S3 API call
                              ▼
                         AWS S3 / MinIO / Ceph …
                              │
                         pyqtSignal (progress / finished / error)
                              │
                              ▼
                         MainWindow  ──update──►  UI (tree, log, progress bar)
```

### Region / endpoint auto-retry flow

```
Operation fails  (AuthorizationHeaderMalformed | PermanentRedirect)
  │
  ▼
get_bucket_hints()          HEAD Bucket → x-amz-bucket-region header
  │
  ▼
build_region_swapped_endpoint()   rewrite AWS endpoint for new region
  │
  ▼
rebind_bucket()             swap endpoint + region → enter_bucket() → validate
  │
  ▼
retry original operation    transparent to the caller
```

A listing has a second, cheaper route: `AuthorizationHeaderMalformed` names
the region it wanted in the message itself ("… expecting 'eu-north-1'"), so
`list()` reads it out, retries there and promotes that client for the bucket
— no HEAD, no re-probe. The hint arrives while the pages are being walked,
because `paginate()` sends nothing on its own.

A probe that succeeds is not taken at its word either. botocore re-signs a
request refused for its region by itself, so a bucket in eu-west-1 opened from
a us-east-1 profile on `s3.amazonaws.com` "works" — and used to be bound, and
cached, with us-east-1. API calls survive that; a presigned link, signed once
with the client's region, does not, and neither does a path-style direct link
on the global host. So before a binding is cached, its region is checked
against the `x-amz-bucket-region` the probe's listing already returned (one
HEAD on AWS if it did not), and a mismatch moves the binding to the bucket's
region and, on AWS, its regional endpoint. An entry cached by an older version
heals the same way the next time the bucket is opened.

### Credential storage

```
New profile
  │  access_key, secret_key, session token
  ▼
Crypto.encrypt()  (Fernet)
  │  encrypted bytes
  ▼
QSettings  →  ~/.config/s3duck/s3duck.conf     (Linux)
              HKCU\Software\s3duck\s3duck        (Windows registry)
              ~/Library/Preferences/com.s3duck.s3duck.plist  (macOS)

Launch profile
  │  encrypted bytes from QSettings
  ▼
Crypto.decrypt()  →  plaintext creds  →  boto3.Session
```

The Fernet key itself has three possible homes, chosen from the launcher's
context menu (Credential storage…):

```
local        QSettings "common/key" — the default, and the historical
             behaviour: the key sits beside the ciphertext, which protects
             against a casual reader and nothing else
keyring      the OS secret store (needs the `keyring` package *and* a
             backend it can reach — a headless box often has neither)
passphrase   sealed with PBKDF2 under a passphrase entered once per launch,
             stored as "common/key_wrapped"
```

Switching modes re-homes the same key, so stored profiles stay readable; the
new home is written before the old one is cleared. Temporary credentials also
carry their expiry, which the launcher badges and "Refresh credentials"
renews from the profile's `credential_process` or its `~/.aws` profile.

Renewable keys live in one `CredentialSource` per profile. Renewal is
single-flight by a generation number: of twenty parts refused at once the
first renews and the rest find the number has moved on. No client is rebuilt.
A role's or MFA session is never written down. A worker that needs a one-time
code signals the window and waits; it never prompts itself.

### Files the app writes

```
settings + encrypted profiles   QSettings, at the path shown above
~/.config/s3duck/s3duck.log     session log, rotated to s3duck.log.1 at 2 MB
                                (switch off in Transfer settings)
~/.config/s3duck/uploads/       one JSON resume record per multipart upload
                                in flight; removed when the upload completes
<file>.s3duckpart               a large download in progress, beside its
<file>.s3duckpart.meta          destination, with its progress sidecar
<temp>/s3duck_<pid>_<random>/   previews, open-with-default-app and drag-out
                                staging; removed on exit, and a crashed run's
                                directory is reclaimed at the next start
```

The log file and the resume records sit under `~/.config/s3duck/` on every
platform; only QSettings follows the platform's own convention. A report, a
saved log or a manifest is written only where you save it (the dialogs
suggest `s3duck-report.txt`, `s3duck-log-<timestamp>.txt` and
`<bucket>-<prefix>-manifest.csv`).

## Testing

`make` lists every target; `make check` runs all three suites.

Three suites. The unit suite stubs S3 requests and runs offline, but needs the project dependencies, including PyQt6 and cryptography. Create the environment with `make venv`, then run:

```
make test
```

which is `python -m unittest discover -s tests -t .` — the `-t .` is
load-bearing, see `tests/__init__.py` for why.

The end-to-end suite drives `model.py` against a **real** S3 server, because
every claim this project makes about how a server behaves is otherwise
unverified. It brings up a throwaway MinIO in Docker (Docker with the Compose
v2 plugin, `docker compose`, is the only requirement), runs, and removes
everything it created:

```
make e2e
```

The end-to-end suites skip themselves when `S3DUCK_TEST_ENDPOINT` is unset.
With that variable set, discovery runs against the configured server and creates
and deletes throwaway buckets; use a dedicated test account. To run it against a server you already have instead:

```
S3DUCK_TEST_ENDPOINT=http://localhost:9000 \
S3DUCK_TEST_ACCESS_KEY=... S3DUCK_TEST_SECRET_KEY=... \
    python -m unittest discover -s tests/e2e -t .
```

`S3DUCK_TEST_REGION` sets the signing region (default `us-east-1`); the keys
default to `minioadmin`. Under `make e2e`, `S3DUCK_TEST_RUNNERS=runner` or
`S3DUCK_TEST_RUNNERS=runner-old` narrows the model suite to the pinned or the
oldest supported boto3 (`./run_e2e.sh` documents its selectors).

The third suite drives the **real GUI** against the same throwaway MinIO, on
Qt's offscreen platform — no display, no window manager, real widgets:

```
make e2e-gui        # or: make e2e-all, for this and the model suite
```

It exists because the other two meet nowhere. The unit suite builds a real
`MainWindow` but answers it with `FakeS3Client`; the model suite asks a real
server but never involves Qt. Everything in between — the navigation worker,
the transfer queue, the per-worker model clones, the queued signals that carry
a result back onto the UI thread — was only ever exercised against a fake, and
a background thread meeting a real network is where this kind of application
breaks. These tests call the methods the menus call, pump the Qt event loop
until the real workers finish, and then ask the bucket, through a separate
boto3 client, what actually happened.

The only things stubbed are `QFileDialog` and `QMessageBox`: those are the
operating system asking the user something, and headless there is nobody to
answer. Any *other* modal that opens fails the test by name rather than
hanging it, which is what keeps an unanswerable dialog from turning into a
silent timeout.

The compose file defaults to `alpine/minio:RELEASE.2025-10-15T17-29-55Z`,
pinned to the release used by these tests. `S3DUCK_TEST_MINIO_IMAGE` overrides
the image if you host your own. Both model runners use the same server; one
uses the pinned boto3 from `requirements.txt`, the other uses the supported
floor, boto3 1.26.76.

The model suite's runner image holds boto3 and nothing else: `model.py`
imports no Qt, so it needs no display and no PyQt6. The GUI runner is the one
that pays for PyQt6, which is why they are separate images. Alongside the
round trips, the model suite records what the backend under test actually
implements — `GetObjectAttributes`, conditional writes, ACLs, restore, Object
Lock. Most of those probes accept either answer and print which one they got
(what they assert is that the app's fallback holds), so a documented
limitation that stops being true shows up in the suite's output rather than as
a failure.

What the model suite covers, a module at a time (`tests/e2e/`):

| Module | What only a server can settle |
|---|---|
| `test_roundtrip.py` | Listings, uploads, downloads, server-side copy, prefix delete |
| `test_capabilities.py` | Multipart, checksums, conditional writes, presigned URLs, and which optional features this backend has |
| `test_corner_cases.py` | Awkward keys, zero-byte and threshold-sized objects, local filesystem limits, storage classes |
| `test_regressions.py` | The premises past fixes rest on: a `..` in a key, `DeleteObjects` refusing keys in a 200 |
| `test_bucket_admin.py` | *Writing* lifecycle rules, policies and tags — and that CORS, website hosting and encryption are refused with something the dialog can show |
| `test_object_lock.py` | Legal holds: that the server refuses the delete, and that a held version survives the delete marker written over it |
| `test_versions.py` | Fetching one version, promoting an old one, deleting a single version, delete markers |
| `test_bulk_edits.py` | A metadata edit leaving what it does not name, a purge removing only the versions named, a replaced "null" version left alone, governance bypass, a held version kept |
| `test_admin_insights.py` | A lifecycle preview against real version order and across a page boundary, the live re-check of a stale report, access logs read by window in the simple and partitioned layouts |
| `test_credentials.py` | An assumed role signing requests, and keys that die in the middle of a multipart upload being replaced without failing it |
| `test_vault.py` | Encrypted bodies whole and in parts, a broken-off download resumed, damage and a wrong password leaving no file |
| `test_copy_safety.py` | Multipart source changes, stale listed sizes, streaming cancellation, and local upload mutation preserving existing destinations |
| `test_cross_profile.py` | Copying between two independent clients, and a read-only destination refusing before anything is written |
| `test_discovery.py` | Deep search filters, the sync planner's tree, duplicate fingerprints, usage totals across pages, preview windows |
| `test_profile_and_sdk.py` | The profile check's write-and-remove probe, and which parameters the *installed* SDK will actually send |
| `test_transfer_tuning.py` | The transfer settings as requests: files in flight, threads per file, the bandwidth ceiling, part sizes |
| `test_upload_policy.py` | What an upload carries besides the body — the per-destination rules' storage class and tags, as the service stores them |
| `test_access.py` | Upload forms the service enforces (size, Content-Type, key prefix), GOVERNANCE retention and its bypass, ACL reads (and that MinIO's owner-less ACL is not editable), Block Public Access, logging and replication answers, SSE-C over plain HTTP |
| `test_reports.py` | Finding and reading the latest inventory report in the layout S3 delivers it, and S3 Select returning rows or a code |
| `test_point_in_time.py` | A versioned prefix restored to a moment reads as it did then, keeps every version, and a folder marker's delete leaves its contents; search by tags and Content-Type |

And the GUI suite (`tests/e2e_gui/`), which asks the same server what the
window actually did:

| Module | What only the real window can settle |
|---|---|
| `test_navigation.py` | Prefix listings through the navigation worker, sibling prefixes, a refresh seeing a change made behind the app, a failed navigation re-enabling the list view |
| `test_transfers.py` | Uploads, downloads and deletes driven through the window's own entry points, and the transfer queue draining them |
| `test_queue_outcomes.py` | How a job *ends*: done, cancelled or failed, and whether the user is told — the dialog as much as the row; and a read-only window refusing uploads and deletes while reads and downloads still work |
| `test_queue_pause.py` | A paused ranged download finishing from its partial file, a paused batch not rewriting the objects it had finished, and a paused job written down, offered after a restart, restored still paused and completed |
| `test_dual_pane.py` | The second pane on another profile's bucket — a copy across, a move back that removes the original — and an upload from the local half after a rename |
| `test_usage_history.py` | Two scans of a real bucket from the window and one from `s3duck-cli du --save`, in one history |
| `test_archive.py` | A ZIP larger than what is read of it: listed, one file previewed, a folder extracted, and refused once replaced |
| `test_table_preview.py` | A CSV larger than the preview limit as a table, and an edit saved from it |
| `test_media_preview.py` | The player opening a real object through its presigned link |
| `test_bucket_health.py` | The health check of a real bucket before and after versioning is turned on and a public policy is written |
| `test_bucket_access.py` | The Access, Logging and Replication tabs rendered from the server's answers, and a policy template the service accepts |
| `test_trash_and_watch.py` | Delete-to-trash, restore and empty trash; a download watch filling a folder, and refusing a pass that would empty it |
| `test_cli.py` | `s3duck-cli` through its own connection path: sync up and down, `--delete`, `--checksum`, `cp`, `mv`, `rm`, `du`, `presign`, wildcards, s3-to-s3, `ls`, exit codes |
| `test_sync_jobs.py` | A sync saved in the window and run by `s3duck-cli` from the same settings; a job run through the queue; two-way state shared by both |
| `test_recovery_and_editing.py` | Point-in-time restore through its dialog and the queue; two runs of two-way sync, the second propagating a local deletion, and an edit on both sides staying a conflict until resolved; a save in another program uploaded by the real file watcher, and a server-side change not overwritten; a real image filling its thumbnail |

## Continuous integration

GitHub Actions (`.github/workflows/ci.yml`) runs five jobs on every push to
`main`, on every pull request, and on manual dispatch:

- **tests** — the offscreen suite on Python 3.11 and 3.12 with the PyQt6
  pinned in `requirements.txt`, plus 3.12 legs on the newest PyQt6, boto3 and
  cryptography wheels and on an older set (PyQt6 6.7). The same code has
  behaved differently on a wheel, a pinned older wheel and Debian's
  `python3-pyqt6`, so more than one Qt is covered on purpose.
- **icons without the Qt SVG plugin** — strips PyQt6's SVG icon engine to
  reproduce Debian/Mint's `python3-pyqt6`, then requires every icon to still
  render from its bundled PNG twin. This is the environment that produced blank
  toolbar buttons.
- **.deb package** — builds the package and checks that the build substituted
  every control placeholder, that `Installed-Size` is measured rather than
  hardcoded, that the Qt SVG/PDF dependencies are declared, that a PNG twin
  ships for every bundled SVG, and that `s3duck-cli` and its module are in
  the package.
- **AppImage** — builds it, then runs it on Ubuntu 22.04 and Debian 13 in
  containers holding only what every desktop has, so a library the bundle
  forgot is missing for real. Both command lines, the exit status, every
  library of every Qt plugin, the optional modules, and the profile window on
  an X server.
- **end-to-end (MinIO)** — `make e2e-all`: `model.py` against a throwaway MinIO
  on the pinned SDK and on the oldest supported one, then the real window,
  headless, against the same server. Everything both suites need is a
  container, so this is the same command that runs locally.

## Requirements

| Dependency    | Version                    | Purpose                          |
|---------------|----------------------------|----------------------------------|
| Python        | ≥ 3.10                     | Runtime                          |
| PyQt6         | 6.12.2 pinned              | GUI framework                    |
| PyQt6-Pdf     | optional (6.140.1 pinned)  | PDF preview; part of PyQt6 itself before 6.12 (`python3-pyqt6.qtpdf` on Debian) |
| boto3         | ≥ 1.26.76 (1.45.11 pinned) | AWS / S3-compatible SDK          |
| cryptography  | 51.0.1 pinned (48.0.1 on macOS) | Fernet credential encryption |
| keyring       | optional                   | Keep the credential key in the OS secret store |
| QtMultimedia  | optional                   | Audio and video preview (part of the PyQt6 wheel; `python3-pyqt6.qtmultimedia` on Debian) |
| awscrt        | optional                   | CRC32C and CRC64NVME upload checksums          |
| PyNaCl        | optional (1.6.2 pinned)    | Encrypted vaults                                |
| pyinstaller   | 6.22.3 pinned              | Binary packaging — installed by `requirements.txt`, used only by the build targets |

*Pinned* is the version in `requirements.txt`, which CI and the end-to-end
images run; CI also runs the newest PyQt6, boto3 and cryptography wheels, and a
set about as old as what distributions package (PyQt6 6.7). The PyQt6 wheels
need glibc 2.34 (Ubuntu 22.04, Debian 12) or macOS 14; on an older system use
the distribution's packages. macOS keeps cryptography 48, the last with wheels
for Intel Macs. The
.deb takes the distribution's `python3-pyqt6`, `python3-boto3` and
`python3-cryptography` with no minimum version. boto3 is exercised back to
1.26.76 by the end-to-end suite's old-SDK leg: an SDK too old to send
`IfNoneMatch`, `IfMatch` or `ChecksumType` gets the documented fallbacks
rather than a failed transfer.

## Building

`make` on its own lists every target. Each one delegates to the script below
it, so the two never disagree about how something is built; the version is
read from `__VERSION__` in `version.py` rather than repeated anywhere.

Every artifact lands in `dist/`; `build/` only holds intermediate files.

```bash
make all          # everything this host can build (see below)
make deb          # this machine's architecture
make debs         # amd64 + arm64
make rpm          # noarch .rpm (Docker)
make appimage     # .AppImage for any x86-64 Linux (Docker)
make bin          # self-contained Linux binary
make win          # Windows .exe (Docker + Wine)
make win-installer  # Windows setup .exe: per-user or Program Files
make pkg          # universal macOS installer (on macOS)
make clean        # build/, dist/, caches, PyInstaller leftovers
```

### Everything: `make all`
On Linux it builds the Linux binary, the AppImage, the Windows `.exe`, both
`.deb`s and the `.rpm`. On macOS it builds the universal `s3duck.app`, `.pkg` and `.dmg`.
PyInstaller cannot cross-build for macOS, so a full release is one run on
each. Both runs list what they produced at the end.

### Debian / Ubuntu package
```bash
make deb                    # or: bash build_deb.sh
make deb-arm64              # explicit architecture (or: bash build_deb.sh arm64)
```
The only tool it needs is `dpkg-deb`, which every Debian/Ubuntu system has
(it is part of `dpkg`); the script stops if it is missing. Run the scripts
with `bash` rather than `./`: their `#!/bin/env bash` shebang only resolves on
a usr-merged filesystem. Output: `dist/s3duck_<version>_<arch>.deb`,
checkable with `make check-deb`

### Fedora / RHEL package
```bash
make rpm                    # or: bash build_rpm.sh
```
Built with Fedora's `rpmbuild` in a Fedora container pinned by digest, so the
host needs only Docker. It ships the same files as the `.deb`
(`tools/stage_payload.sh` stages both) and depends on the distribution's
`python3-pyqt6`, `qt6-qtsvg` and boto3. Output:
`dist/s3duck-<version>-1.fc43.noarch.rpm`.

### AppImage
```bash
make appimage               # or: bash build_appimage.sh
make check-appimage         # run it on Ubuntu 22.04 and Debian 13
```
One file for any x86-64 Linux with glibc 2.34 or newer. It is built on Debian
12 with every input pinned, as the Windows build is: the base image, the Debian
snapshot, CPython, the AppImage runtime, and the wheels in
`packaging/appimage/requirements.lock` (`make appimage-lock` after changing
`requirements.txt`). Output: `dist/s3duck-<version>-x86_64.AppImage`.

- **Inside** are CPython, the wheels and the files the `.deb` ships
  (`tools/stage_payload.sh`), run as plain Python. A PyInstaller program sets
  `LD_LIBRARY_PATH` for itself and for every program it starts, so a browser
  or a `credential_process` would load the bundle's libraries; here each
  library finds the others by relative path and nothing is exported.
- **Qt is cut down** to the modules and plugins the app uses
  (`packaging/appimage/bundle_qt.py`), and the XCB libraries a desktop may lack
  are added. Left to the system are glibc and its kin, OpenGL, X11, Wayland,
  fontconfig, D-Bus, PulseAudio and VA-API.
- **`keyring` and `awscrt`** are included, because nothing can be added to an
  AppImage later.
- **No libfuse2 is needed**: the runtime is the static one. Where FUSE is
  missing altogether, `--appimage-extract-and-run` starts it anyway.
- **`AppRun`** starts the window, or `s3duck_cli.py` when the first argument is
  `--cli` or the file was started through a link named `s3duck-cli`. The
  command a saved sync job copies names the AppImage itself.

### Linux binary (PyInstaller)
```bash
make bin                    # or, with the venv active: bash build_linux_bin.sh
```
`make bin` puts `.venv/bin` on PATH first, because `requirements.txt`
installs PyInstaller into the venv rather than onto the system PATH.

### macOS: app, installer, DMG
```bash
make macos                  # native-arch dist/s3duck.app
make pkg                    # universal app + dist/S3Duck-<version>-universal.pkg
make dmg                    # packs dist/s3duck.app into dist/S3Duck.dmg
```
`make pkg` needs a universal2 Python, i.e. the python.org installer, not
Homebrew's (`PYTHON=/Library/Frameworks/Python.framework/Versions/3.12/bin/python3`).
PyQt6-Qt6 and cffi publish no universal2 wheels, so it downloads both
architectures and fuses them with `delocate-merge`, in a separate venv under
`build/`. Set `PKG_SIGN_IDENTITY` to sign the installer. `make dmg` needs
`create-dmg` (`brew install create-dmg`).

### Windows binary
```bash
make win                    # from Linux, in Docker
```
Runs Windows Python and PyInstaller under Wine, in an image where everything
is pinned (base image digest, Debian snapshot, Python package hash, wheel
hashes in `packaging/windows/requirements.lock`). The build step itself has
no network access. After changing `requirements.txt`, refresh the lock with
`make win-lock`. On Windows itself, `build_win.cmd` from a prompt with
`pyinstaller` on PATH does the same.

### Windows installer
```bash
make win-installer          # dist/s3duck-<version>-setup.exe
```
The same pinned build, with the app as a folder instead of one self-unpacking
exe, wrapped by NSIS (`packaging/windows/installer.nsi`). The installer asks
who it is for:

- **Only me** — `%LOCALAPPDATA%\Programs\S3 Duck`, no administrator rights.
- **Anyone who uses this computer** — `Program Files\S3 Duck`.

An administrator gets one UAC prompt at start and both choices; a standard
user is not prompted and gets "only me". Unattended: `/S /CurrentUser` or
`/S /AllUsers`, optionally with `/D=C:\Folder` last. It adds a Start menu
shortcut (a desktop one is optional) and an entry under Installed apps;
uninstalling leaves settings and saved profiles alone.
