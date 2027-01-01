# S3Duck 🦆

Simple cross-platform GUI client for S3-compatible object storage (AWS S3,
MinIO, Ceph, and others). Linux, macOS and Windows.

![A bucket with two uploads running at once](resources/screenshots/screenshot.png)

## Features

- **Profiles** — several accounts with encrypted credentials, read-only
  profiles, temporary (STS/SSO) keys that renew themselves, assumed roles
  with MFA, import from
  `~/.aws/credentials`, export/import between machines
- **Browse** — buckets and prefixes as folders, location tabs, dual pane
  (`F3`) against a local folder or another profile, thumbnails, bookmarks,
  quick filter, recursive search, saved searches
- **On AWS** — access points and S3 Express directory buckets, CloudFront
  invalidation of changed files
- **Transfer** — upload, download, copy, move and rename, with drag-and-drop,
  resumable multipart transfers, parallel jobs, pause/resume, bandwidth
  limit, overwrite protection and checksum verification
- **Transfer queue** — shows why a waiting job waits, can be reordered
  (Run next), survives a restart, retries failures, keeps a history
- **Sync** — one-way or two-way with a local folder, to another profile, or
  a watched folder on an interval; always previewed as a plan first
- **Objects** — preview (images, text, PDF, audio/video, and CSV, TSV or JSON
  Lines as a table you can sort and filter), look inside a ZIP and take out
  single files without downloading it, edit in place or in an external
  app, metadata, tags, storage class, Glacier restore, versions,
  point-in-time restore, Object Lock, ACLs, SSE-C, presigned links and
  upload forms, bulk edits of metadata, ACL, legal hold and retention, a
  browser for old versions and deleted objects
- **Encrypted vault** — a prefix encrypted on your machine, names included, in
  rclone's `crypt` format
- **Buckets** — lifecycle, CORS, policy, encryption, website, Block Public
  Access, a health check that reports on all of it at once, logging, usage
  reports with cost estimate, a history that charts
  which folders grew, size explorer,
  duplicate finder, lifecycle rule preview, access logs, inventory reports, S3 Batch Operations, incomplete
  upload cleanup
- **Saved sync jobs** — set a sync up and preview it once, save it under a
  name, then repeat it from the window or with `s3duck-cli run NAME`
- **Command line** — `s3duck-cli` for `ls`, `cp`, `mv`, `rm`, `sync`, `run`,
  `du`, `presign`, `cat`, `stat`, `verify` and `restore` with the same
  profiles and transfer settings, for cron; `--json` for scripts

Every feature in detail: [docs/DESIGN.md](docs/DESIGN.md). Planned work:
[ROADMAP.md](ROADMAP.md).

## Install

Pre-built packages (`.deb`, `.rpm`, `.AppImage`, Windows installer, macOS
`.pkg`) are on the
[releases page](https://github.com/nexusriot/s3duck/releases/latest).

The AppImage runs on any x86-64 Linux desktop from about 2022 on (Ubuntu 22.04,
Debian 12), with nothing to install: make it executable and start it. `--cli`
makes it the command-line tool, and so does a link named `s3duck-cli`:

```bash
chmod +x s3duck-*-x86_64.AppImage
./s3duck-*-x86_64.AppImage
./s3duck-*-x86_64.AppImage --cli --help
```

From source on Debian/Ubuntu:

```bash
sudo apt install python3-boto3 python3-cryptography python3-pyqt6 \
                 python3-pyqt6.qtsvg python3-pyqt6.qtpdf
python3 s3duck.py
```

Or in a virtualenv (Python ≥ 3.10, on Ubuntu 22.04, Debian 12, macOS 14 or
newer):

```bash
make venv
make run
```

Optional: `keyring` (credential key in the OS secret store), `awscrt`
(CRC32C/CRC64NVME checksums), `PyNaCl` (encrypted vaults), QtMultimedia
(audio/video preview).

## Configuration

Create a profile in the launcher with the endpoint URL (empty for AWS),
region, access key and secret. For MinIO and most self-hosted servers, also
tick **Use path in config** (path-style addressing). Profiles can also be
imported from `~/.aws/credentials`.

Settings and encrypted profiles live in `~/.config/s3duck/` (Linux), the
registry (Windows) or `~/Library/Preferences/` (macOS).

All profile fields, credential storage, transfer settings and `s3duck-cli`:
[docs/CONFIGURE.md](docs/CONFIGURE.md).

## Development

```bash
make            # list every target
make test       # unit suite (offline)
make e2e-all    # end-to-end suites against a throwaway MinIO (Docker)
make all        # every package this host can build, into dist/
```

Architecture, test suites and build details: [docs/DESIGN.md](docs/DESIGN.md).

## License

See [LICENSE](LICENSE). © 2022–2026 [Vladislav Ananev](https://github.com/nexusriot)
