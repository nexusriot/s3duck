# S3 Duck — Configuration

How to connect S3 Duck to your storage and tune it. For how things work
inside, see [DESIGN.md](DESIGN.md).

- [Profiles](#profiles)
- [Credential storage](#credential-storage)
- [Transfer settings](#transfer-settings)
- [Encrypted vaults](#encrypted-vaults)
- [Permissions some tools need on AWS](#permissions-some-tools-need-on-aws)
- [Command line](#command-line)
- [Where things are stored](#where-things-are-stored)

## Profiles

A profile is one account on one endpoint. Create it in the launcher (or import
it from `~/.aws/credentials`). Only the name, keys and, for anything other than
AWS, the URL are required.

| Field | Meaning |
|---|---|
| Name | Unique label shown in the launcher |
| Url | Endpoint URL, e.g. `https://minio.example.com:9000`. Leave empty for AWS |
| Region | e.g. `us-east-1`. A wrong region on AWS is corrected automatically |
| Bucket name | Optional: open this bucket directly (useful when the keys cannot list buckets). On AWS also an access point ARN or alias, or a directory bucket (`name--usw2-az1--x-s3`) |
| Access key / Secret key | The account's keys |
| Session token | For temporary (STS / SSO) credentials |
| Session expires | Expiry of temporary keys, e.g. `2026-09-02T18:30:00Z`. Blank for permanent keys |
| Credential process | Command that mints fresh keys, e.g. `aws configure export-credentials --profile prod --format process` |
| Assume role (ARN) | Role to assume with this profile's keys. Blank uses the keys as they are |
| Role external ID, session name, duration | Only if the role asks for them; duration is in seconds (900–43200) |
| MFA device | Serial or ARN. A one-time code is then asked for when the session starts |
| Public base URL | CDN or custom domain used for copied links, e.g. `https://cdn.example.com` |
| CloudFront distribution ID | Clear changed files from this distribution. Blank turns it off |
| CloudFront path map | Where key prefixes appear on the distribution, e.g. `site/ = /` |
| HTTP proxy | e.g. `http://proxy.corp:3128`. Blank connects directly |
| CA bundle | PEM file to trust for a private or self-signed certificate |
| Requester pays | Bill reads of requester-pays buckets to this account |
| No SSL check | Skip TLS verification. Prefer a CA bundle |
| Use path in config | Path-style addressing. Turn this on for MinIO and most self-hosted servers |
| Read-only | Block every write and delete made through this profile |
| Accent colour | Colour that marks this profile's window |

Typical setups:

- **AWS**: leave the URL empty and set the region and keys.
- **MinIO / Ceph / other self-hosted**: set the URL, the keys and **Use path in
  config**. Add a CA bundle if the server uses a self-signed certificate.
- **AWS SSO / assumed role**: set a **Credential process**. The keys are
  renewed on their own before they expire. A role can also be named in the
  profile itself, with or without an MFA device.

Launcher context menu: **Check profile** (proves the keys work), copy, edit,
delete, export/import (as a passphrase-encrypted bundle), sort by last used.

## Credential storage

Launcher context menu → **Credential storage…**. Credentials are always
encrypted. The encryption key is kept in one of three places:

| Mode | Where the key lives |
|---|---|
| Local (default) | In the settings file, next to the encrypted profiles |
| Keyring | In the OS secret store. Needs the optional `keyring` package |
| Passphrase | Sealed with a passphrase that is asked once per launch |

Switching modes keeps the existing profiles readable.

## Transfer settings

Tools → **Transfer settings…**. One set of settings shared by every profile,
except where it says otherwise:

- Jobs run at once (default 2, max 8), files transferred at once, connections
  per file
- Bandwidth limit (all transfers), and limits by time of day: one window
  per line as `HH:MM-HH:MM = KB/s` (`0` = unlimited; a window may run past
  midnight; the first line covering the current time wins, and the plain
  limit applies outside every line)
- Multipart part size, and the size above which multipart is used
- Store each file's modification time in the object's metadata (`mtime`, the
  key rclone uses; off by default). A download always gives the local file
  the object's modification time
- Folder upload: write a folder object only for empty folders (off by
  default: every folder gets one)
- Copy and move: keep each object's own encryption key (**per profile**, on by
  default). It costs a HEAD per object; switched off, an object under its own
  KMS key is re-encrypted with the bucket's default when copied
- Walk the subfolders of a large tree side by side (off by default; faster,
  a few more LIST requests)
- Slow down when the service answers `SlowDown` (off by default): paces all
  requests while the service is throttling
- Storage class, server-side encryption (SSE-S3 / SSE-KMS and KMS key) and
  checksum applied to uploads
- Upload rules by destination: storage class and tags picked by key, e.g.
  `archive/* -> class=GLACIER, tag:team=infra`
- Content-Type detection and an override table
- Entries loaded per listing
- Resumable uploads, automatic retry of transient failures
- Session log file, download verification, completion notifications

## Encrypted vaults

Tools → **Encrypted vault…** opens a prefix of the current bucket whose names
and contents are encrypted before they leave this machine. It needs the
optional `PyNaCl` package (`python3-nacl` on Debian and Ubuntu).

The format is rclone's `crypt`. For an existing rclone remote, give the same
password, second password (salt), file name encryption, directory name
encryption and name encoding; the defaults here are rclone's. `obfuscate`
names and `base32768` are not supported.

The password is never saved: only the vault's location and its name options
are. **Without the password the data cannot be recovered by anyone.**

## Permissions some tools need on AWS

| Tool | Permission besides the usual S3 ones |
|---|---|
| Bucket usage, totals without a listing | `cloudwatch:GetMetricData` (`cloudwatch:ListMetrics` optional) |
| Bucket usage, Size explorer, Find duplicates from an inventory report | Read access to the bucket the reports are delivered to |
| Access logs | Read access to the bucket the logs are delivered to |
| CloudFront invalidation | `cloudfront:CreateInvalidation` |
| Assumed role | `sts:AssumeRole` on that role (none for an MFA session without a role) |
| Directory buckets | `s3express:CreateSession`, and `s3express:ListAllMyDirectoryBuckets` to see them in the list |

## Command line

`s3duck-cli` uses the profiles saved by the app:

```bash
s3duck-cli profiles
s3duck-cli --profile NAME ls s3://bucket/prefix/
s3duck-cli --profile NAME cp -r ./photos s3://bucket/photos/
s3duck-cli --profile NAME sync ~/photos s3://bucket/photos/ --dry-run
s3duck-cli --profile NAME cp 's3://bucket/logs/*.gz' ./logs/
s3duck-cli --profile NAME mv -r ./outbox s3://bucket/inbox/
s3duck-cli --profile NAME sync s3://bucket/photos/ s3://backup/photos/ --delete
s3duck-cli --profile NAME jobs
s3duck-cli --profile NAME run photos --dry-run
s3duck-cli --profile NAME rm -r s3://bucket/tmp/ --dry-run
s3duck-cli --profile NAME du --breakdown s3://bucket/photos/
s3duck-cli --profile NAME presign s3://bucket/report.pdf --expires 12h
s3duck-cli --profile NAME cat s3://bucket/logs/app.log.gz | zcat | tail
s3duck-cli --profile NAME stat s3://bucket/report.pdf
s3duck-cli --profile NAME verify ~/photos s3://bucket/photos/
s3duck-cli --profile NAME verify --manifest photos-manifest.csv
s3duck-cli --profile NAME restore -r s3://bucket/archive/ --days 3 --tier Bulk
```

| Command | What it does |
|---|---|
| `profiles` | List the saved profiles |
| `ls [-r] [s3://bucket/prefix/]` | List buckets, or a prefix |
| `cp [-r] SOURCE… DESTINATION` | Copy local files up, objects down, or objects to another `s3://` location (server-side) |
| `mv [-r] SOURCE… DESTINATION` | The same, then delete each source whose copy succeeded |
| `sync SOURCE DESTINATION` | Make the destination match the source: local ↔ `s3://`, or `s3://` → `s3://` (server-side) |
| `jobs` | List the profile's [saved sync jobs](#saved-sync-jobs) |
| `run NAME [--dry-run] [--force]` | Run a saved sync job |
| `rm [-r] s3://…` | Delete objects. Asks first; with no terminal to ask on it refuses without `--force` |
| `du [--breakdown] [--bytes] [--save] s3://…` | Size and object count under a prefix, optionally per top-level folder |
| `presign s3://bucket/key [--expires TIME]` | Print a temporary download link (default 1h, at most 7d) |
| `cat s3://bucket/key…` | Write objects to standard output, unchanged |
| `stat s3://bucket/key…` | Size, headers, metadata, checksum, encryption, lock and restore state |
| `verify SOURCE DESTINATION` | Check by content that the destination holds everything in the source: a local file or folder against `s3://`, either way round |
| `verify --manifest FILE [s3://bucket/prefix/]` | Check a prefix against a manifest exported by the app (Tools → Export manifest…) |
| `restore [-r] s3://… [--days N] [--tier TIER]` | Ask for a readable copy of archived (Glacier) objects; the rest are skipped |

A saved profile brings the app's [Transfer settings](#transfer-settings)
with it: files at once, connections per file, part size and multipart
threshold, storage class, encryption, checksum, upload rules, Content-Type
table, bandwidth limit, resumable uploads and download verification.

<a id="saved-sync-jobs"></a>
**Saved sync jobs.** Set a sync up in the app (`Ctrl+E`), preview it, and press
**Save as job…**. The job keeps the folder, bucket and prefix, direction,
excludes, *delete extras* and *compare contents*. Tools → **Saved sync jobs…**
previews one again, deletes it, or copies the command that runs it:

```
0 2 * * *  s3duck-cli --profile backup run photos
```

- Jobs belong to a profile. They follow it when it is renamed (update your
  crontab then) and are deleted with it. Profile exports leave them out.
- What is saved is the settings, not the plan: each run compares both sides
  again and does not ask before deleting. As with `sync --delete`, a run that
  would delete an unusually large share of a side is refused without `--force`.
- A two-way job uses the same history as the window. Conflicts are left alone
  and printed, and the run exits with status 1 until they are resolved in the
  app.
- In a crontab `%` is special: write it as `\%` in a job or profile name.

**Symlinks.** A sync sends the file a symlink points to, but does not enter a
symlinked *folder*. It names each one it skipped, and leaves whatever the
bucket holds under that name alone, `--delete` included. Exclude the folder to
silence the message.

**Usage history.** `du --save` adds the figures to the history the app charts
under Tools → **Usage history…**, so a crontab line can keep it growing:

```
0 3 * * 1  s3duck-cli --profile backup du --save s3://archive/
```

It lists the whole prefix, one request per thousand objects, and takes no
wildcard or filter. Histories are files in `~/.config/s3duck/usage/`, which name
the folders counted; `S3DUCK_USAGE_DIR` moves them, and set to nothing turns
them off.

**Wildcards.** `*` and `?` in an `s3://` source match within the key, and
`*` also crosses `/`: `s3://bucket/logs/*.gz` takes `logs/a.gz` and
`logs/2024/b.gz`. Quote the argument, or the shell expands it against local
files first. A quoted local wildcard (`'out/*.csv'`) is expanded by the CLI;
an unquoted one works too, since `cp` and `mv` take several sources.

**Filters.** `--exclude PATTERN` and `--include PATTERN` on `cp`, `mv`,
`rm`, `sync`, `du`, `verify` and `restore` are globs matched against the path below the source
(`*.tmp` at any depth, `cache/` for a folder). Everything starts included
and the *last* rule that matches decides, as in aws-cli:
`--exclude '*' --include '*.jpg'` takes only the JPEGs. With `sync
--delete`, a file the rules leave out is not deleted either.

**Both sides remote.** `cp`, `mv` and `sync` between two `s3://` locations
of the same profile (the same or another bucket) are copies made by the
service; nothing is downloaded. A copy between two profiles is done in the
app.

**Folder markers.** `cp` and `mv` work on files: a zero-byte `folder/` object
is neither copied nor removed, so after `mv -r` a source that had markers
still shows as an empty folder. `rm -r` removes it.

**Verify.** Nothing is downloaded: local files are hashed and compared with
the digest the service stores. Each finding is one line: `mismatch`,
`missing` (not at the destination), `extra` (only there), or `unverified`
(same size, but the object has no digest to compare, as under SSE-KMS
without a checksum). The first two fail the run; `--strict` makes the other
two fail it as well. A run that finds nothing to check fails. A manifest is
compared by size and ETag from a listing.

**Restore.** The service charges for a restore and takes minutes to days; the
command only asks. Check with `--dry-run` first, and use `stat` to see when a
copy is ready. Asking again while one is running is not an error.

**JSON.** With `--json`, before or after the command, every command except
`cat` prints JSON Lines: one object per line, each with a `type`.

| `type` | From | Fields |
|---|---|---|
| `bucket`, `prefix`, `object` | `ls` | `name`, or `bucket` and `key`; objects also `size`, `modified`, `storage_class`, `etag` |
| `object` | `stat` | The same, plus headers, `metadata`, `checksum`, `encryption`, `restore`, … |
| `usage` | `du` | `scope` (`total`, `folder`, `direct`), `location`, `bytes`, `objects` |
| `link`, `profile` | `presign`, `profiles` | `url`, `expires_in`; `name`, `endpoint`, `region`, `read_only` |
| `result` | `cp`, `mv`, `sync`, `rm`, `verify`, `restore` | `action`, `status`, and `source` and `destination`, or `location`; `error` or `detail` |
| `summary` | The same commands, last | `total`, `failed`, `dry_run`, and counts of the command's own |
| `error` | Any, when the run stopped | `message`, `exit_status` |

`status` is `ok`, `failed`, `planned` (`--dry-run`) or `skipped`; for
`verify` it is `ok`, `error` or one of the findings above. Messages for
people still go to standard error.

```bash
s3duck-cli --profile NAME --json ls -r s3://bucket/ | jq -r 'select(.size > 1e9) | .key'
```

**Bandwidth.** The limit and its schedule come from Transfer settings, and a
run that lasts past the edge of a window follows the clock.

Without a saved profile, pass `--endpoint` (plus `--region`, `--path-style`,
`--no-verify-ssl` as needed). The keys then come from `AWS_ACCESS_KEY_ID`,
`AWS_SECRET_ACCESS_KEY` and optionally `AWS_SESSION_TOKEN`.

| Option / variable | Purpose |
|---|---|
| `--settings INI` | Read profiles from this settings file instead of the app's own |
| `sync --delete` | Also delete what the source no longer has |
| `sync --force` | With `--delete`, allow a run that would delete a large part of the destination |
| `sync --checksum` | Compare same-size files by content (ETag) instead of modification time. A file whose ETag cannot be reproduced — SSE-KMS or SSE-C, or a multipart upload at an unknown part size — counts as different and is transferred |
| `--exclude` / `--include PATTERN` | Glob filters, repeatable; the last matching rule wins |
| `cp` / `mv` / `rm` / `restore --dry-run` | Print what would be done and change nothing |
| `rm --force` | Delete without asking (needed from cron) |
| `-q` | Print only errors; with `--json`, leave out results that are `ok` or `skipped` |
| `--json` | Print JSON Lines |
| `verify --strict` | Also fail on `extra` and `unverified` |
| `S3DUCK_PASSPHRASE` | Passphrase for a passphrase-sealed store, for unattended runs (cron) |

`s3duck-cli --help` and `s3duck-cli COMMAND --help` list every option.

## Where things are stored

| What | Where |
|---|---|
| Settings and encrypted profiles | `~/.config/s3duck/s3duck.conf` (Linux), the registry `HKCU\Software\s3duck` (Windows), `~/Library/Preferences/com.s3duck.s3duck.plist` (macOS) |
| Session log | `~/.config/s3duck/s3duck.log` (rotated at 2 MB, can be turned off in Transfer settings) |
| Upload resume records | `~/.config/s3duck/uploads/` |
| Two-way sync state | `~/.config/s3duck/two_way/` |
| Large download in progress | `<file>.s3duckpart` and `<file>.s3duckpart.meta` next to the destination |

The full list, temporary files included, is in
[DESIGN.md](DESIGN.md#files-the-app-writes).
