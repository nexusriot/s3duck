# S3 Duck — Configuration

How to connect S3 Duck to your storage and tune it. For how things work
inside, see [DESIGN.md](DESIGN.md).

- [Profiles](#profiles)
- [Credential storage](#credential-storage)
- [Transfer settings](#transfer-settings)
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
| Bucket name | Optional: open this bucket directly (useful when the keys cannot list buckets) |
| Access key / Secret key | The account's keys |
| Session token | For temporary (STS / SSO) credentials |
| Session expires | Expiry of temporary keys, e.g. `2026-09-02T18:30:00Z`. Blank for permanent keys |
| Credential process | Command that mints fresh keys, e.g. `aws configure export-credentials --profile prod --format process` |
| Public base URL | CDN or custom domain used for copied links, e.g. `https://cdn.example.com` |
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
  refreshed when they expire (Tools → Refresh credentials).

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

Tools → **Transfer settings…**. One set of settings shared by every profile:

- Jobs run at once (default 2, max 8), files transferred at once, connections
  per file
- Bandwidth limit (all transfers)
- Multipart part size, and the size above which multipart is used
- Storage class, server-side encryption (SSE-S3 / SSE-KMS and KMS key) and
  checksum applied to uploads
- Upload rules by destination: storage class and tags picked by key, e.g.
  `archive/* -> class=GLACIER, tag:team=infra`
- Content-Type detection and an override table
- Entries loaded per listing
- Resumable uploads, automatic retry of transient failures
- Session log file, download verification, completion notifications

## Command line

`s3duck-cli` uses the profiles saved by the app:

```bash
s3duck-cli profiles
s3duck-cli --profile NAME ls s3://bucket/prefix/
s3duck-cli --profile NAME cp -r ./photos s3://bucket/photos/
s3duck-cli --profile NAME sync ~/photos s3://bucket/photos/ --dry-run
```

Without a saved profile, pass `--endpoint` (plus `--region`, `--path-style`,
`--no-verify-ssl` as needed). The keys then come from `AWS_ACCESS_KEY_ID`,
`AWS_SECRET_ACCESS_KEY` and optionally `AWS_SESSION_TOKEN`.

| Option / variable | Purpose |
|---|---|
| `--settings INI` | Read profiles from this settings file instead of the app's own |
| `sync --delete` | Also delete what the source no longer has |
| `sync --force` | With `--delete`, allow a run that would delete a large part of the destination |
| `sync --exclude PATTERN` | Glob to leave out (repeatable) |
| `-q` | Print only errors |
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
