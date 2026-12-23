# SubsDump Silo Plugin

A [Silo](https://siloserver.org) plugin that fills missing subtitles from a
[SubsDump](https://github.com/D3lphi3r/SubsDump) archive and stores them as
Silo subtitle tracks.

On a schedule the plugin:

1. walks the Silo catalog (movies and episodes) via the plugin host,
2. for each media file, checks which configured subtitle languages are
   missing (via `GET /api/v2/subtitles/{media_file_id}`),
3. searches your SubsDump instance (by title, IMDB id and language),
4. downloads the subtitle content and uploads it through
   `POST /api/v2/subtitles/upload`.

The subtitles are stored in Silo's database as tracks shared with every
viewer — no files are written next to your media, and Silo's playback-time
subtitle syncing applies to them.

## Install

The plugin ships as a plain binary per platform. In Silo open
**Admin > Integrations > Plugins > Catalog > Install from a file**, choose
the binary matching your server's OS and architecture, and upload it.
Installed-from-file plugins show as *Unverified* and never auto-update;
upload a new version the same way to update.

Download the binaries and checksums from
[Releases](https://github.com/abidals/SubsDump-Silo-Plugin/releases).

## Configure

In the plugin's settings page:

| Setting | Meaning |
|---|---|
| SubsDump base URL | Your SubsDump instance URL, no trailing slash. The internal entrance URL works in-cluster. |
| Silo API key | A Silo API key (`sa_...`) allowed to read and upload subtitles (Admin > API keys). |
| Languages | Comma-separated names or codes to keep synced, e.g. `english,arabic`. |
| Max uploads per run | Safety cap per scheduled run (default 20). |

The sync task runs on a schedule (default: every 6 hours) which you can
change on the plugin's page under Admin > Integrations > Plugins.

## Build

Requires Go 1.26+.

```sh
go build -o dist/subsdump-subtitle-sync-linux-amd64 .
# cross-compile for other platforms:
GOOS=linux GOARCH=arm64 go build -trimpath -ldflags "-s -w" \
  -o dist/subsdump-subtitle-sync-linux-arm64 .
```

Run `./subsdump-subtitle-sync-<platform> manifest` to print the embedded
manifest (the binary stamps its own sha256 as the manifest checksum at
startup).

## License

MIT