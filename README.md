<img src="assets/icon.svg" width="64" height="64" alt="">

# pipebin

An HTTP relay for moving a file between two devices. Upload with `curl` or the web page to get a
one-time link; data streams through RAM and is never written to disk or logged.

## Usage

```sh
# upload with a random link; prints the link immediately
some-command | curl -T- https://pipe.example
curl --data-binary @file.tar.gz https://pipe.example

# upload to a chosen link: https://pipe.example/backup.tar.gz
curl -T- https://pipe.example/backup.tar.gz < file.tar.gz
curl -T backup.tar.gz https://pipe.example/      # curl appends the file name

# upload under a password: https://pipe.example/secret/<id> or https://pipe.example/secret/<name>
curl -T- https://pipe.example/secret/ < file.tar.gz
curl -T- https://pipe.example/secret/backup.tar.gz < file.tar.gz

# download (once)
curl https://pipe.example/backup.tar.gz > file.tar.gz
curl -OJ https://pipe.example/ab12
```

`curl` sends the request once the command produces output and checks the response between input
reads, so if the command pauses, the link appears on its next output or when it exits. When
`curl`'s output is piped or captured, pass `-N` to see the link before the upload finishes.

The web page at `/` uploads a file or pasted text and shows the link before the upload starts.
Its optional filename and password fields set the link just like the paths above. Browsers abort
stalled request bodies (Firefox after 30 seconds), so the page sends chunks of up to 32 MiB (at
most half the upload buffer) only when pipebin has room, waiting with empty requests while the
buffer is full. The progress bar tracks bytes sent. Keep the page open until it shows "Done";
closing it early abandons the upload (see below).

### Behaviour

- One downloader per upload. A second request during a transfer gets `409`; requests after it
  finishes get `404`. `HEAD` does not consume the upload.
- Uploads that fit in the buffer finish immediately and wait in RAM. Larger uploads block when
  the buffer fills until a downloader reads.
- If the upload and a downloader have not both started within the wait TTL, pipebin drops the
  upload and disconnects any active uploader. Once both are connected, a transfer with no data
  movement for the idle timeout is closed on both sides. If the downloader disconnects
  mid-transfer, the uploader is disconnected too; transfers cannot be resumed.
- If an uploader disconnects while the buffer is full, the link stays live until the wait TTL:
  its close is queued behind data the full buffer does not accept, and a web page closed between
  chunks leaves no open request. A downloader connecting in the meantime receives the buffered
  data and then a transfer error, never a file that looks complete.
- Link-preview bots (Slack, Discord, Telegram, WhatsApp, Signal, iMessage, etc.) get `403` and do
  not consume the upload.
- Upload paths are `/`, `/<name>`, `/<password>/`, and `/<password>/<name>`. Paths ending in `/`
  get a random ID; otherwise the upload path becomes the link. Names and passwords must be 1 to
  128 characters using letters, digits, and `. _ ~ -` (not `.` or `..`); invalid paths get `400`.
- Uploading to a chosen link that is already active gets `409`. The link is free again once that
  upload is downloaded, expires, or fails.
- Links without an active upload, including `/<password>/`, get `404`. There is no listing.
- Text and images are served inline; everything else is served as an attachment. Chosen links use
  their last path segment as the download filename; random links use the filename from the web
  page or `<id>.<ext>`, with the extension guessed from the content.

## Configuration

Each option is a flag and an environment variable; the flag takes precedence. Sizes accept bytes or
suffixes (`K`/`KiB` through `T`/`TiB` are 1024-based; `KB` through `TB` are 1000-based).

| Flag | Environment | Default | Meaning |
|---|---|---|---|
| `-listen` | `PIPEBIN_LISTEN` | `:8080` | Listen address. Serves HTTP/1.1 and h2c, or HTTP/1.1 and HTTP/2 with TLS. |
| `-base-url` | `PIPEBIN_BASE_URL` | | Base URL for generated links. When unset, links use the request `Host` and scheme (`X-Forwarded-Proto` from trusted proxies), and `Host` values with characters outside letters, digits, and `.-_:[]` get `400`. |
| `-trusted-proxies` | `PIPEBIN_TRUSTED_PROXIES` | | Comma-separated IPs or CIDRs trusted for `X-Forwarded-For` and `X-Forwarded-Proto`. |
| `-max-buffer` | `PIPEBIN_MAX_BUFFER` | `64MiB` | RAM buffer per upload (minimum `4KiB`). |
| `-max-active` | `PIPEBIN_MAX_ACTIVE` | `8` | Maximum live uploads; additional uploads get `503`. |
| `-max-memory` | `PIPEBIN_MAX_MEMORY` | `512MiB` | Total buffer memory reserved across uploads; uploads that do not fit get `503`. Must be at least `-max-buffer`. Counts pipe buffers only, not per-connection buffers. |
| `-max-size` | `PIPEBIN_MAX_SIZE` | `0` | Maximum upload size (`0` for unlimited). |
| `-wait-ttl` | `PIPEBIN_WAIT_TTL` | `10m` | Time allowed for both the upload and a downloader to start. |
| `-idle-timeout` | `PIPEBIN_IDLE_TIMEOUT` | `10m` | Closes transfers with no data movement for this duration (`0` disables it). Streams with long silent gaps, such as `tail -f log \| curl -T- ...`, will be cut unless you raise or disable it. |
| `-id-length` | `PIPEBIN_ID_LENGTH` | `4` | Minimum random ID length (at most `32`); grows when half the IDs and names of that length are in use. |
| `-tls-cert`, `-tls-key` | `PIPEBIN_TLS_CERT`, `PIPEBIN_TLS_KEY` | | PEM files for serving TLS. |
| | `PIPEBIN_UPLOAD_PASSWORDS` | | Comma-separated passwords. When set, uploads are only accepted under `/<password>/` or `/<password>/<name>`; downloads still work for anyone with a link. Links contain the password, so anyone with a link can also upload with it. |

Logs go to stderr with request metadata only: method, route, random ID, whether a password or
chosen name was used, bytes, duration, status, and client IP. Chosen names and passwords are
never logged.

## Reverse proxy (nginx)

Requires nginx 1.29.4 or later for `proxy_http_version 2`. nginx must disable request buffering
and speak HTTP/2 to pipebin; over HTTP/1.1 upstream, nginx stalls or drops uploads that return
the link before the body finishes. Set proxy and client body timeouts to at least the wait TTL
and idle timeout, since either side can sit idle that long.

Run pipebin with `PIPEBIN_LISTEN=127.0.0.1:8080` so it is only reachable through nginx, and set
`PIPEBIN_TRUSTED_PROXIES=127.0.0.1`. Because request paths and queries carry chosen names,
passwords, and upload tokens, disable the access log for this location (nginx's error log still
records the request line on upstream failures). `$host` omits the port; if nginx listens on a
non-default port, use `$http_host` or set `PIPEBIN_BASE_URL`.

```nginx
location / {
    proxy_pass http://127.0.0.1:8080;
    proxy_http_version 2;
    proxy_request_buffering off;
    proxy_buffering off;
    client_max_body_size 0;
    proxy_read_timeout 1h;
    proxy_send_timeout 1h;
    client_body_timeout 1h;
    access_log off;
    proxy_set_header Host $host;
    proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
    proxy_set_header X-Forwarded-Proto $scheme;
}
```

On NixOS with `recommendedProxySettings = true`, set `proxyPass` and put the directives from
`proxy_http_version` through `access_log` in `extraConfig` (the header directives are already
included). The location's `proxy_http_version 2` overrides any server-level `1.1` setting, and
HTTP/2 between clients and nginx is not required.

## Building

```sh
nix build            # ./result/bin/pipebin
nix develop -c go test ./...
```

The integration tests in `integration/` run pipebin behind nginx with curl, both provided by the
dev shell.
