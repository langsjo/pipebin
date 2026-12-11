<img src="assets/icon.svg" width="64" height="64" alt="">

# pipebin

A small HTTP relay for moving a file between two devices. The uploader pipes data in with `curl`
or the web page and gets a link back; one downloader fetches it. Data is streamed through RAM only
and is never written to disk or logged. Each upload can be downloaded once.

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

curl sends the request once the command produces output, and reads the response only between
reads of its input: if the command pauses, the link appears with its next output or when it ends.
When curl's output is piped or captured instead of shown on a terminal, add `-N` to see the link
before the upload finishes.

The web page at `/` uploads a picked file or pasted text and shows the link before the upload
starts. Its optional filename and password fields choose the link the same way as the paths above.
It sends the data in chunks of up to 32 MiB (at most half the upload's buffer), each only once
pipebin has room for it, because browsers abort a request whose body cannot be sent for a while
(Firefox after 30 seconds). While the buffer is full, the page waits for room with requests that
carry no data. Its progress counts the bytes pipebin has accepted. Keep the page open until it shows
"done"; a page closed earlier leaves an upload that ends like a vanished uploader, below.

### Behaviour

- One downloader per upload. A second request while a transfer runs gets `409`; requests after it
  finished get `404`. `HEAD` does not consume the upload.
- Uploads that fit in the per-upload buffer finish right away and wait in RAM. Larger uploads block
  once the buffer is full until a downloader reads.
- If the upload and a downloader have not both started within the wait TTL, the upload is dropped
  and a still-running uploader is disconnected. Once both are attached, a transfer in which no data
  moves for the idle timeout is closed on both sides. If the downloader disconnects mid-transfer,
  the uploader is disconnected too; there is no resume.
- An uploader that disappears while the buffer is full goes unnoticed: its connection close is
  queued behind data that the full buffer does not accept. The upload keeps its link until the
  wait TTL, or the idle timeout once a downloader is attached. A downloader that starts in the
  meantime receives the buffered data and then a transfer error, never a complete-looking file.
- Link-preview bots (Slack, Discord, Telegram, WhatsApp, Signal, iMessage, ...) get `403` and do not
  consume the upload.
- Upload paths are `/`, `/<name>`, `/<password>/` and `/<password>/<name>`. A path ending in `/`
  gets a random ID; otherwise the upload path is the link. Names and passwords are 1 to 128
  characters of letters, digits and `. _ ~ -`, other than `.` and `..`; other paths get `400`.
- A chosen link that a live upload already holds gets `409`. It is free again once that upload is
  downloaded, expires or fails.
- Links with no upload behind them, including `/<password>/`, get `404`. There is no listing.
- Text and images are served inline, everything else as an attachment. A chosen link's last
  segment is the download filename; random links use the web page's file name or `<id>.<ext>`,
  with the extension guessed from the content.

## Configuration

Each option is a flag and an environment variable; the flag wins. Sizes accept bytes or suffixes
(`K`, `M`, `G`, `T` and `KiB`... are 1024-based, `KB`, `MB`... are 1000-based).

| Flag | Environment | Default | Meaning |
|---|---|---|---|
| `-listen` | `PIPEBIN_LISTEN` | `:8080` | Listen address. Plain HTTP/1.1 and h2c, or HTTP/1.1 and HTTP/2 with TLS. |
| `-base-url` | `PIPEBIN_BASE_URL` | | Base for generated links. Without it, links use the request `Host` and the scheme (`X-Forwarded-Proto` from trusted proxies), and requests whose `Host` has characters other than letters, digits and `.-_:[]` get 400. |
| `-trusted-proxies` | `PIPEBIN_TRUSTED_PROXIES` | | Comma-separated IPs/CIDRs whose `X-Forwarded-For`/`X-Forwarded-Proto` are trusted. |
| `-max-buffer` | `PIPEBIN_MAX_BUFFER` | `64MiB` | RAM buffer per upload; at least `4KiB`. |
| `-max-active` | `PIPEBIN_MAX_ACTIVE` | `8` | Maximum live uploads; further uploads get `503`. |
| `-max-memory` | `PIPEBIN_MAX_MEMORY` | `512MiB` | Total buffer reservation across uploads; an upload whose buffer does not fit gets `503`. Must be at least `-max-buffer`. Covers pipe buffers only, not per-connection buffers. |
| `-max-size` | `PIPEBIN_MAX_SIZE` | `0` | Maximum upload size; `0` is unlimited. |
| `-wait-ttl` | `PIPEBIN_WAIT_TTL` | `10m` | Time an upload and a downloader have to both start. |
| `-idle-timeout` | `PIPEBIN_IDLE_TIMEOUT` | `10m` | Closes a transfer in which no data moves for this long; `0` disables it. Inputs with long silent gaps, such as `tail -f log \| curl -T- ...`, are cut unless it is raised or disabled. |
| `-id-length` | `PIPEBIN_ID_LENGTH` | `4` | Minimum random ID length, at most `32`; grows when half the IDs and names of that length are in use. |
| `-tls-cert`, `-tls-key` | `PIPEBIN_TLS_CERT`, `PIPEBIN_TLS_KEY` | | Serve TLS from these PEM files. |
| | `PIPEBIN_UPLOAD_PASSWORDS` | | Comma-separated. When set, uploads are only accepted to `/<one of these>/` and `/<one of these>/<name>`; downloads still work for anyone with a link. Links contain the password, so anyone with a link can also upload with it. |

Logs go to stderr and contain request metadata only: method, random ID, whether a password or a
chosen name was used, bytes, duration, status and client IP. Chosen names and passwords are not
logged.

## Reverse proxy (nginx)

nginx 1.29.4 or later is required for `proxy_http_version 2`. nginx must stream the request body
to pipebin and speak HTTP/2 to it; with HTTP/1.1 to the upstream,
nginx stalls or drops uploads that receive the link before the body is sent. The proxy and client
body timeouts must be at least the wait TTL and the idle timeout, since either side can sit idle
that long. Request paths and queries carry chosen names, passwords and upload tokens, so the access
log is off for this location; nginx's error log still records the request line when the upstream
fails. Run pipebin with `PIPEBIN_LISTEN=127.0.0.1:8080` so it is only reachable through nginx, and
`PIPEBIN_TRUSTED_PROXIES=127.0.0.1`. `$host` carries no port; if nginx listens on a non-default
port, use `$http_host` or set `PIPEBIN_BASE_URL`.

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

On NixOS with `recommendedProxySettings = true`, set the location's `proxyPass` and put the
directives from `proxy_http_version` to `access_log` in its `extraConfig`; the header
directives come from the recommended settings. The location's `proxy_http_version 2` overrides the
`1.1` that other settings may set at the server level, and HTTP/2 between clients and nginx is not
required.

## Building

```sh
nix build            # ./result/bin/pipebin
nix develop -c go test ./...
```

The integration tests in `integration/` run the binary behind a real nginx and use the real curl;
both come from the dev shell.
