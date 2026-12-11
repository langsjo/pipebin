<img src="assets/icon.svg" width="64" height="64" alt="">

# pipebin

A small HTTP relay for moving a file between two devices. The uploader pipes data in with `curl`
or the web page and gets a link back; one downloader fetches it. Data is streamed through RAM only
and is never written to disk or logged. Each upload can be downloaded once.

## Usage

```sh
# upload from stdin or a file; prints the link immediately
some-command | curl -T- https://pipe.example
curl -T- https://pipe.example < file.tar.gz
curl --data-binary @file.tar.gz https://pipe.example

# upload into a password namespace; the link becomes https://pipe.example/<password>/<id>
curl -T- https://pipe.example/secret < file.tar.gz

# download (once)
curl https://pipe.example/ab12 > file.tar.gz
curl -OJ https://pipe.example/ab12
```

curl sends the request once the command produces output, and reads the response only between
reads of its input: if the command pauses, the link appears with its next output or when it ends.
When curl's output is piped or captured instead of shown on a terminal, add `-N` to see the link
before the upload finishes.

The web page at `/` uploads a picked file or pasted text and shows the link before the upload
starts. Keep the page open until it shows "done". `/<password>/` shows the same form plus
a list of uploads in that namespace that are still waiting for a downloader.

### Behaviour

- One downloader per upload. A second request while a transfer runs gets `409`; requests after it
  finished get `404`. `HEAD` does not consume the upload.
- Uploads that fit in the per-upload buffer finish right away and wait in RAM. Larger uploads block
  once the buffer is full until a downloader reads.
- If no downloader arrives within the wait TTL, the upload is dropped and a still-running uploader
  is disconnected. If the downloader disconnects mid-transfer, the uploader is disconnected too;
  there is no resume.
- Link-preview bots (Slack, Discord, Telegram, WhatsApp, Signal, iMessage, ...) get `403` and do not
  consume the upload.
- Text and images are served inline, everything else as an attachment. Uploads from curl are named
  `<id>.<ext>`, with the extension guessed from the content.
- `/` uploads without a password. In `/<password>` the first path segment is always the password,
  so `curl -T file https://pipe.example` uploads into the namespace `file`.

## Configuration

Each option is a flag and an environment variable; the flag wins. Sizes accept bytes or suffixes
(`K`, `M`, `G`, `T` and `KiB`... are 1024-based, `KB`, `MB`... are 1000-based).

| Flag | Environment | Default | Meaning |
|---|---|---|---|
| `-listen` | `PIPEBIN_LISTEN` | `:8080` | Listen address. Plain HTTP/1.1 and h2c, or HTTP/1.1 and HTTP/2 with TLS. |
| `-base-url` | `PIPEBIN_BASE_URL` | | Base for generated links. Without it, links use the request `Host` and the scheme (`X-Forwarded-Proto` from trusted proxies). |
| `-trusted-proxies` | `PIPEBIN_TRUSTED_PROXIES` | | Comma-separated IPs/CIDRs whose `X-Forwarded-For`/`X-Forwarded-Proto` are trusted. |
| `-max-buffer` | `PIPEBIN_MAX_BUFFER` | `64MiB` | RAM buffer per upload. |
| `-max-active` | `PIPEBIN_MAX_ACTIVE` | `8` | Maximum live uploads; further uploads get `503`. |
| `-max-memory` | `PIPEBIN_MAX_MEMORY` | `512MiB` | Total buffer reservation across uploads; an upload whose buffer does not fit gets `503`. Must be at least `-max-buffer`. |
| `-max-size` | `PIPEBIN_MAX_SIZE` | `0` | Maximum upload size; `0` is unlimited. |
| `-wait-ttl` | `PIPEBIN_WAIT_TTL` | `10m` | Time an upload waits for a downloader. |
| `-id-length` | `PIPEBIN_ID_LENGTH` | `4` | Minimum ID length; grows when half the IDs of that length are in use. |
| `-tls-cert`, `-tls-key` | `PIPEBIN_TLS_CERT`, `PIPEBIN_TLS_KEY` | | Serve TLS from these PEM files. |
| | `PIPEBIN_UPLOAD_PASSWORDS` | | Comma-separated. When set, uploads are only accepted to `/<one of these>`; downloads still work for anyone with a link. |

Logs go to stderr and contain request metadata only: method, ID, whether a namespace was used,
bytes, duration, status and client IP.

## Reverse proxy

### nginx

nginx must stream the request body to pipebin and speak HTTP/2 to it; with HTTP/1.1 to the upstream,
nginx stalls or drops uploads that receive the link before the body is sent. The proxy and client
body timeouts must be at least the wait TTL, since an uploader can sit idle until a downloader
arrives. Run pipebin with `PIPEBIN_TRUSTED_PROXIES=127.0.0.1`.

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
    proxy_set_header Host $host;
    proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
    proxy_set_header X-Forwarded-Proto $scheme;
}
```

On NixOS with `recommendedProxySettings = true`, set the location's `proxyPass` and put the
directives from `proxy_http_version` to `client_body_timeout` in its `extraConfig`; the header
directives come from the recommended settings. The location's `proxy_http_version 2` overrides the
`1.1` that other settings may set at the server level, and HTTP/2 between clients and nginx is not
required.

### Caddy

```caddyfile
pipe.example {
    reverse_proxy 127.0.0.1:8080 {
        flush_interval -1
    }
}
```

Measured with Caddy 2.11.9: file uploads, large uploads with backpressure and early links work.
An uploader that waited 70 s for a downloader got a truncated response (curl exit 18) although the
download completed; the nginx setup above does not have this problem.

## Building

```sh
nix build            # ./result/bin/pipebin
nix develop -c go test ./...
```

The integration tests in `integration/` run the binary behind a real nginx and use the real curl;
both come from the dev shell.
