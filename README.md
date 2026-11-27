# omesh

A minimal, single-binary Rust compute-interconnected HTTP Range CDN and media edge mesh designed as the companion to [ostore](https://github.com/DavidMusk93/ostore).

- **Storage interconnection** is handled by `ostore`.
- **Compute & streaming edge interconnection** is handled by `omesh`: tiered HTTP Range media delivery (`ostore` CDN -> low-latency peer edge nodes -> local BitTorrent fallback) plus async compute job offload (e.g. lossless `ffmpeg -movflags +faststart` remuxing and archival).

## Architecture

```text
                      [ Player / HTTP Client ]
                                 |
                    GET /stream/{hash} (Range)
                                 v
                  +-----------------------------+
                  |     omesh (edge router)     |
                  +-----------------------------+
                     |           |             |
           L1/L3     |    L2     |     L4      |
        ostore CDN   |  peer     |  local BT   |
                     v           v             v
                 [ostore]   [peer omesh]  [bt daemon]
```

## Configuration

All configuration is via environment variables (see [`deploy/omesh.env.example`](deploy/omesh.env.example); never commit real tokens or private endpoints):

| Variable | Default | Meaning |
|---|---|---|
| `OMESH_NODE_ID` | `node-a` | Short identifier for this node |
| `OMESH_BIND` | `127.0.0.1:8767` | HTTP listen address |
| `OMESH_TOKEN` | (falls back to `OSTORE_TOKEN`) | Shared Bearer token for `/mesh/*` APIs |
| `OMESH_OSTORE_URL` | (unset) | `ostore` base URL for HTTP CDN reads & archival |
| `OMESH_OSTORE_TOKEN` | (falls back to `OSTORE_TOKEN`) | Bearer token for `ostore` |
| `OMESH_MEDIA_PREFIX` | `media` | Key prefix inside `ostore` (`{prefix}/{hash}.mp4`) |
| `OMESH_BT_URL` | (unset) | Optional local BitTorrent HTTP streaming daemon |
| `OMESH_BT_CACHE_DIR` | `/var/lib/omesh/cache` | Local BT cache directory for `faststart_archive` |
| `OMESH_WORK_DIR` | `/tmp/omesh-work` | Scratch directory for lossless `ffmpeg` remuxing |
| `OMESH_PEERS` | (empty) | Comma-separated `id=url` list of peer `omesh` nodes |

## Endpoints

| Method | Path | Auth | Description |
|---|---|---|---|
| `GET` | `/health` | No | Node health, active job count, and free disk bytes |
| `GET` | `/mesh/nodes` | Bearer | Fleet status and RTT snapshots of all peers |
| `GET` | `/mesh/probe/{hash}` | Bearer | Single-hop local probe used by peers |
| `POST` | `/mesh/jobs` | Bearer | Submit `faststart_archive`, `faststart_ostore`, or `bt_archive` job (`target: "auto" \| "local" \| "<peer>"`) |
| `GET` | `/mesh/jobs` | Bearer | List known compute jobs |
| `GET` | `/mesh/jobs/{id}` | Bearer | Inspect a single compute job |
| `GET` | `/api/check/{hash}` | Bearer | Tiered readiness check (`source: ostore \| peer:<id> \| local-bt \| miss`) |
| `GET` | `/stream/{hash}` | Bearer | Tiered HTTP Range streaming with `X-Omesh-Source` header |

## Build & Test

```bash
cargo fmt --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test
cargo build --release
```
