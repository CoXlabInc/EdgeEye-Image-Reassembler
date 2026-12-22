# EdgeEye Image Reassembler

## Architecture

Two services communicate through **Redis** and receive LoRaWAN uplinks from Chirpstack v4 MQTT.

| Service | Language | Entrypoint | Role |
|---|---|---|---|---|
| `edgeeye_reassembler` | Python 3 | `post-processor/EdgeEye.py` | Image and video fragment reassembly |
| `mjpeg_streamer` | Node.js (ESM) | `mjpeg-streamer/app.js` | MJPEG HTTP streaming + composite + HTTP upload |
| `edgeeye_settings` | Node.js (ESM) | `management/server.mjs` | Settings UI and connection apply control on the private admin network |

## Run

```bash
docker compose --profile ssh-admin up -d --build
```

Set MQTT, profiles and uploads through `/settings`. Use the SSH tunnel or the authenticated external proxy described in README. Compose imports legacy `.env` values once. The settings volume is independent of Redis and supervisors switch workers by connection generation.

## Redis key conventions

| Pattern | Purpose |
|---|---|
| `PP:EdgeEye:*` | Reassembly state (buffer, state, missing blocks) |
| `ImageToRtsp:{devEui}:image` | Current in-progress image |
| `ImageToRtsp:{devEui}:image:last` | Last completed image |
| `ImageToRtsp:{devEui}:sense_time` | Sensor timestamp |
| `ImageToRtsp:{devEui}:det` | Latest detection data (set by Python on OBJDET) |
| `ImageToRtsp:{devEui}:det:last` | Detection data for last completed image |
| `ImageToRtsp:{devEui}:orientation` / `:orientation:last` | Current / last completed Snap orientation JSON in degrees; heading may be null |
| `ImageToRtsp:{devEui}:ext_triggered` / `:ext_triggered:last` | Current capture / last completed Snap external-trigger flag, string 0/1 |
| `ImageToRtsp:{devEui}:upload:ready` | Upload trigger metadata (set by Python, consumed by Node.js via GETDEL) |
| `ImageToRtsp:{devEui}:video:{id}` | Completed MP4 bytes; its `:upload:ready` key holds upload metadata |
| `ImageToRtsp:{devEui}:metadata:snap` / `:metadata:video` | Last completed capture metadata per media type, separate from upload consumption |
| `ImageToRtsp:{devEui}:sense_time:video` | Latest video capture time for dashboard discovery |
| `EdgeEye:updated:{devEui}` | Pub/Sub channel (`metadata:<JSON>` for early upload, `updated` for Snap progress/completion, `progress` for Video progress, `video:<id>` for completed MP4) |
| `EdgeEye:batch:queue` | Hash of batch queue reports by `{app}:{devEui}` for dashboard and approval ordering |
| `EdgeEye:batch:lease` | Current or recent batch grant JSON (`grant_id`, `issued`, `expires`, optional `result`) |
| `EdgeEye:batch:seen:{app}:{devEui}:{event}` | Batch uplink deduplication key with 20-minute TTL |
| `EdgeEye:batch:status` | Batch approval dashboard snapshot JSON (`{"devices":[...]}`) |
| `EdgeEye:updated:batch` | Pub/Sub channel (`batch` when the batch status snapshot changes) |

## Ports

| Service | Container | Host (default) |
|---|---|---|
| mjpeg_streamer | 8080 | 8083 |

## Protocol

When a packet format changes, tell the user that the User Manual needs to be updated to reflect the change.

### Uplink — Image Fragment (FPORT 1)

Header (9/11 bytes, plus 6 when ORIENTATION is present), followed by object detection or JPEG data:

| Offset | Size | Field | Description |
|---|---|---|---|---|
| 0 | 1 | **Flags** | Bitmask: `0x01`=first frag, `0x02`=last frag, `0x04`=sysv present, `0x10`=multi-uplink active, `0x20`=capture metadata payload, `0x40`=orientation |
| 1–5 | 5 | **Reassembly ID** | `tv_sec & 0xFFFFFFFFFF` (LE) |
| 6–8 | 3 | **Offset / Size** | First frag = total size; subsequent = data offset (LE) |
| 9–10 | 2 | **System Voltage** | mV (LE). Only if FLAG_SYSV (0x04) |
| after optional voltage | 6 | **Orientation** | First FPort 1 only: Roll/Pitch int16 LE, Heading uint16 LE, 0.01°; heading 0xFFFF = null |

Orientation is consumed before detections/JPEG and never advances JPEG offsets.
Stored/uploaded JSON uses degrees under `orientation`; core-provided Snap averages
are not averaged again. Preserve the first accepted orientation on retries, clear
current metadata for new transfers, and update `orientation:last` with `image:last`.
The dashboard's metadata dialog shows the orientation JSON. Uploads include these
fields in both early metadata and Snap data regardless of detection mode. FPort 6 does
not carry orientation. See README for Docker regression checks.

Frame type: first and last fragments use **CONFIRMED**; middle fragments use **UNCONFIRMED**.

Capture-flags bit `0x01` in the first `OBJDET` payload marks an external trigger. Parse it on both FPort 1 and FPort 6 and preserve the first accepted value across retries. A true flag follows the same `DET_UPLOAD_MODE` rules as detections and can trigger the early JSON upload on its own. When both are present, publish one early metadata event per capture. Uploads for normal captures report `ext_triggered: false`. Redis current/last keys store 0/1. Reset the current value for each new transfer and update `:last` with `image:last`.

### Uplink — MP4 Fragment (FPORT 6)

The same header and retransmission protocol applies to a single complete MP4 file, with a maximum size of 16,777,215 bytes. A first `FLAG_OBJDET` frame carries the same 11-byte detection entries as Snap; its bytes do not advance the MP4 cursor. Preserve detections in per-video completion metadata and upload them according to `DET_UPLOAD_MODE` (1/2 include with video; 3 DET-only first). The device must use a unique reassembly ID per transfer and send only one image or video at a time. The ID retains the image protocol's timestamp semantics. Completed video is stored and uploaded byte-for-byte; it is not shown in the MJPEG stream. For upload, the streamer extracts the first frame with ffmpeg and sends it as `video_thumbnail` in the same request (IOTOWN's `{videoField}_thumbnail` rule); if extraction fails, the video is uploaded alone.

### Uplink — Object Detection (FPORT 1 or 6, FLAG_OBJDET)

When `FLAG_OBJDET` (0x20) is set on the first fragment, the payload starts with a capture-flags byte after the optional voltage and orientation. It can be followed by zero or more detection entries. Each entry is 11 bytes:

| Offset | Size | Field | Description |
|---|---|---|---|
| 0–1 | 2 | x | Center X (0–65535 normalized) |
| 2–3 | 2 | y | Center Y (0–65535 normalized) |
| 4–5 | 2 | w | Width (0–65535 normalized) |
| 6–7 | 2 | h | Height (0–65535 normalized) |
| 8 | 1 | class | Class ID |
| 9–10 | 2 | score | Detection score (0–65535 normalized) |

This fragment does NOT advance the `received` reassembly cursor. Subsequent fragments carry image data as normal.

### Uplink — Failure Report (FPORT 2)

4 bytes: Category (1B), Sub-code (1B), System voltage (2B LE mV).

Categories: `FAIL_BOOT=0`, `FAIL_SNAP=1`, `FAIL_SEND=2`, `FAIL_EXT_TRIGGER=3`.
`FAIL_EXT_TRIGGER` means a retake triggered by an external contact signal.

### Downlink — Fragment Retransmission (FPORT 4)

- **5 bytes** (Reassembly ID only) → ACK, reassembly confirmed.
- **8 bytes** (Reassembly ID + 3B offset LE) → single offset retransmission.
- **11 bytes** (Reassembly ID + 3B start + 3B end) → range retransmission.

### Downlink — Configuration (FPORT 3)

6 bytes LE: Period (2B), Width (2B signed, negative = hMirror), Height (2B signed, negative = vFlip).

### Downlink — Add Secondary Sessions (FPORT 5)

Adds up to 2 extra LoRaWAN sessions: Reassembly ID (5B) + Session0 DevAddr/NwkSKey/AppSKey (36B) + optional Session1 (36B).

### HaLow Batch Control (FPort 7)

All fields are unsigned little-endian. The 16-byte common uplink contains
type (1B), flags (1B), pending capture count (2B), pending media bytes (8B),
and oldest capture age seconds (4B). Flags bit 0 indicates a validated queue.
All other flag bits are zero. Empty and unknown queues have zero count, bytes
and age. A populated queue with unknown age uses `0xFFFFFFFF`.

Type 1 is queue status. Type 2 appends the grant ID (8B) and result (1B),
for 25 bytes total. Results are 0 complete, 1 expired, 2 association failure,
3 HTTP failure, 4 local failure and 5 interrupted. The confirmed 17-byte
grant downlink uses type 3, grant ID (8B), UTC approval seconds (4B), and
UTC VS power-off deadline seconds (4B).

### Port summary

| Port | Direction | Name |
|---|---|---|
| 1 | Up | Image fragment |
| 1 | Down | Reset (placeholder) |
| 2 | Up | Failure report |
| 2 | Down | Trigger snap (not implemented) |
| 3 | Down | Configuration (Period, Width, Height) |
| 4 | Down | Fragment retransmission request |
| 5 | Down | Add secondary sessions |
| 6 | Up | MP4 fragment |
| 7 | Up | HaLow queue status and batch result |
| 7 | Down | HaLow batch grant |

## EdgeEye.py key behavior

- `asyncio` + `paho-mqtt` blocking callbacks bridged via `asyncio.run_coroutine_threadsafe()`
- Per-device `asyncio.Lock` ensures sequential processing
- Fragment reassembly: `redis SETRANGE` writes to buffer
- Gap detection → `missing_blocks` tracking → automatic retransmission request
- Downlink expiry: 60–70 seconds (random 0–10s offset)

## Build / Deploy

- Docker build only. No local npm/pip test runners, linters, or type checkers.
- `Dockerfile-reassembler` base: `python:3-alpine` (pip deps: redis, pillow, numpy, pyjwt, paho-mqtt)
- `Dockerfile-streamer` base: `node:22-alpine` (apk: fonts, ffmpeg; npm deps: commander, sharp, redis)
- MJPEG streamer requires `--experimental-json-modules` flag (in `package.json` `start` script)

## Caveats

- `.env` is `.gitignore`d. Update `.env.template` when adding new variables.
- `DEVICE_PROFILES` lists ChirpStack Device Profile UUIDs with per-profile extra session counts (0–2). Use dedicated EdgeEye profiles to filter unrelated traffic.
- Streamer's `sharp` uses `failOn: 'none'` mode (renders partial JPEGs).
- Partial images are stored in Redis during reassembly, so the streamer shows real-time progress.
