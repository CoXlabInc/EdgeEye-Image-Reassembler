# EdgeEye Image Reassembler

This project is a reference bridge for integrating [EdgeEye](https://www.coxlab.kr/products/edgeeye/) (a LoRaWAN camera) with [Chirpstack](https://www.chirpstack.io/) v4. It reassembles fragmented image data received via Chirpstack MQTT, provides MJPEG streaming, and supports automatic image uploads.

## Features

- **EdgeEye Integration**: Implements the communication protocol for EdgeEye LoRaWAN cameras.
- **Chirpstack v4 Support**: Connects to Chirpstack MQTT and filters traffic by Device Profile ID.
- **Image Reassembly**: Reconstructs fragmented data into complete JPEG images.
- **MJPEG Streaming**: Provides real-time visual progress and the latest completed images via HTTP.
- **Automatic Upload**: Optionally POSTs completed media and device failure reports to an HTTP endpoint.

## HaLow batch approval (FPort 7)

The Reassembler accepts batch queue status and results from ChirpStack
application uplinks for configured EdgeEye profiles. A nonempty queue report
can receive a confirmed batch grant through the device's Class A receive
windows. The optional ChirpStack device tag `batch_priority` (default 0) sets
the first order, followed by reported pending bytes, oldest queued capture,
and application/device ID. A device needs a fresh status after each grant.

The worker stores the active grant, queue reports and event deduplication in
Redis using atomic Lua updates. A matching application, device and grant ID
can release the slot after VS power-off. A fresh queue report from the device
holding the active grant implicitly returns that grant and increments that
device's weight. Weight is reset by a matching result uplink. The next grant is
chosen by lower weight, higher `batch_priority`, more pending bytes, older
capture, then application and device ID. Absent a result or implicit return,
the worker waits for the power-off deadline plus five seconds. The device
uploads queued media directly to its own HaLow endpoint. Compose persists
Redis with AOF in the `redis-data` volume so an active grant survives
container restarts; an external Redis must provide equivalent persistence.

The 16-byte status and 25-byte result use the queue fields and result suffix
in the [protocol table](AGENTS.md#halow-batch-control-fport-7). The 17-byte
grant expires for delivery 15 seconds after issuance. A 300-second Batch
upload wake fits inside its 320-second lease. The MCU and Duo must support
the same lease duration as the Reassembler.

The Reassembler publishes the current batch queue and grant status in Redis
for the dashboard's **HaLow Image Batch Upload Status** table. The table shows
recent queue reports and the current or recent grant device, with `Waiting`, `Uploading`,
`Completed` and `Expired` states. Queue reports expire after 20 minutes; a
grant without a matching result expires at the power-off deadline plus five
seconds.

## Failure Reports (FPORT 2)

Reports contain exactly 4 bytes: category (1B), sub-code (1B), and system
voltage (2B little-endian mV). Invalid lengths are logged and ignored.

| Category | Sub-codes decoded by the reassembler |
|---|---|
| `0x00` Boot | `0x02` SRAM self-test, `0x03` Snap timeout |
| `0x01` Capture | `0x00` Memory, `0x21`–`0x27` detailed Snap/Video capture errors on LoRaWAN and HaLow |
| `0x02` Send | `0x02` Busy, `0x03` USB interrupt, `0x04` external trigger, `0x30`/ `0x31`/ `0x33`/ `0x34` HaLow setup, network, HTTP and local processing errors, `0xFF` HaLow completion timeout |
| `3` External trigger | Retake triggered by an external contact signal; raw sub-code is logged |

Logs include numeric codes and voltage. Older capture and send codes are also decoded. Unknown codes remain visible.
Send failures release virtual sessions except for Busy (`2`), which keeps
the current transfer's sessions. Invalid reports do not release sessions.

The reassembler requests MQTT QoS 2 for the application uplink and any configured
gateway topics. The delivery QoS is the lower of the published QoS and the broker's
granted subscription QoS.

## Prerequisites

- Docker and Docker Compose
- Chirpstack v4 (MQTT Broker)
- Redis (included in Docker Compose)

## Setup

Clone the repository and open its directory.

```sh
git clone https://github.com/CoXlabInc/EdgeEye-Image-Reassembler.git
cd EdgeEye-Image-Reassembler
```

### SSH access without an existing proxy

Start the bundled proxy and services.

```sh
docker compose --profile ssh-admin up -d --build
```

Open the tunnel from your workstation (including PowerShell or Windows Terminal).

```sh
ssh -N -L 127.0.0.1:8084:127.0.0.1:8084 user@remote-host
```

Keep the SSH session open while using [Settings](http://127.0.0.1:8084/settings).
The bundled proxy publishes port 8084 on the server's loopback address.
Use this configuration on a host where local access is trusted.

### Access through an existing Docker proxy

Start the services with `docker compose up -d --build`. Connect the proxy to
the project's `admin` network. For a project named `edgeeye`, use
`docker network connect edgeeye_admin YOUR_PROXY_CONTAINER`.

| Routes | Upstream | Configuration |
|---|---|---|
| `/settings`, `/settings/*`, `/api/settings`, `/api/settings/*` | `http://edgeeye_settings:8081` | Require administrator authentication on all four routes. Overwrite `X-Forwarded-Host` and `X-Forwarded-Proto` with the public host (including any port) and scheme. |
| Remaining dashboard and media routes | `http://mjpeg_streamer:8080` or existing data upstream | Set `X-EdgeEye-Settings: 1` for the dashboard link and disable response buffering for SSE and MJPEG. |

Keep the settings service on the private Docker network. The standalone viewing
port 8083 remains available and does not serve settings.

### Apply settings

Enter the MQTT broker and at least one ChirpStack device profile to enable
reception. Virtual sessions also require access to the Gateway Bridge's raw
uplink topics and a DevAddr prefix outside your network's NetID range.

**Apply** updates uploads and storage for new work immediately. When connection
settings change, the page asks for confirmation, checks the connections, and
restarts the affected workers. If a check or startup fails, the previous
connection settings remain in effect or are restored. Upload and storage
changes stay active.
Switching Redis leaves in-progress transfers and dashboard data in the previous
Redis. The settings page remains available during reconnects.

New installs need no `.env`. For upgrades, keep the existing `.env` during the
first start so the service can import it. [.env.template](.env.template)
documents the legacy inputs. The `settings-data` volume persists settings
independently of Redis. Retain it when recreating containers.

New Save folders are relative to the host's `./saved_images` directory. A blank
default folder disables disk saves and `.` uses the root of that directory.
Existing imported paths still use their original mounts, including the legacy
`SAVE_DIR` mount. Keep that Compose mount (or provide an equivalent override)
while an imported path is in use. New application overrides inherit the global
URL, headers and folder where fields are omitted.
Use the eye icon next to a header's **Value** to show or hide it.

## Usage

### HTTP API

| Endpoint | Description |
|---|---|---|
| `GET /` | Device dashboard with live device list, progress, and in-page popup viewer |
| `GET /{devEui}` | Live reassembly image streaming / snapshot |
| `GET /{devEui}/last` | Last completed image streaming / snapshot |
| `GET /{devEui}/metadata` | JSON metadata for the current transfer and the last completed Snap and Video |

**LoRaWAN Image Reassembly Status:**

The first table lists devices with image or video activity. **Live** or **Last** opens the MJPEG viewer. **Metadata** opens a JSON dialog with the current transfer, last Snap and last Video records. Available fields include capture time, application ID, voltage, external-trigger status, detections, orientation, and transfer statistics. Legacy captures show the fields still available in Redis.

| Column | Description |
|---|---|
| DevEUI | 16-character hex device identifier |
| Last Activity | Most recent sensor timestamp |
| Reassembly | Reassembly progress for the current transfer |
| View | Available image viewers and the metadata dialog |

**HaLow Image Batch Upload Status:**

The second table shows devices with recent HaLow batch queue reports and the
current or recent grant. Rows are ordered with the active upload first,
followed by waiting devices in approval order. Completed and expired grants
remain visible while their last queue report is recent.

| Column | Description |
|---|---|
| DevEUI | 16-character hex device identifier |
| Pending count | Pending capture count from the latest queue report |
| Pending bytes | Pending media bytes from the latest queue report |
| Oldest | Oldest pending capture time |
| Priority | `batch_priority` device tag value |
| Status | `Waiting`, `Uploading`, `Completed` or `Expired` |
| Grant expires | Power-off deadline for the current or recent grant |

**Query Parameters (device endpoints):**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `mjpeg` | `"true"` / `"false"` | `"true"` | Returns a single JPEG instead of MJPEG stream |
| `det` | `"true"` / omitted | omitted | Enables detection bbox overlay |

**Examples (device endpoints):**

| URL | Description |
|---|---|
| `http://host:8083/{devEui}` | MJPEG live streaming |
| `http://host:8083/{devEui}?mjpeg=false` | Single JPEG of in-progress image |
| `http://host:8083/{devEui}?det=true` | MJPEG + bbox overlay |
| `http://host:8083/{devEui}?mjpeg=false&det=true` | Single JPEG + bbox overlay |
| `http://host:8083/{devEui}/last` | Last completed image MJPEG stream |
| `http://host:8083/{devEui}/last?mjpeg=false` | Last completed image as JPEG |
| `http://host:8083/{devEui}/last?det=true` | Last completed MJPEG + bbox |

**Validation:**

| Condition | Response |
|---|---|
| `{devEui}` is not a 16-character hex string | `400 Invalid device EUI` |
| No available image for `{devEui}` | `404 Device not found` |
| Undefined route | `404 Not Found` |

**Port:** `8080` (container). See `docker-compose.yml` for host mapping.

### Save to Disk

If `SAVE_DIR` is set, completed images are automatically saved to disk when reassembly finishes. Files are saved as `{SAVE_DIR}/{devEui}_{timestamp}_det.jpg`. If detection data is available and `bbox` overlay is enabled, the image includes bounding box overlay; otherwise the raw JPEG is saved.

Completed MP4 files are saved unchanged as `{SAVE_DIR}/{devEui}_{timestamp}_{reassembly_id}.mp4`. Saving works independently of `UPLOAD_URL`.

### Capture metadata (FPorts 1 and 6, flag 0x20)

The first `FLAG_OBJDET` fragment carries one capture-flags byte followed by zero
or more 11-byte detection entries. The payload begins after the optional system
voltage and orientation fields. Capture-flags bit 0 (`0x01`) marks an external
trigger. When there are no detection entries, an external capture sends only
that byte. The first media data starts at offset 0. The receiver waits for the
first fragment before publishing capture metadata and keeps the first accepted
`ext_triggered` value across retries. Deploy the receiver before the MCU that
sends this format.

- Reassembly state stores boolean `ext_triggered`. A true flag follows
  `DET_UPLOAD_MODE` even if there are no object detections. Upload requests for
  normal captures still report `ext_triggered: false`.
- `ImageToRtsp:{devEui}:ext_triggered` stores the current capture's `0`/`1` value,
  reset on a new transfer. `:ext_triggered:last` follows the last completed Snap,
  matching `image:last`. Video metadata stays scoped to its video ID.
- The FPort 2 category-3 external-trigger report is separate; it remains a logged
  retake notification and does not set the next image's metadata.

### Snap orientation (FPort 1, flag 0x40)

The first image fragment may include six orientation bytes after the optional
system voltage and before the `OBJDET` payload or JPEG data: Roll (int16 LE), Pitch
(int16 LE), Heading (uint16 LE), all in 0.01° units. Header length is
`9 + (SYSV ? 2 : 0) + (ORIENTATION ? 6 : 0)`. Only image/detection payload bytes
advance the respective parser; orientation bytes never advance JPEG offsets.

Roll accepts −180…180°, Pitch −90…90°, Heading 0…359.99°. A wire heading of
`0xFFFF` becomes JSON `null` (unavailable or compass not calibrated), displayed
as — rather than zero. Old devices without flag 0x40 remain supported. Truncated
extensions and flag 0x40 on a non-first or video fragment are rejected. Complete
extensions with invalid angle values are consumed but their metadata is omitted,
so they cannot corrupt image data.

CSD1 core sends the orientation calculated from averaged valid acceleration and
magnetic vectors collected during Snap preparation; the receiver stores that
measurement unchanged. Retries retain the first accepted orientation per image.
No calibration-complete flags, sample count or averaging duration are transmitted
in these six bytes, so the receiver does not infer them.

Redis stores degree-valued JSON (`{"roll":-36.23,"pitch":4.35,"heading":89.74}`):

- `ImageToRtsp:{devEui}:orientation`: the current Snap; cleared for a new transfer.
- `ImageToRtsp:{devEui}:orientation:last`: the last successfully completed image;
  replaced/cleared when a new image completes, matching `image:last`.
- `PP:EdgeEye:state:{devEui}:{id}` and image `:upload:ready` retain `orientation`
  for that transfer. Missing metadata is not carried over from an older image.

The dashboard's metadata dialog shows the `orientation` values in degrees.
The same `orientation` object is included in early metadata and completed Snap
upload `data`, independently of detection upload mode and image overlays.

### MP4 uplink

FPort 6 carries a complete MP4 file using the same 9-byte fragment header and optional 2-byte system voltage as the FPort 1 JPEG protocol. The first fragment carries the total size; subsequent fragments carry the byte offset. The size is limited to 16,777,215 bytes. FPort 4 handles missing ranges and completion acknowledgements for both formats. A device must use a unique timestamp-based reassembly ID for each transfer and send one image or video at a time. FPort 6 accepts the same first-fragment `OBJDET` payload as Snap, with capture flags followed by 11-byte detection entries. The first MP4 data starts at offset 0. The receiver keeps `ext_triggered` and `det` with the video transfer for the configured upload mode. Videos are not displayed in the MJPEG stream.

### Automatic Upload
If `UPLOAD_URL` is set, the system performs a `multipart/form-data` POST request when reassembly is complete. The uploaded `snap` is a composed JPEG with timestamp overlay (and bbox overlay if available).

**Upload fields:**
- `snap`: Composed JPEG binary (filename: `image.jpg`, content-type: `image/jpeg`).
- `deviceId`: DevEUI of the device.
- `_timestamp`: ISO 8601 timestamp string (UTC/local).
- `data`: JSON string containing sensor data:
    - `system_voltage`: System voltage in Volts (typically present).
    - `ext_triggered`: Boolean. External-contact captures include `true` with media in modes 1 and 2. Normal captures include `false`.
    - `transfer_sec`: Seconds from the first fragment of the image received to reassembly completion.
    - `image_bytes`: Size of the JPEG as sent by the camera, in bytes.
    - `bytes_per_sec`: Transfer rate, `image_bytes / transfer_sec`.
    - `det`: Object detection list (optional, mode-dependent).
    - `orientation`: Optional object with `roll`, `pitch`, `heading` in degrees; unavailable heading is `null`.

MP4 uploads use the same endpoint, `deviceId`, `_timestamp`, and `data` fields, but replace `snap` with `video` (filename `video.mp4`, content type `video/mp4`). The data contains `system_voltage`, `transfer_sec`, `video_bytes`, and `bytes_per_sec` when available. `det` and `ext_triggered` follow the same rules as Snap. Video bytes are not re-encoded or overlaid. The streamer also extracts the first frame with ffmpeg as a JPEG at the video's own resolution and sends it in the same request as `video_thumbnail` (filename `video_thumbnail.jpg`, content type `image/jpeg`), which IOTOWN shows as the video's thumbnail. If extraction fails, the video is uploaded without it. Thumbnails are not written to `SAVE_DIR`.

**`DET_UPLOAD_MODE` behavior (Snap and Video):**
- **1**: Object detections and `ext_triggered: true` are sent with the completed media.
- **2** (default): Object detections or an external trigger cause one early JSON POST. If both are present, that POST includes both. The completed media request includes them again.
- **3**: The same early JSON POST is sent. The completed media request omits `det` and `ext_triggered: true`.

#### Failure report uploads

Every valid FPort 2 MQTT receipt, including Busy and unknown codes, triggers one
JSON POST when the app has an effective upload URL. Failure reports use the same
app-specific URL, headers, and TLS settings as media uploads, independently of
`DET_UPLOAD_MODE`. Repeated receipts each trigger a POST. HTTP errors and network
failures are logged to stderr without a retry.

```json
{
  "deviceId": "0123456789abcdef",
  "data": {
    "failure": {
      "category": 1,
      "sub_code": 35,
      "description": "JPEG or video encoding"
    },
    "system_voltage": 12.0
  }
}
```

The two codes are JSON numbers, and `system_voltage` is in volts. For an unknown
code, the original numbers are sent with `"Unknown failure code"` as the description.

## Validation

Build and run regression checks inside Docker; no host npm/pip installation is needed:

```sh
docker compose build
docker run --rm --network none \
  --mount type=bind,source="$PWD",target=/workspace,readonly \
  --entrypoint python3 edgeeye_reassembler \
  -m unittest discover -s /workspace/tests -p 'test_*.py'
docker run --rm --network none \
  --mount type=bind,source="$PWD",target=/workspace,readonly \
  --entrypoint node edgeeye_mjpeg_streamer /workspace/tests/test_settings.mjs

# Use a dedicated disposable Redis; never point this check at production Redis.
docker network create --internal edgeeye-orientation-test
docker run -d --name edgeeye-orientation-test-redis \
  --network edgeeye-orientation-test redis:alpine
docker run --rm --network edgeeye-orientation-test \
  -e REDIS_URL=redis://edgeeye-orientation-test-redis \
  --mount type=bind,source="$PWD",target=/workspace,readonly \
  --entrypoint python3 edgeeye_reassembler \
  -m unittest discover -s /workspace/tests -p 'test_batch_approval.py'
docker run --rm --network edgeeye-orientation-test \
  -e REDIS_URL=redis://edgeeye-orientation-test-redis \
  --mount type=bind,source="$PWD/tests",target=/root/tests,readonly \
  --entrypoint node edgeeye_mjpeg_streamer /root/tests/test_orientation_upload.mjs
docker run --rm --network edgeeye-orientation-test \
  -e REDIS_URL=redis://edgeeye-orientation-test-redis \
  --mount type=bind,source="$PWD/tests",target=/root/tests,readonly \
  --entrypoint node edgeeye_mjpeg_streamer /root/tests/test_video_detection_upload.mjs
docker run --rm --network edgeeye-orientation-test \
  -e REDIS_URL=redis://edgeeye-orientation-test-redis \
  --mount type=bind,source="$PWD/tests",target=/root/tests,readonly \
  --entrypoint node edgeeye_mjpeg_streamer /root/tests/test_failure_upload.mjs
docker run --rm --network edgeeye-orientation-test \
  -e REDIS_URL=redis://edgeeye-orientation-test-redis \
  --mount type=bind,source="$PWD/tests",target=/root/tests,readonly \
  --entrypoint node edgeeye_mjpeg_streamer /root/tests/test_batch_dashboard.mjs
docker rm -f edgeeye-orientation-test-redis
docker network rm edgeeye-orientation-test
```

Coverage includes optional voltage/orientation/detection combinations, byte offsets,
first-fragment retries, missing/invalid metadata, legacy images, unchanged video,
external-trigger flags on Snap/detection/video and across retakes/retries,
and actual dashboard/SSE/HTTP uploads with zero/null angles and true/false flags.
Batch approval tests cover queue/grant persistence, ordering, dashboard status
transitions and legacy schema migration.

## License

Copyright (c) 2026 CoXlab Inc. All rights reserved.
