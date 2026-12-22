import base64
import json
import io
import os
import sys
import asyncio
import threading
import traceback
import argparse
import random
import re
import signal
import time
from datetime import datetime, timedelta, timezone
from urllib.parse import urlparse

import redis.asyncio as redis
import paho.mqtt.client as mqtt
from PIL import Image, ImageFile

from session_manager import SessionManager
from batch_approval import PORT as BATCH_PORT, BatchApproval

ImageFile.LOAD_TRUNCATED_IMAGES = True
BATCH_STATUS_KEY = "EdgeEye:batch:status"
BATCH_STATUS_CHANNEL = "EdgeEye:updated:batch"
BATCH_STATUS_INTERVAL = 5


def report_worker(state):
    target = os.environ.get('EDGEEYE_WORKER_READY')
    if target:
        temporary = target + '.tmp'
        with open(temporary, 'w', encoding='ascii') as handle:
            handle.write(state)
        os.replace(temporary, target)


async def check_redis(url):
    async with redis.from_url(url, socket_connect_timeout=4, socket_timeout=4) as client:
        await client.ping()


def parse_device_profiles(spec, max_sessions):
    """Parse "PROFILE_ID[:SESSIONS],..." into {profile_id: virtual sessions, 0 = single session}."""
    profiles = {}
    for entry in spec.split(","):
        entry = entry.strip()
        if not entry:
            continue
        profile_id, _, count = entry.partition(":")
        profile_id = profile_id.strip()
        try:
            sessions = int(count) if count.strip() else 0
        except ValueError:
            raise ValueError(f"virtual session count must be a number in {entry!r}")
        if not profile_id or not 0 <= sessions <= max_sessions:
            raise ValueError(f"expected PROFILE_ID or PROFILE_ID:0..{max_sessions}, got {entry!r}")
        if profile_id in profiles:
            raise ValueError(f"device profile listed twice: {profile_id}")
        profiles[profile_id] = sessions
    return profiles

class ImageReassembler:
    def __init__(self, mqtt_info, redis_url, profile_sessions, session_manager=None):
        self.mqtt_info = mqtt_info
        self.redis_url = redis_url
        # Device profile ID -> virtual sessions per image for its cameras (0 = single session)
        self.profile_sessions = profile_sessions
        self.batch = BatchApproval(profile_sessions)
        self._last_batch_status = None
        self._batch_status_lock = None
        # Multi-session uplink (virtual sessions decoded from gateway traffic); None = disabled
        self.sessions = session_manager
        
        self.pool = None
        self.event_loop = None
        self.mqtt_client = None
        self.pending_subscriptions = set()
        self.subscription_failed = False
        self.worker_probe = os.environ.get('EDGEEYE_WORKER_PROBE') == '1'
        self.device_locks = {} # Per-device locks to ensure sequential processing

        self.FLAG_FIRST_FRAG = 0x01
        self.FLAG_LAST_FRAG  = 0x02
        self.FLAG_SYSV       = 0x04
        self.FLAG_MULTI_UP   = 0x10
        self.FLAG_OBJDET     = 0x20
        self.FLAG_ORIENTATION = 0x40
        self.CAPTURE_FLAG_EXT_TRIGGERED = 0x01

        self.REASSEMBLY_TTL = 86400    # seconds an unfinished image's state and buffer are kept after its last fragment;
                                       # the camera may retry a stalled image until its next photo, up to ~18 h later
        self.GAP_REQUEST_DELAY = 5.0   # seconds a gap must persist before it is treated as a loss
        self.GAP_PENDING_TTL = 30      # seconds to wait for the device to resend a requested range
        self.PORT5_RESEND_DELAY = 5    # seconds without a session uplink before the grant is resent
                                       # (a received grant shows session uplinks within 2-3 s)
        self.PORT5_MAX_SENDS = 3       # session grant attempts per image
        self.UNSET_CLOCK_BEFORE = 1577836800  # 2020-01-01 UTC: earlier image IDs come from a device clock the
                                              # network has not set yet (it starts at 2000-01-01 on boot)

    def start(self):
        """Initialize and start the processor"""
        if not self.redis_url:
            print("Redis URL is required.")
            return None

        # Add socket timeouts to prevent indefinite hanging
        self.pool = redis.ConnectionPool.from_url(
            self.redis_url, 
            socket_timeout=10, 
            socket_connect_timeout=10,
            health_check_interval=30
        )

        self.event_loop = asyncio.new_event_loop()
        asyncio.set_event_loop(self.event_loop)
        
        def run_loop():
            try:
                print("Asyncio event loop started.")
                self.event_loop.run_forever()
            except Exception as e:
                print(f"Asyncio event loop crashed: {e}")
                traceback.print_exc()
        threading.Thread(target=run_loop, daemon=True).start()
        if not self.worker_probe:
            self._batch_status_lock = asyncio.Lock()
            asyncio.run_coroutine_threadsafe(self._batch_status_loop(), self.event_loop)

        url_parsed = urlparse(self.mqtt_info['url'])
        host = url_parsed.hostname
        port = url_parsed.port or 1883
        
        # Use a unique client ID to avoid session conflicts
        client_id = f"edgeeye-reassembler-{random.randint(1000, 9999)}"
        self.mqtt_client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=client_id)
        self.mqtt_client.connect_timeout = 5
        if self.mqtt_info.get('user') and self.mqtt_info.get('pass'):
            self.mqtt_client.username_pw_set(self.mqtt_info['user'], self.mqtt_info['pass'])
            
        self.mqtt_client.on_connect = self._on_mqtt_connect
        self.mqtt_client.on_disconnect = self._on_mqtt_disconnect
        if not self.worker_probe:
            self.mqtt_client.on_message = self._on_mqtt_message
        self.mqtt_client.on_subscribe = self._on_mqtt_subscribe
        self._message_count = 0
        
        print(f"Connecting to MQTT Broker: {host}:{port} with ClientID: {client_id}...")
        self.mqtt_client.connect(host, port, 60)
        
        return self.mqtt_client

    def loop_forever(self):
        if self.mqtt_client:
            # Add a heartbeat check
            def heartbeat():
                while True:
                    mqtt_status = "CONNECTED" if self.mqtt_client.is_connected() else "DISCONNECTED"
                    loop_status = "RUNNING" if self.event_loop.is_running() else "STOPPED"
                    print(f"[{datetime.now().isoformat()}] Heartbeat: MQTT={mqtt_status}, Loop={loop_status}, MsgCount={self._message_count}")
                    import time
                    time.sleep(60)
            threading.Thread(target=heartbeat, daemon=True).start()
            
            self.mqtt_client.loop_forever()

    def _on_mqtt_connect(self, client, userdata, flags, reason_code, properties):
        if reason_code == 0:
            print(f"Connected to MQTT Broker (Reason Code: {reason_code})")
            self.pending_subscriptions.clear()
            self.subscription_failed = False
            topics = ["application/+/device/+/event/up"]
            if self.sessions is not None:
                topics.extend(self.sessions.gateway_topics)
            for topic in topics:
                result, mid = client.subscribe(topic, qos=2)
                if result == mqtt.MQTT_ERR_SUCCESS:
                    self.pending_subscriptions.add(mid)
                else:
                    self.subscription_failed = True
        else:
            print(f"Failed to connect to MQTT Broker (Reason Code: {reason_code})")

    def _on_mqtt_disconnect(self, client, userdata, flags, reason_code, properties):
        print(f"Disconnected from MQTT Broker (Reason Code: {reason_code})")
        if not self.worker_probe:
            report_worker('starting')

    def _on_mqtt_subscribe(self, client, userdata, mid, reason_codes, properties):
        print(f"Subscribed to topic (MID: {mid}, Reason Codes: {reason_codes})")
        self.pending_subscriptions.discard(mid)
        if any(code.is_failure for code in reason_codes):
            self.subscription_failed = True
        if not self.pending_subscriptions and not self.subscription_failed:
            report_worker('ready')
            if self.worker_probe:
                client.disconnect()

    def _on_mqtt_message(self, client, userdata, msg):
        self._message_count += 1
        try:
            if self.sessions is not None and self.sessions.is_gateway_topic(msg.topic):
                # Raw gateway traffic: only frames on virtual sessions issued here matter.
                phy = self.sessions.candidate(msg.payload)
                if phy:
                    asyncio.run_coroutine_threadsafe(self._process_gateway_uplink(phy), self.event_loop)
                return

            data = json.loads(msg.payload)
            device_info = data.get('deviceInfo', {})
            profile_id = device_info.get('deviceProfileId')
            if profile_id not in self.profile_sessions:
                return

            dev_eui = device_info.get('devEui')
            f_port = data.get('fPort')
            raw_b64 = data.get('data')

            if f_port == BATCH_PORT:
                if not msg.retain and raw_b64:
                    asyncio.run_coroutine_threadsafe(
                        self._process_batch_event(msg.topic, data, profile_id), self.event_loop)
                return

            if not raw_b64:
                return

            message = {
                'dev_eui': dev_eui,
                'app_id': device_info.get('applicationId', 'default'),
                'f_port': f_port,
                'f_cnt': data.get('fCnt'),
                'raw': base64.b64decode(raw_b64),
                'num_sessions': self.profile_sessions[profile_id],
            }

            asyncio.run_coroutine_threadsafe(self._process_uplink(message), self.event_loop)
            
        except Exception as e:
            print(f"Error handling MQTT message: {e}")

    async def _process_batch_event(self, topic, data, profile_id):
        try:
            device_info = data["deviceInfo"]
            app_id, dev_eui = device_info["applicationId"], device_info["devEui"]
            if (not re.fullmatch(r"[0-9a-fA-F-]{36}", app_id) or
                    not re.fullmatch(r"[0-9a-fA-F]{16}", dev_eui) or
                    topic != f"application/{app_id}/device/{dev_eui}/event/up"):
                return
            try:
                priority = int(device_info.get("tags", {}).get("batch_priority", 0))
            except (TypeError, ValueError):
                priority = 0
            priority = min(max(priority, -1000), 1000)
            async with redis.Redis(connection_pool=self.pool) as r:
                grant = await self.batch.process(
                    r, app_id, dev_eui.lower(), profile_id,
                    data.get("deduplicationId"), data.get("time"), data.get("fCnt"),
                    priority, base64.b64decode(data["data"], validate=True), time.time(),
                )
            if grant:
                await self._send_downlink(app_id, dev_eui, BATCH_PORT, grant.payload,
                                          expires=datetime.fromtimestamp(grant.delivery_deadline, timezone.utc))
            await self._publish_batch_status()
        except (KeyError, ValueError, TypeError):
            print("Ignoring invalid HaLow batch event")
        except Exception:
            traceback.print_exc()

    async def _publish_batch_status(self):
        async with self._batch_status_lock:
            async with redis.Redis(connection_pool=self.pool) as r:
                snapshot = await self.batch.snapshot(r, time.time())
                payload = json.dumps({"devices": snapshot}, separators=(",", ":"))
                await r.set(BATCH_STATUS_KEY, payload)
                if payload != self._last_batch_status:
                    await r.publish(BATCH_STATUS_CHANNEL, "batch")
                    self._last_batch_status = payload

    async def _batch_status_loop(self):
        while True:
            try:
                await self._publish_batch_status()
            except Exception:
                traceback.print_exc()
            await asyncio.sleep(BATCH_STATUS_INTERVAL)

    async def _process_gateway_uplink(self, phy):
        """A frame that may belong to a virtual session, straight from the gateway bridge."""
        r = redis.Redis(connection_pool=self.pool)
        try:
            frame = await self.sessions.decode_uplink(r, phy)
        except Exception:
            traceback.print_exc()
            return
        finally:
            await r.aclose()
        if frame is None:
            return
        await self._process_uplink({
            'dev_eui': frame['parent'],
            'app_id': None,                 # taken from the camera's own uplinks
            'f_port': frame['f_port'],
            'f_cnt': frame['f_cnt'],
            'raw': frame['raw'],
            'session_index': frame['index'],
        })

    async def _send_downlink(self, app_id, dev_eui, f_port, payload, confirmed=True, expires=None):
        topic = f"application/{app_id}/device/{dev_eui}/command/down"

        # Calculate expiry time (60-70 seconds from now) with random offset (0-10s) including milliseconds
        if expires is None:
            expires = datetime.now(timezone.utc) + timedelta(seconds=60 + random.uniform(0, 10))
        elif expires <= datetime.now(timezone.utc):
            return
        expires_at = expires.isoformat()

        downlink = {
            "devEui": dev_eui,
            "confirmed": confirmed,
            "fPort": f_port,
            "data": base64.b64encode(payload).decode('utf-8'),
            "expiresAt": expires_at
        }
        if f_port == BATCH_PORT:
            published = self.mqtt_client.publish(topic, json.dumps(downlink), qos=1)
            if published.rc != mqtt.MQTT_ERR_SUCCESS:
                print(f"[{dev_eui}] Batch grant MQTT publish failed: {published.rc}")
                return
        else:
            self.mqtt_client.publish(topic, json.dumps(downlink))
        shown = payload.hex() if f_port != 5 else f"{payload[:5].hex()}... ({len(payload)} bytes, session keys not logged)"
        print(f"[{dev_eui}] Downlink sent (FPort {f_port}, Expires: {expires_at}): {shown}")
    async def _process_uplink(self, msg):
        # Virtual-session fragments arrive already mapped to their camera (dev_eui is the
        # camera), so the lock and all state below are keyed by the camera EUI.
        dev_eui = msg['dev_eui']

        # Get or create a lock for this specific device to handle packets sequentially
        if dev_eui not in self.device_locks:
            self.device_locks[dev_eui] = asyncio.Lock()

        async with self.device_locks[dev_eui]:
            try:
                async with redis.Redis(connection_pool=self.pool) as r:
                    if msg['f_port'] == 2:
                        report = self._handle_fail_report(dev_eui, msg['raw'])
                        if report is None:
                            return

                        failure = report['failure']
                        try:
                            if self.sessions is not None and failure['category'] == 2 and failure['sub_code'] != 2:
                                # Busy leaves the current transfer and its virtual sessions active.
                                await self.sessions.release(r, dev_eui)
                        finally:
                            app_id = msg['app_id']
                            if app_id is None and msg.get('session_index', 0) > 0:
                                parent_app = await r.get(f"PP:EdgeEye:parent_app:{dev_eui}")
                                if parent_app:
                                    app_id = parent_app.decode() if isinstance(parent_app, bytes) else parent_app
                            event = {'app_id': app_id, 'data': report}
                            await r.publish(f"EdgeEye:updated:{dev_eui}", f"failure:{json.dumps(event)}")
                    elif msg['f_port'] in (1, 6):
                        await self._handle_image_fragment(r, msg)
            except Exception:
                traceback.print_exc()

    def _handle_fail_report(self, dev_eui, raw):
        if len(raw) != 4:
            print(f"[{dev_eui}] Invalid failure report: expected 4 bytes, got {len(raw)}")
            return None

        categories = {
            0: "Boot",
            1: "Capture",
            2: "Send",
            3: "External trigger",
        }
        capture_errors = {
            0x21: "Camera initialization or frame acquisition",
            0x22: "AI model or inference",
            0x23: "JPEG or video encoding",
            0x24: "JPEG or MP4 output",
            0x25: "Capture memory read/write",
            0x26: "Recording timeout",
            0x27: "Capture buffer allocation or recording initialization",
        }
        boot_sub = {0x02: "Boot SRAM self-test", 0x03: "Snap timeout"}
        capture_sub = {0: "Memory", 1: "Filesystem", 2: "Encoding", **capture_errors}
        send_sub = {
            **capture_errors,  # Older devices used Category 2 for HaLow capture errors.
            0: "Memory", 1: "Filesystem", 2: "Busy", 3: "USB interrupt",
            4: "External trigger interrupt", 0x30: "HaLow configuration",
            0x31: "HaLow network readiness", 0x33: "HaLow HTTP upload",
            0x34: "HaLow local processing", 0xFF: "HaLow completion timeout",
        }

        cat = raw[0]
        sub = raw[1]
        sysv = int.from_bytes(raw[2:4], 'little') / 1000.0

        cat_name = categories.get(cat, f"Unknown({cat})")
        sub_codes = {0: boot_sub, 1: capture_sub, 2: send_sub}
        description = sub_codes.get(cat, {}).get(sub, "Unknown failure code")

        print(f"[{dev_eui}] Device Error: {cat_name} [category={cat}, sub={sub}] ({description}) | {sysv:.3f}V")
        return {
            'failure': {'category': cat, 'sub_code': sub, 'description': description},
            'system_voltage': sysv,
        }

    async def _handle_image_fragment(self, r, msg):
        dev_eui = msg['dev_eui']
        app_id = msg['app_id']
        raw = msg['raw']
        
        if len(raw) < 9:
            return

        flags = raw[0]
        is_video = msg['f_port'] == 6
        first_frag = bool(flags & self.FLAG_FIRST_FRAG)
        last_frag = bool(flags & self.FLAG_LAST_FRAG)
        if flags & self.FLAG_ORIENTATION and (is_video or not first_frag):
            print(f"[{dev_eui}] Orientation is only supported on the first image fragment")
            return
        header_size = 9 + (2 if flags & self.FLAG_SYSV else 0) + (6 if flags & self.FLAG_ORIENTATION else 0)
        if len(raw) < header_size:
            print(f"[{dev_eui}] Truncated fragment header: expected {header_size} bytes, got {len(raw)}")
            return
        epoch = int.from_bytes(raw[1:6], 'little')
        offset = int.from_bytes(raw[6:9], 'little')
        
        i = 9
        sysv = None
        if (flags & self.FLAG_SYSV):
            sysv = int.from_bytes(raw[i:i+2], 'little') / 1000.0
            i += 2
        
        orientation = None
        if flags & self.FLAG_ORIENTATION:
            roll = int.from_bytes(raw[i:i+2], 'little', signed=True)
            pitch = int.from_bytes(raw[i+2:i+4], 'little', signed=True)
            heading = int.from_bytes(raw[i+4:i+6], 'little')
            i += 6
            if -18000 <= roll <= 18000 and -9000 <= pitch <= 9000 and (heading < 36000 or heading == 0xFFFF):
                orientation = {'roll': roll / 100.0, 'pitch': pitch / 100.0,
                               'heading': None if heading == 0xFFFF else heading / 100.0}
            else:
                # Consume the extension even when values are invalid: these six
                # bytes must never become JPEG bytes or detection objects.
                print(f"[{dev_eui}] Invalid orientation values: roll={roll}, pitch={pitch}, heading={heading}")
        frag_data = raw[i:]
        objdet = bool(flags & self.FLAG_OBJDET)
        ext_triggered = False
        if objdet:
            if not first_frag or not frag_data or (len(frag_data) - 1) % 11:
                print(f"[{dev_eui}] Invalid OBJDET fragment: expected capture flags and whole 11-byte objects in a first fragment")
                return
            ext_triggered = bool(frag_data[0] & self.CAPTURE_FLAG_EXT_TRIGGERED)
            frag_data = frag_data[1:]
        unset_clock = epoch < self.UNSET_CLOCK_BEFORE

        prefix = f"PP:EdgeEye"
        active_epoch_key = f"{prefix}:active_epoch:{dev_eui}"
        completed_key = f"{prefix}:completed:{dev_eui}:{epoch}"
        buffer_key = f"{prefix}:buffer:{dev_eui}:{epoch}"
        state_key = f"{prefix}:state:{dev_eui}:{epoch}"
        started_key = f"{prefix}:started:{dev_eui}:{epoch}"
        missing_key = f"{prefix}:missing:{dev_eui}:{epoch}"
        last_dl_key = f"{prefix}:last_dl:{dev_eui}:{epoch}"

        session_index = msg.get('session_index', 0)
        from_session = session_index > 0
        parent_app_key = f"{prefix}:parent_app:{dev_eui}"
        if from_session:
            # Virtual-session frames carry no application; downlinks go to the camera's own
            # application, learned from its own uplinks (which always precede the grant).
            parent_app = await r.get(parent_app_key)
            if not parent_app:
                print(f"[{dev_eui}] virtual-session fragment before any uplink of the camera itself; dropped")
                return
            app_id = parent_app.decode() if isinstance(parent_app, bytes) else str(parent_app)
            await r.set(f"{prefix}:session_seen:{dev_eui}:{epoch}", 1, ex=3600)
        else:
            await r.set(parent_app_key, app_id, ex=86400)

        # IDs from an unset clock repeat after reboots (2000-01-01 + uptime). A first fragment
        # under such an ID that was already completed, or that carries another image size than
        # the image in progress, starts a new photo; a resent first fragment has the same size.
        reused_id = False
        if unset_clock and first_frag:
            if await r.exists(completed_key):
                reused_id = True
            else:
                prev_state = await r.get(state_key)
                prev_size = json.loads(prev_state).get('total_size') if prev_state else None
                reused_id = prev_size is not None and prev_size != offset

        if not reused_id and await r.exists(completed_key):
            if not await r.exists(last_dl_key):
                await self._send_downlink(app_id, dev_eui, 4, epoch.to_bytes(5, 'little'))
                await r.set(last_dl_key, 1, ex=10)
            return

        active_epoch = await r.get(active_epoch_key)
        active_epoch = int(active_epoch) if active_epoch else 0
        if epoch != active_epoch or reused_id:
            # A FIRST fragment always starts a new image, whatever its epoch: the device
            # clock may move backwards (reboot before time sync). Non-first fragments
            # of an older epoch are late stragglers and are dropped.
            if not first_frag and epoch < active_epoch:
                return
            print(f"[{dev_eui}] New image detected: 0x{epoch:08X} (replacing 0x{active_epoch:08X})")
            if active_epoch:
                await self._cleanup_epoch(r, prefix, dev_eui, active_epoch)
                if self.sessions is not None:
                    await self.sessions.release(r, dev_eui)
            if unset_clock:
                # What an earlier photo under the same ID left must not count as received
                # or granted for this one.
                await self._cleanup_epoch(r, prefix, dev_eui, epoch)
                await r.delete(completed_key,
                               f"{prefix}:port5_sent:{dev_eui}:{epoch}",
                               f"{prefix}:session_seen:{dev_eui}:{epoch}")
                device_time = datetime.fromtimestamp(epoch, tz=timezone.utc)
                print(f"[{dev_eui}] Device clock not set (0x{epoch:08X} = {device_time:%Y-%m-%d %H:%M:%S}): "
                      f"image dated by its arrival" + (", ID reused by a new photo" if reused_id else ""))
            await r.set(active_epoch_key, epoch, ex=86400)
            await r.set(started_key, time.time(), ex=86400)  # transfer time is measured from here
            await r.delete(f"ImageToRtsp:{dev_eui}:det", f"ImageToRtsp:{dev_eui}:orientation",
                           f"ImageToRtsp:{dev_eui}:ext_triggered")

        # The image's time is the device's, or with an unset device clock the arrival of the
        # image's first data here (the photo was taken seconds before).
        sense_epoch = epoch
        if unset_clock:
            started = await r.get(started_key)
            sense_epoch = int(float(started)) if started else int(time.time())
        sense_time = datetime.fromtimestamp(sense_epoch, tz=timezone.utc).isoformat().replace('+00:00', 'Z')

        num_sessions = msg.get('num_sessions', 0)
        if self.sessions is not None and num_sessions > 0 and first_frag and not last_frag and not from_session:
            await self._start_sessions(r, prefix, dev_eui, app_id, epoch, num_sessions)

        existing = await r.get(state_key)
        state = json.loads(existing) if existing else {'received': 0, 'total_size': None, 'meta': []}
        state.setdefault('meta', [])
        if sysv is not None:
            state['system_voltage'] = sysv
        if first_frag:
            # Keep the first accepted capture flag across retries.
            state.setdefault('ext_triggered', ext_triggered)
            state['total_size'] = offset
            if orientation is not None:
                # Keep the first accepted measurement for this photo across retries.
                state.setdefault('orientation', orientation)
                await r.set(f"ImageToRtsp:{dev_eui}:orientation", json.dumps(state['orientation']), ex=86400)
        if 'ext_triggered' in state:
            await r.set(f"ImageToRtsp:{dev_eui}:ext_triggered", int(state['ext_triggered']), ex=86400)

        # OBJDET is metadata even when an external trigger has no objects.
        if objdet:
            det = []
            for start in range(0, len(frag_data), 11):
                obj = frag_data[start:start + 11]
                det.append({
                    'x':     int.from_bytes(obj[0:2], 'little') / 65535.0,
                    'y':     int.from_bytes(obj[2:4], 'little') / 65535.0,
                    'w':     int.from_bytes(obj[4:6], 'little') / 65535.0,
                    'h':     int.from_bytes(obj[6:8], 'little') / 65535.0,
                    'class': obj[8],
                    'score': int.from_bytes(obj[9:11], 'little') / 65535.0,
                })
            if det:
                state['det'] = det
                await r.set(f"ImageToRtsp:{dev_eui}:det", json.dumps(det), ex=86400)
            if not is_video:
                await r.set(f"ImageToRtsp:{dev_eui}:sense_time", sense_time, ex=86400)
            await r.set(f"ImageToRtsp:{dev_eui}:app_id", app_id, ex=86400)
            await self._save_fragment_state(r, state_key, state, msg, app_id, sense_time)
            print(f"[{dev_eui}:{sense_time}] OBJDET: {len(det)} objects (Epoch: 0x{epoch:08X})")
            return

        # Removed: if len(frag_data) == 0 and not first_frag: return
        
        if first_frag:
            state['total_size'] = offset
            offset = 0
        elif state['total_size'] is None:
            if not await r.exists(last_dl_key):
                print(f"[{dev_eui}:{sense_time}] Missing first fragment (Epoch: 0x{epoch:08X}). Requesting...")
                await self._send_downlink(app_id, dev_eui, 4, raw[1:6] + b'\x00\x00\x00')
                await r.set(last_dl_key, 1, ex=10)
            return

        now = time.time()
        missing_raw = await r.get(missing_key)
        missing_blocks = self._load_missing_blocks(missing_raw, now)

        new_offset_next = await self._apply_fragment(r, buffer_key, offset, frag_data, state['received'], missing_blocks, now)

        # An outstanding range request is fulfilled once the device has resent the
        # whole requested range; only then may the next range be requested.
        gap_pending_key = f"{prefix}:gap_pending:{dev_eui}:{epoch}"
        if frag_data:
            pending = self._parse_gap_pending(await r.get(gap_pending_key))
            # Only a resent fragment that lies inside the requested range and reaches
            # its end fulfils the request; in-order fragments beyond the range do not.
            if pending and pending[0] <= offset < pending[1] and offset + len(frag_data) >= pending[1]:
                await r.delete(gap_pending_key)
        reassembled_offset = new_offset_next

        # Send gap request if we have missing blocks
        is_verification = (len(frag_data) == 0)
        if missing_blocks:
            reassembled_offset = min(b[0] for b in missing_blocks)
            await r.set(missing_key, json.dumps(missing_blocks), ex=86400)

            # Request the lowest missing block, one outstanding request at a time
            m = min(missing_blocks, key=lambda x: x[0])
            block_dl_key = f"{prefix}:last_dl:{dev_eui}:{epoch}:{m[0]}_{m[1]}"

            if is_verification:
                # The device explicitly asked (empty LAST fragment), i.e. it has no resend
                # range in progress. A request sent moments ago is still queued and rides
                # on this very uplink; anything older is treated as lost and sent again.
                pending = self._parse_gap_pending(await r.get(gap_pending_key))
                should_request = not (pending and (now - pending[2]) < 3.0)
            else:
                # A gap must persist for a while before it counts as a loss: fragments
                # from parallel sessions can arrive slightly out of order. The device
                # keeps only one resend range, so never queue a second request while
                # one is outstanding.
                should_request = ((now - m[2]) >= self.GAP_REQUEST_DELAY
                                  and not await r.exists(block_dl_key)
                                  and not await r.exists(gap_pending_key))

            if should_request:
                print(f"[{dev_eui}:{sense_time}] Packet loss! Missing: {m[0]}~{m[1]} (Epoch: 0x{epoch:08X})")
                req = raw[1:6] + m[0].to_bytes(3, 'little') + m[1].to_bytes(3, 'little')
                await self._send_downlink(app_id, dev_eui, 4, req)
                await r.set(gap_pending_key, f"{m[0]}_{m[1]}_{now}", ex=self.GAP_PENDING_TTL)

                if not is_verification:
                    await r.set(block_dl_key, 1, ex=30) # 30s throttle for THIS specific block
        else:
            await r.delete(missing_key)
            await r.delete(gap_pending_key)

        state['received'] = new_offset_next
        state['reassembled_bytes'] = reassembled_offset
        per_session = state.setdefault('per_session', {})
        slot = f"s{session_index}"
        per_session[slot] = per_session.get(slot, 0) + 1
        await self._save_fragment_state(r, state_key, state, msg, app_id, sense_time)

        total = state['total_size']
        percent = (reassembled_offset / total * 100) if total > 0 else 0
        max_reached = state['received']
        max_percent = (max_reached / total * 100) if total > 0 else 0
        
        if len(frag_data) > 0:
            info = f"(Frag:{offset}-{offset+len(frag_data)}, {len(frag_data)}B, fCnt:{msg['f_cnt']}, {slot})"
        else:
            info = f"(Verification, fCnt:{msg['f_cnt']})"
            
        print(f"[{dev_eui}:{sense_time}] Progress: {reassembled_offset}/{total} ({percent:.2f}%) [Max: {max_reached}/{total} ({max_percent:.2f}%)] {info}")

        # Always check for finalization using the actual contiguous offset
        if is_video:
            if total and reassembled_offset >= total:
                await self._finalize_video(r, dev_eui, app_id, epoch, sense_time, buffer_key,
                                           total, completed_key, state_key, started_key, state)
            else:
                await r.publish(f"EdgeEye:updated:{dev_eui}", "progress")
        else:
            await self._finalize_image(r, dev_eui, app_id, epoch, sense_time, buffer_key,
                                       reassembled_offset, total, last_frag, completed_key, state_key, started_key, state)

    async def _save_fragment_state(self, r, state_key, state, msg, app_id, sense_time):
        if msg['f_port'] == 6 and 'sense_time' not in state:
            await r.set(f"ImageToRtsp:{msg['dev_eui']}:sense_time:video", sense_time, ex=self.REASSEMBLY_TTL)
        state.update(app_id=app_id, f_port=msg['f_port'], sense_time=sense_time)
        state['meta'].append({'fCnt': msg['f_cnt'], 'ts': datetime.now(timezone.utc).isoformat()})
        if state.get('metadata_notified') or not (state.get('det') or state.get('ext_triggered')):
            await r.set(state_key, json.dumps(state), ex=self.REASSEMBLY_TTL)
            return

        # Carry this capture's metadata with the notification so a subsequent
        # capture cannot replace it before the streamer handles the message.
        metadata = {
            'app_id': app_id,
            'sense_time': sense_time,
            'det': state.get('det'),
            'orientation': state.get('orientation'),
            'ext_triggered': state['ext_triggered'],
        }
        state['metadata_notified'] = True
        async with r.pipeline() as pipe:
            pipe.set(state_key, json.dumps(state), ex=self.REASSEMBLY_TTL)
            pipe.publish(f"EdgeEye:updated:{msg['dev_eui']}", f"metadata:{json.dumps(metadata)}")
            await pipe.execute()

    async def _save_completed_metadata(self, r, dev_eui, epoch, state, kind, metadata):
        snapshot = {
            **metadata,
            'reassembly_id': epoch,
            'f_port': 1 if kind == 'snap' else 6,
            'per_session': state.get('per_session', {}),
            'fragments_received': len(state['meta']),
        }
        await r.set(f"ImageToRtsp:{dev_eui}:metadata:{kind}", json.dumps(snapshot), ex=self.REASSEMBLY_TTL)

    async def _start_sessions(self, r, prefix, dev_eui, app_id, epoch, num_sessions):
        """Create the virtual sessions for this image and hand them to the camera (fPort 5)."""
        sent_key = f"{prefix}:port5_sent:{dev_eui}:{epoch}"
        if await r.exists(sent_key):
            return  # retransmitted first fragment: the grant was already issued
        try:
            payload = await self.sessions.create_for_image(r, dev_eui, epoch, num_sessions)
        except Exception as e:
            print(f"[{dev_eui}] Multi-session setup failed, continuing single-session: {e}")
            return
        await r.set(sent_key, 1, ex=3600)
        await self._send_downlink(app_id, dev_eui, 5, payload, confirmed=False)
        print(f"[{dev_eui}] Session grant sent for epoch 0x{epoch:08X} ({(len(payload) - 5) // 36} sessions)")
        asyncio.get_running_loop().create_task(
            self._port5_watchdog(prefix, dev_eui, app_id, epoch, payload))

    async def _port5_watchdog(self, prefix, dev_eui, app_id, epoch, payload):
        """Resend the session grant while the camera still sends on its own session only."""
        for attempt in range(2, self.PORT5_MAX_SENDS + 1):
            await asyncio.sleep(self.PORT5_RESEND_DELAY)
            r = redis.Redis(connection_pool=self.pool)
            try:
                active = await r.get(f"{prefix}:active_epoch:{dev_eui}")
                if not active or int(active) != epoch:
                    return
                if await r.exists(f"{prefix}:completed:{dev_eui}:{epoch}"):
                    return
                if await r.exists(f"{prefix}:session_seen:{dev_eui}:{epoch}"):
                    return
                print(f"[{dev_eui}] No session uplink yet; resending session grant ({attempt}/{self.PORT5_MAX_SENDS})")
                await self._send_downlink(app_id, dev_eui, 5, payload, confirmed=False)
            except Exception:
                traceback.print_exc()
            finally:
                await r.aclose()

    @staticmethod
    def _transfer_timing(started, image_bytes):
        """Seconds from the first fragment seen of an image until now, and the rate in bytes/s."""
        if not started:
            return None, None
        seconds = time.time() - float(started)
        if seconds <= 0:
            return None, None
        return round(seconds, 1), round(image_bytes / seconds)

    @staticmethod
    def _transfer_stats(state, transfer_sec, bytes_per_sec):
        per_session = state.get('per_session') or {}
        parts = [f"{k}={per_session[k]}" for k in sorted(per_session)]
        elapsed = f", elapsed {transfer_sec}s, {bytes_per_sec} B/s" if transfer_sec else ""
        return f"Transfer stats: fragments per session {' '.join(parts) or 'n/a'}{elapsed}"

    @staticmethod
    def _load_missing_blocks(missing_raw, now):
        """Missing blocks are [start, end, first_seen]; older entries lacked the timestamp."""
        blocks = json.loads(missing_raw) if missing_raw else []
        return [[int(b[0]), int(b[1]), float(b[2]) if len(b) > 2 else now] for b in blocks]

    @staticmethod
    def _parse_gap_pending(raw):
        """Outstanding range request as (start, end, sent_at), or None."""
        if not raw:
            return None
        parts = (raw.decode() if isinstance(raw, bytes) else str(raw)).split('_')
        if len(parts) < 3:
            return None
        return int(parts[0]), int(parts[1]), float(parts[2])

    async def _cleanup_epoch(self, r, prefix, dev_eui, old_epoch):
        """Drop the per-image keys of an image that was abandoned for a newer one."""
        await r.delete(
            f"{prefix}:buffer:{dev_eui}:{old_epoch}",
            f"{prefix}:state:{dev_eui}:{old_epoch}",
            f"{prefix}:started:{dev_eui}:{old_epoch}",
            f"{prefix}:missing:{dev_eui}:{old_epoch}",
            f"{prefix}:gap_pending:{dev_eui}:{old_epoch}",
            f"{prefix}:last_dl:{dev_eui}:{old_epoch}",
        )

    async def _apply_fragment(self, r, key, offset, data, received, missing_blocks, now):
        offset_end = offset + len(data)

        # Gap detection from the header's offset
        if offset > received:
            if not any(b[0] == received and b[1] == offset for b in missing_blocks):
                missing_blocks.append([received, offset, now])

        if len(data) == 0:
            return received

        if offset < received:
            new_missing = []
            for b in missing_blocks:
                if offset <= b[0] and offset_end >= b[1]: continue
                if offset <= b[0] and b[0] < offset_end < b[1]: b[0] = offset_end
                elif b[0] < offset < b[1] <= offset_end: b[1] = offset
                elif b[0] < offset and offset_end < b[1]:
                    new_missing.append([offset_end, b[1], b[2]])
                    b[1] = offset
                new_missing.append(b)
            missing_blocks[:] = new_missing

        new_len = int(await r.setrange(key, offset, data))
        # SETRANGE never sets a TTL: without this, buffers of images that never
        # complete stay in Redis forever.
        await r.expire(key, self.REASSEMBLY_TTL)
        return new_len

    async def _finalize_image(self, r, dev_eui, app_id, epoch, sense_time, buffer_key, 
                              reassembled_len, total_size, is_last, completed_key, state_key, started_key, state):
        rtsp_base = f"ImageToRtsp:{dev_eui}"
        
        img_data = await r.get(buffer_key)
        if not img_data: return
        
        img_data = img_data[:reassembled_len]
        complete = bool(total_size) and reassembled_len >= total_size

        # Update raw data even if the image is partial
        # Sharp in mjpeg-streamer can handle truncated JPEGs with failOn: 'none'
        await r.set(f"{rtsp_base}:image", img_data, ex=86400)
        await r.set(f"{rtsp_base}:sense_time", sense_time, ex=86400)

        try:
            img = Image.open(io.BytesIO(img_data))
            # (Optional) Re-save with Pillow if we want to ensure format or apply transformations
            # For now, we rely on raw data for streaming speed
            
            if complete:
                with io.BytesIO() as output:
                    img.save(output, format="JPEG")
                    jpeg_bytes = output.getvalue()
                
                transfer_sec, bytes_per_sec = self._transfer_timing(await r.getdel(started_key), total_size)
                print(f"[{dev_eui}] Reassembly complete! {len(jpeg_bytes)} bytes (Original: {total_size} bytes)")
                print(f"[{dev_eui}] {self._transfer_stats(state, transfer_sec, bytes_per_sec)}")
                if self.sessions is not None:
                    await self.sessions.release(r, dev_eui)
                await r.set(f"{rtsp_base}:image:last", jpeg_bytes, ex=86400)
                await r.set(f"{rtsp_base}:sense_time:last", sense_time, ex=86400)
                await r.set(f"{rtsp_base}:ext_triggered:last", int(state.get('ext_triggered', False)), ex=86400)
                if 'det' in state:
                    await r.set(f"{rtsp_base}:det:last", json.dumps(state['det']), ex=86400)
                else:
                    await r.delete(f"{rtsp_base}:det:last")
                if 'orientation' in state:
                    await r.set(f"{rtsp_base}:orientation:last", json.dumps(state['orientation']), ex=86400)
                else:
                    await r.delete(f"{rtsp_base}:orientation:last")
                # Notify Node.js streamer to perform composite + upload
                upload_meta = {
                    'app_id': app_id,
                    'sense_time': sense_time,
                    'system_voltage': state.get('system_voltage'),
                    'det': state.get('det'),
                    'orientation': state.get('orientation'),
                    'ext_triggered': state.get('ext_triggered', False),
                    'transfer_sec': transfer_sec,
                    'image_bytes': total_size,
                    'bytes_per_sec': bytes_per_sec,
                }
                await self._save_completed_metadata(r, dev_eui, epoch, state, 'snap', upload_meta)
                await r.set(completed_key, 1, ex=86400)
                await self._send_downlink(app_id, dev_eui, 4, epoch.to_bytes(5, 'little'))
                await r.delete(buffer_key)
                await r.delete(state_key)
                await r.set(f"{rtsp_base}:upload:ready", json.dumps(upload_meta), ex=300)
                
        except Exception as e:
            if complete:
                # Every byte is in but the JPEG cannot be decoded. Resending the same
                # bytes cannot fix that, so release the device instead of letting it
                # poll for a "done" that would never come.
                print(f"[{dev_eui}] Reassembly complete but image undecodable ({e}); releasing device")
                if self.sessions is not None:
                    await self.sessions.release(r, dev_eui)
                await r.set(completed_key, 1, ex=86400)
                await self._send_downlink(app_id, dev_eui, 4, epoch.to_bytes(5, 'little'))
                await r.delete(buffer_key)
                await r.delete(state_key)
            elif is_last:
                print(f"[{dev_eui}] Final image error: {e}")

        # Notify streamers last (even if the image is partial) so that on completion
        # upload:ready already exists when mjpeg-streamer's doUpload() runs GETDEL on it
        await r.publish(f"EdgeEye:updated:{dev_eui}", "updated")

    async def _finalize_video(self, r, dev_eui, app_id, epoch, sense_time, buffer_key,
                              total_size, completed_key, state_key, started_key, state):
        video = await r.get(buffer_key)
        if video is None or len(video) < total_size:
            return
        video = video[:total_size]
        transfer_sec, bytes_per_sec = self._transfer_timing(await r.getdel(started_key), total_size)
        video_key = f"ImageToRtsp:{dev_eui}:video:{epoch}"
        meta_key = f"{video_key}:upload:ready"
        meta = {
            'app_id': app_id, 'sense_time': sense_time,
            'system_voltage': state.get('system_voltage'),
            'ext_triggered': state.get('ext_triggered', False),
            'det': state.get('det'),
            'transfer_sec': transfer_sec, 'video_bytes': total_size,
            'bytes_per_sec': bytes_per_sec,
        }
        await r.set(video_key, video, ex=86400)
        await r.set(meta_key, json.dumps(meta), ex=86400)
        await self._save_completed_metadata(r, dev_eui, epoch, state, 'video', meta)
        await r.set(f"ImageToRtsp:{dev_eui}:sense_time:video", sense_time, ex=self.REASSEMBLY_TTL)
        await r.set(completed_key, 1, ex=86400)
        if self.sessions is not None:
            await self.sessions.release(r, dev_eui)
        await self._send_downlink(app_id, dev_eui, 4, epoch.to_bytes(5, 'little'))
        await r.delete(buffer_key, state_key)
        print(f"[{dev_eui}] Video reassembly complete: {total_size} bytes")
        await r.publish(f"EdgeEye:updated:{dev_eui}", f"video:{epoch}")

if __name__ == '__main__':
    managed = sys.argv[1:] == ['--managed']
    env = os.environ if managed else {}
    parser = argparse.ArgumentParser(description="EdgeEye Image Reassembler (Chirpstack v4 MQTT)")
    parser.add_argument("--mqtt_url", help="Chirpstack MQTT broker URL", required=not managed, default=env.get('MQTT_URL'))
    parser.add_argument("--mqtt_user", help="MQTT username", default=env.get('MQTT_USER'))
    parser.add_argument("--mqtt_pass", help="MQTT password", default=env.get('MQTT_PASS'))
    parser.add_argument("--redis_url", help="Redis URL for context storage", required=not managed, default=env.get('REDIS_URL'))
    parser.add_argument("--device_profiles", required=not managed, default=env.get('DEVICE_PROFILES', ''),
                        help="Device profiles and virtual sessions per image, e.g. "
                             "'PROFILE_A:0,PROFILE_B:2' (0 = single session, up to 2)")
    parser.add_argument("--gateway_topic_prefix", default=env.get('GATEWAY_TOPIC_PREFIX', 'kr920'),
                        help="Gateway bridge MQTT topic prefix(es), comma-separated, e.g. kr920")
    parser.add_argument("--session_devaddr_prefix", default=env.get('SESSION_DEVADDR_PREFIX', 'fe000000/7'),
                        help="DevAddr prefix for virtual sessions, outside the network's NetID range")
    args = parser.parse_args([] if managed else None)

    mqtt_info = {
        'url': args.mqtt_url.strip(),
        'user': args.mqtt_user.strip() if args.mqtt_user else None,
        'pass': (args.mqtt_pass if managed else args.mqtt_pass.strip()) if args.mqtt_pass else None
    }

    print(f"EdgeEye Reassembler starting...")

    if managed:
        try:
            asyncio.run(check_redis(args.redis_url))
        except Exception as error:
            print(f"Redis connection failed: {type(error).__name__}", file=sys.stderr)
            sys.exit(1)

    try:
        profile_sessions = parse_device_profiles(args.device_profiles, SessionManager.MAX_SESSIONS)
        if not profile_sessions and managed:
            report_worker('ready')
            sys.exit(0)
        if not profile_sessions:
            raise ValueError("set --device_profiles, e.g. PROFILE_ID:0")
    except ValueError as e:
        parser.error(f"Device profile configuration error: {e}")
    for profile_id, sessions in profile_sessions.items():
        print(f"Serving device profile {profile_id}: "
              + (f"{sessions} virtual sessions per image" if sessions else "single session"))

    session_manager = None
    if max(profile_sessions.values()) > 0:
        try:
            session_manager = SessionManager(max(profile_sessions.values()), args.gateway_topic_prefix,
                                             args.session_devaddr_prefix)
        except ValueError as e:
            print(f"Multi-session configuration error: {e}")
            sys.exit(2)
        print(f"Multi-session enabled: virtual sessions decoded from {', '.join(session_manager.gateway_topics)}, "
              f"DevAddr prefix {session_manager.devaddr_prefix}")

    processor = ImageReassembler(
        mqtt_info,
        args.redis_url.strip(),
        profile_sessions,
        session_manager=session_manager,
    )
    processor.start()
    if managed:
        signal.signal(signal.SIGTERM, lambda *_: processor.mqtt_client.disconnect())
    processor.loop_forever()
