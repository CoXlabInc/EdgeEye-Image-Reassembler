"""Run in the reassembler Docker image; exercise real fragment/state/JPEG paths."""
import io
import json
import pathlib
import struct
import sys
import unittest
from unittest.mock import AsyncMock

from PIL import Image

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / 'post-processor'))
from EdgeEye import ImageReassembler


class MemoryRedis:
    def __init__(self):
        self.values = {}
        self.events = []

    async def get(self, key):
        return self.values.get(key)

    async def set(self, key, value, **kwargs):
        self.values[key] = value if isinstance(value, bytes) else str(value).encode()
        return True

    async def delete(self, *keys):
        return sum(self.values.pop(key, None) is not None for key in keys)

    async def exists(self, key):
        return key in self.values

    async def getdel(self, key):
        return self.values.pop(key, None)

    async def expire(self, key, seconds):
        return key in self.values

    async def setrange(self, key, offset, data):
        value = bytearray(self.values.get(key, b''))
        if len(value) < offset + len(data):
            value.extend(b'\x00' * (offset + len(data) - len(value)))
        value[offset:offset + len(data)] = data
        self.values[key] = bytes(value)
        return len(value)

    async def publish(self, channel, message):
        self.events.append((channel, message))

    def pipeline(self):
        return MemoryPipeline(self)


class MemoryPipeline:
    def __init__(self, redis):
        self.redis = redis
        self.commands = []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        pass

    def set(self, key, value, **kwargs):
        self.commands.append((self.redis.set, (key, value), kwargs))

    def publish(self, channel, message):
        self.commands.append((self.redis.publish, (channel, message), {}))

    async def execute(self):
        for command, args, kwargs in self.commands:
            await command(*args, **kwargs)


class OrientationTests(unittest.IsolatedAsyncioTestCase):
    EUI = '0123456789abcdef'
    EPOCH = 1794262684
    BASE = f'ImageToRtsp:{EUI}'
    ANGLES = {'roll': -36.23, 'pitch': 4.35, 'heading': 89.74}

    def setUp(self):
        self.r = MemoryRedis()
        self.core = ImageReassembler({}, '', {})
        self.core._send_downlink = AsyncMock()
        with io.BytesIO() as output:
            Image.new('RGB', (32, 32), 'navy').save(output, format='JPEG')
            self.jpeg = output.getvalue()

    def state_key(self, epoch=None):
        return f'PP:EdgeEye:state:{self.EUI}:{epoch or self.EPOCH}'

    def buffer_key(self, epoch=None):
        return f'PP:EdgeEye:buffer:{self.EUI}:{epoch or self.EPOCH}'

    async def fragment(self, flags, offset, data=b'', *, voltage=False,
                       angles=(-3623, 435, 8974), epoch=None, port=1):
        header = bytes([flags]) + (epoch or self.EPOCH).to_bytes(5, 'little') + offset.to_bytes(3, 'little')
        if voltage:
            header += (3300).to_bytes(2, 'little')
        if flags & 0x40:
            header += struct.pack('<hhH', *angles)
        await self.send(header + data, port)

    async def send(self, raw, port=1):
        await self.core._handle_image_fragment(self.r, {
            'dev_eui': self.EUI, 'app_id': 'test', 'f_port': port, 'f_cnt': 1, 'raw': raw,
        })

    async def read_json(self, key):
        raw = await self.r.get(key)
        return json.loads(raw) if raw else None

    def early_metadata(self):
        return [json.loads(message.removeprefix('metadata:'))
                for channel, message in self.r.events
                if channel == f'EdgeEye:updated:{self.EUI}' and message.startswith('metadata:')]

    async def test_voltage_orientation_and_detection_combinations(self):
        obj = struct.pack('<HHHHBH', 1000, 2000, 3000, 4000, 7, 60000)
        for voltage in (False, True):
            for orientation in (False, True):
                for detection in (False, True):
                    with self.subTest(voltage=voltage, orientation=orientation, detection=detection):
                        self.r = MemoryRedis()
                        flags = 1 | (4 if voltage else 0) | (0x40 if orientation else 0) | (0x20 if detection else 0)
                        data = b'\x00' + obj if detection else self.jpeg[:200]
                        await self.fragment(flags, len(self.jpeg), data, voltage=voltage)
                        state = await self.read_json(self.state_key())
                        self.assertEqual(state['received'], 0 if detection else 200)
                        if detection:
                            self.assertEqual(len(state['det']), 1)
                            self.assertEqual(state['det'][0]['class'], 7)
                            self.assertFalse(await self.r.exists(self.buffer_key()))
                        else:
                            self.assertEqual(await self.r.get(self.buffer_key()), self.jpeg[:200])
                        self.assertEqual(state.get('orientation'), self.ANGLES if orientation else None)
                        self.assertEqual(state.get('system_voltage'), 3.3 if voltage else None)
                        start = 0 if detection else 200
                        await self.fragment(2, start, self.jpeg[start:])
                        meta = await self.read_json(f'{self.BASE}:upload:ready')
                        self.assertEqual(meta['orientation'], self.ANGLES if orientation else None)
                        self.assertEqual(meta['image_bytes'], len(self.jpeg))
                        self.assertEqual(await self.read_json(f'{self.BASE}:orientation:last'), self.ANGLES if orientation else None)
                        image = Image.open(io.BytesIO(await self.r.get(f'{self.BASE}:image:last')))
                        self.assertEqual(image.size, (32, 32))

    async def test_invalid_heading_and_angle_boundaries(self):
        await self.fragment(0x41, len(self.jpeg), self.jpeg[:200], angles=(-18000, 9000, 0xFFFF))
        self.assertEqual(await self.read_json(f'{self.BASE}:orientation'),
                         {'roll': -180.0, 'pitch': 90.0, 'heading': None})
        await self.fragment(0x41, len(self.jpeg), self.jpeg[:200], angles=(18000, -9000, 35999), epoch=self.EPOCH+1)
        self.assertEqual(await self.read_json(f'{self.BASE}:orientation'),
                         {'roll': 180.0, 'pitch': -90.0, 'heading': 359.99})

    async def test_invalid_values_are_skipped_without_shifting_jpeg(self):
        for angles in ((18001, 0, 0), (0, -9001, 0), (0, 0, 36000)):
            with self.subTest(angles=angles):
                self.r = MemoryRedis()
                await self.fragment(0x41, len(self.jpeg), self.jpeg[:200], angles=angles)
                self.assertEqual(await self.r.get(self.buffer_key()), self.jpeg[:200])
                self.assertIsNone(await self.read_json(f'{self.BASE}:orientation'))

    async def test_truncated_extensions_do_not_mutate_state(self):
        for voltage in (False, True):
            header = bytes([0x41 | (4 if voltage else 0)]) + self.EPOCH.to_bytes(5, 'little') + len(self.jpeg).to_bytes(3, 'little')
            if voltage:
                header += (3300).to_bytes(2, 'little')
            header += struct.pack('<hhH', -3623, 435, 8974)
            for cut in range(len(header)):
                await self.send(header[:cut])
                self.assertEqual(self.r.values, {})
                self.assertEqual(self.r.events, [])

    async def test_orientation_on_middle_fragment_or_video_is_rejected(self):
        for flags, port in ((0x40, 1), (0x41, 6)):
            await self.fragment(flags, 200, b'data', port=port)
            self.assertEqual(self.r.values, {})
        self.core._send_downlink.assert_not_awaited()

    async def test_detection_first_retry_preserves_progress_and_measurement(self):
        obj = struct.pack('<HHHHBH', 1000, 2000, 3000, 4000, 7, 60000)
        await self.fragment(0x61, len(self.jpeg), b'\x00' + obj)
        await self.fragment(0, 0, self.jpeg[:200])
        await self.fragment(0x61, len(self.jpeg), b'\x00' + obj, angles=(100, 200, 300))
        state = await self.read_json(self.state_key())
        self.assertEqual(state['received'], 200)
        self.assertEqual(state['orientation'], self.ANGLES)
        self.assertEqual(await self.r.get(self.buffer_key()), self.jpeg[:200])
        await self.fragment(2, 200, self.jpeg[200:])
        self.assertEqual((await self.read_json(f'{self.BASE}:upload:ready'))['orientation'], self.ANGLES)
        # A late retry after completion cannot overwrite the next photo's data.
        await self.fragment(0x41, len(self.jpeg), self.jpeg[:200], epoch=self.EPOCH+1, angles=(0, 0, 0))
        await self.fragment(0x61, len(self.jpeg), b'\x00' + obj)
        self.assertEqual(await self.read_json(f'{self.BASE}:orientation'), {'roll': 0.0, 'pitch': 0.0, 'heading': 0.0})

    async def test_legacy_image_clears_previous_orientation(self):
        await self.fragment(0x41, len(self.jpeg), self.jpeg)
        self.assertEqual(await self.read_json(f'{self.BASE}:orientation:last'), self.ANGLES)
        await self.fragment(1, len(self.jpeg), self.jpeg[:200], epoch=self.EPOCH+1)
        self.assertIsNone(await self.read_json(f'{self.BASE}:orientation'))
        self.assertEqual(await self.read_json(f'{self.BASE}:orientation:last'), self.ANGLES)
        await self.fragment(2, 200, self.jpeg[200:], epoch=self.EPOCH+1)
        self.assertIsNone(await self.read_json(f'{self.BASE}:orientation:last'))
        self.assertIsNone((await self.read_json(f'{self.BASE}:upload:ready'))['orientation'])

    async def test_header_only_first_fragment(self):
        await self.fragment(0x45, len(self.jpeg), voltage=True)
        state = await self.read_json(self.state_key())
        self.assertEqual(state['received'], 0)
        self.assertEqual(state['orientation'], self.ANGLES)
        await self.fragment(2, 0, self.jpeg)
        self.assertEqual((await self.read_json(f'{self.BASE}:upload:ready'))['orientation'], self.ANGLES)

    async def test_external_trigger_with_voltage_orientation_and_detection(self):
        obj = struct.pack('<HHHHBH', 1000, 2000, 3000, 4000, 7, 60000)
        for triggered in (False, True):
            for voltage in (False, True):
                for detection in (False, True):
                    with self.subTest(triggered=triggered, voltage=voltage, detection=detection):
                        self.r = MemoryRedis()
                        metadata = triggered or detection
                        flags = 0x41 | (4 if voltage else 0) | (0x20 if metadata else 0)
                        data = self.jpeg[:200]
                        if metadata:
                            data = bytes([triggered]) + (obj if detection else b'')
                        await self.fragment(flags, len(self.jpeg), data, voltage=voltage)
                        state = await self.read_json(self.state_key())
                        self.assertIs(state['ext_triggered'], triggered)
                        self.assertEqual(state['app_id'], 'test')
                        self.assertEqual(state['f_port'], 1)
                        self.assertEqual(await self.r.get(f'{self.BASE}:ext_triggered'), b'1' if triggered else b'0')
                        self.assertEqual(state['received'], 0 if metadata else 200)
                        if detection:
                            self.assertEqual(state['det'][0]['class'], 7)
                        if metadata:
                            self.assertFalse(await self.r.exists(self.buffer_key()))
                        else:
                            self.assertEqual(await self.r.get(self.buffer_key()), self.jpeg[:200])
                        early = self.early_metadata()
                        self.assertEqual(len(early), int(metadata))
                        if early:
                            self.assertIs(early[0]['ext_triggered'], triggered)
                            self.assertEqual(early[0]['det'], state.get('det'))
                            self.assertEqual(early[0]['orientation'], self.ANGLES)
                        self.assertIsNone(await self.read_json(f'{self.BASE}:upload:ready'))
                        start = 0 if metadata else 200
                        await self.fragment(2, start, self.jpeg[start:])
                        meta = json.loads(await self.r.getdel(f'{self.BASE}:upload:ready'))
                        snapshot = await self.read_json(f'{self.BASE}:metadata:snap')
                        self.assertEqual(snapshot, {
                            **meta, 'reassembly_id': self.EPOCH, 'f_port': 1,
                            'per_session': {'s0': 1 if metadata else 2}, 'fragments_received': 2,
                        })
                        self.assertIs(meta['ext_triggered'], triggered)
                        self.assertEqual(meta['orientation'], self.ANGLES)
                        self.assertEqual(await self.r.get(f'{self.BASE}:ext_triggered:last'), b'1' if triggered else b'0')
                        self.assertEqual(Image.open(io.BytesIO(await self.r.get(f'{self.BASE}:image:last'))).size, (32, 32))

    async def test_external_trigger_survives_retries_and_resets_on_next_snap(self):
        await self.fragment(0x21, len(self.jpeg), b'\x01')
        # Retried first and middle fragments leave the accepted flag intact.
        await self.fragment(1, len(self.jpeg), self.jpeg[:200])
        await self.fragment(0, 200, self.jpeg[200:300])
        self.assertIs((await self.read_json(self.state_key()))['ext_triggered'], True)
        await self.fragment(2, 300, self.jpeg[300:])
        self.assertIs((await self.read_json(f'{self.BASE}:upload:ready'))['ext_triggered'], True)
        await self.fragment(1, len(self.jpeg), self.jpeg[:200], epoch=self.EPOCH+1)
        self.assertEqual(await self.r.get(f'{self.BASE}:ext_triggered'), b'0')
        self.assertEqual(await self.r.get(f'{self.BASE}:ext_triggered:last'), b'1')
        # A completed old image's retry must not re-mark the new image.
        await self.fragment(0x21, len(self.jpeg), b'\x01')
        self.assertEqual(await self.r.get(f'{self.BASE}:ext_triggered'), b'0')
        await self.fragment(2, 200, self.jpeg[200:], epoch=self.EPOCH+1)
        self.assertIs((await self.read_json(f'{self.BASE}:upload:ready'))['ext_triggered'], False)
        self.assertEqual(await self.r.get(f'{self.BASE}:ext_triggered:last'), b'0')
        self.assertEqual([meta['ext_triggered'] for meta in self.early_metadata()], [True])

    async def test_external_trigger_video_metadata_and_payload(self):
        video = b'\x00\x00\x00\x18ftypmp42' + bytes(range(128))
        for triggered in (False, True):
            with self.subTest(triggered=triggered):
                self.r = MemoryRedis()
                await self.fragment(0x25 if triggered else 5, len(video),
                                    b'\x01' if triggered else video[:20], voltage=True, port=6)
                state = await self.read_json(self.state_key())
                self.assertEqual(state['f_port'], 6)
                self.assertEqual(state['received'], 0 if triggered else 20)
                self.assertEqual(await self.r.get(f'{self.BASE}:sense_time:video'), state['sense_time'].encode())
                self.assertIsNone(await self.r.get(f'{self.BASE}:sense_time'))
                early = self.early_metadata()
                self.assertEqual(len(early), int(triggered))
                if early:
                    self.assertIs(early[0]['ext_triggered'], True)
                    self.assertIsNone(early[0]['det'])
                start = 0 if triggered else 20
                await self.fragment(2, start, video[start:], port=6)
                key = f'{self.BASE}:video:{self.EPOCH}'
                self.assertEqual(await self.r.get(key), video)
                meta = json.loads(await self.r.getdel(f'{key}:upload:ready'))
                self.assertIs(meta['ext_triggered'], triggered)
                self.assertEqual(await self.read_json(f'{self.BASE}:metadata:video'), {
                    **meta, 'reassembly_id': self.EPOCH, 'f_port': 6,
                    'per_session': {'s0': 1 if triggered else 2}, 'fragments_received': 2,
                })
                self.assertEqual(await self.r.get(f'{self.BASE}:ext_triggered'), b'1' if triggered else b'0')
                self.assertFalse(await self.r.exists(f'{self.BASE}:ext_triggered:last'))

    async def test_missing_first_fragment_publishes_external_trigger_on_retry(self):
        await self.fragment(0, 200, self.jpeg[200:300])
        self.assertIsNone(await self.r.get(f'{self.BASE}:ext_triggered'))
        self.assertEqual(self.early_metadata(), [])
        self.core._send_downlink.assert_awaited_once_with(
            'test', self.EUI, 4, self.EPOCH.to_bytes(5, 'little') + bytes(3))
        obj = struct.pack('<HHHHBH', 1000, 2000, 3000, 4000, 7, 60000)
        for _ in range(2):
            await self.fragment(0x21, len(self.jpeg), b'\x01' + obj)
        self.assertEqual(await self.r.get(f'{self.BASE}:ext_triggered'), b'1')
        early = self.early_metadata()
        self.assertEqual(len(early), 1)
        self.assertIs(early[0]['ext_triggered'], True)
        self.assertEqual(early[0]['det'][0]['class'], 7)
        await self.fragment(2, 0, self.jpeg)
        self.assertEqual(await self.r.get(f'{self.BASE}:image'), self.jpeg)
        self.assertIs((await self.read_json(f'{self.BASE}:upload:ready'))['ext_triggered'], True)

    async def test_video_payload_and_metadata_are_unchanged(self):
        video = b'\x00\x00\x00\x18ftypmp42' + bytes(range(128))
        await self.fragment(5, len(video), video[:20], voltage=True, port=6)
        await self.fragment(2, 20, video[20:], port=6)
        key = f'{self.BASE}:video:{self.EPOCH}'
        self.assertEqual(await self.r.get(key), video)
        meta = await self.read_json(f'{key}:upload:ready')
        self.assertEqual(meta['video_bytes'], len(video))
        self.assertNotIn('orientation', meta)
        self.assertEqual(meta['system_voltage'], 3.3)
