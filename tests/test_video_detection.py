"""Video DET must be metadata, never MP4 bytes; run in Docker."""
import json
import pathlib
import struct
import sys
import unittest
from unittest.mock import AsyncMock

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / 'post-processor'))
from EdgeEye import ImageReassembler
from test_orientation import MemoryRedis


class VideoDetectionTests(unittest.IsolatedAsyncioTestCase):
    EUI = '0123456789abcdef'
    EPOCH = 1794262684
    BASE = f'ImageToRtsp:{EUI}'
    VIDEO = b'\x00\x00\x00\x18ftypmp42' + bytes(range(128))
    OBJECTS = struct.pack('<HHHHBH', 1000, 2000, 3000, 4000, 7, 60000)

    def setUp(self):
        self.r = MemoryRedis()
        self.core = ImageReassembler({}, '', {})
        self.core._send_downlink = AsyncMock()

    async def feed(self, flags, offset, data=b'', epoch=None, **extra):
        epoch = self.EPOCH if epoch is None else epoch
        raw = bytes([flags]) + epoch.to_bytes(5, 'little') + offset.to_bytes(3, 'little')
        if flags & 4:
            raw += (12000).to_bytes(2, 'little')
        await self.core._handle_image_fragment(self.r, dict(
            dev_eui=self.EUI, app_id='test', raw=raw + data,
            f_port=6, f_cnt=1, **extra))

    async def state(self):
        return json.loads(await self.r.get(f'PP:EdgeEye:state:{self.EUI}:{self.EPOCH}'))

    async def test_detection_retry_and_out_of_order_mp4(self):
        await self.r.set(f'{self.BASE}:image:last', b'previous snap')
        metadata = b'\x01' + self.OBJECTS + struct.pack('<HHHHBH', 5000, 6000, 7000, 8000, 3, 50000)
        await self.feed(0x35, len(self.VIDEO), metadata)
        state = await self.state()
        self.assertEqual(state['received'], 0)
        self.assertEqual(state['total_size'], len(self.VIDEO))
        self.assertEqual([d['class'] for d in state['det']], [7, 3])
        self.assertFalse(await self.r.exists(f'PP:EdgeEye:buffer:{self.EUI}:{self.EPOCH}'))
        await self.feed(0x10, 0, self.VIDEO[:20])
        await self.feed(0x35, len(self.VIDEO), metadata)  # ACK lost: repeat metadata before resuming MP4.
        self.assertEqual((await self.state())['received'], 20)
        await self.feed(0x12, 60, self.VIDEO[60:], session_index=1)
        self.assertFalse(await self.r.exists(f'{self.BASE}:video:{self.EPOCH}'))
        await self.feed(0x10, 20, self.VIDEO[20:60])
        key = f'{self.BASE}:video:{self.EPOCH}'
        self.assertEqual(await self.r.get(key), self.VIDEO)
        meta = json.loads(await self.r.get(f'{key}:upload:ready'))
        self.assertEqual(meta['det'], state['det'])
        self.assertEqual(meta['system_voltage'], 12.0)
        self.assertIs(meta['ext_triggered'], True)
        self.assertEqual(meta['video_bytes'], len(self.VIDEO))
        self.assertEqual(await self.r.get(f'{self.BASE}:image:last'), b'previous snap')
        self.core._send_downlink.assert_awaited_once_with(
            'test', self.EUI, 4, self.EPOCH.to_bytes(5, 'little'))
        await self.feed(1, len(self.VIDEO), self.VIDEO[:20], epoch=self.EPOCH+1)
        await self.feed(0x35, len(self.VIDEO), metadata)  # Late old DET cannot clobber new capture.
        self.assertFalse(await self.r.exists(f'{self.BASE}:det'))
        await self.feed(2, 20, self.VIDEO[20:], epoch=self.EPOCH+1)
        new_meta = json.loads(await self.r.get(f'{self.BASE}:video:{self.EPOCH+1}:upload:ready'))
        self.assertIsNone(new_meta['det'])

    async def test_malformed_detection_is_rejected_before_state_changes(self):
        for flags, data in [(0x20, b'\x01' + self.OBJECTS), (0x21, b''),
                            (0x21, self.OBJECTS), (0x21, b'\x01' + self.OBJECTS[:-1])]:
            with self.subTest(flags=flags, data=data):
                await self.feed(flags, len(self.VIDEO), data)
                self.assertEqual(self.r.values, {})
                self.assertEqual(self.r.events, [])
        self.core._send_downlink.assert_not_awaited()
