"""Exercise FPort 2 MQTT receipts and subscription grants in Docker."""
import base64
import json
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, call, patch

from paho.mqtt.client import MQTT_ERR_SUCCESS
from paho.mqtt.packettypes import PacketTypes
from paho.mqtt.reasoncodes import ReasonCode

from test_orientation import ImageReassembler, MemoryRedis


class FailureReportTests(unittest.IsolatedAsyncioTestCase):
    EUI = '0123456789abcdef'
    TOPIC = f'application/test/device/{EUI}/event/up'
    CHANNEL = f'EdgeEye:updated:{EUI}'

    def setUp(self):
        self.redis = MemoryRedis()
        self.sessions = MagicMock(gateway_topics=['kr920/gateway/+/event/up'])
        self.sessions.is_gateway_topic.return_value = False
        self.sessions.release = AsyncMock()
        self.core = ImageReassembler({}, '', {'profile': 1}, self.sessions)
        self.core.worker_probe = False
        self.core._message_count = 0
        redis_client = MagicMock()
        redis_client.__aenter__.return_value = self.redis
        redis_factory = patch('EdgeEye.redis.Redis', return_value=redis_client)
        redis_factory.start()
        self.addCleanup(redis_factory.stop)

    async def receive(self, raw):
        payload = json.dumps({
            'deviceInfo': {'devEui': self.EUI, 'applicationId': 'test', 'deviceProfileId': 'profile'},
            'fPort': 2, 'fCnt': 1, 'data': base64.b64encode(raw).decode(),
        })
        with patch('EdgeEye.asyncio.run_coroutine_threadsafe') as schedule:
            self.core._on_mqtt_message(None, None, SimpleNamespace(topic=self.TOPIC, payload=payload))
        self.assertEqual(schedule.call_count, 1)
        await schedule.call_args.args[0]

    def assert_report(self, index, category, sub_code, description, voltage):
        channel, event = self.redis.events[index]
        self.assertEqual(channel, self.CHANNEL)
        prefix, payload = event.split(':', 1)
        self.assertEqual(prefix, 'failure')
        self.assertEqual(json.loads(payload), {'app_id': 'test', 'data': {
            'failure': {'category': category, 'sub_code': sub_code, 'description': description},
            'system_voltage': voltage,
        }})

    async def test_valid_duplicate_busy_and_unknown_reports(self):
        for _ in range(2):
            await self.receive(bytes.fromhex('01 23 e0 2e'))
        await self.receive(bytes.fromhex('02 02 00 00'))
        await self.receive(bytes.fromhex('f0 00 01 00'))
        await self.receive(bytes.fromhex('01 23 e0'))
        await self.receive(bytes.fromhex('02 03 e0 2e 00'))
        self.assertEqual(len(self.redis.events), 4)
        self.assert_report(0, 1, 35, 'JPEG or video encoding', 12.0)
        self.assertEqual(self.redis.events[0], self.redis.events[1])
        self.assert_report(2, 2, 2, 'Busy', 0.0)
        self.assert_report(3, 240, 0, 'Unknown failure code', 0.001)
        self.sessions.release.assert_not_awaited()

    async def test_send_error_releases_virtual_sessions_and_publishes_report(self):
        await self.receive(bytes.fromhex('02 03 e0 2e'))
        self.sessions.release.assert_awaited_once_with(self.redis, self.EUI)
        self.assert_report(0, 2, 3, 'USB interrupt', 12.0)

    async def test_virtual_session_report_uses_the_parent_application(self):
        await self.redis.set(f'PP:EdgeEye:parent_app:{self.EUI}', 'test')
        await self.core._process_uplink({
            'dev_eui': self.EUI, 'app_id': None, 'f_port': 2, 'session_index': 1,
            'raw': bytes.fromhex('00 02 00 00'),
        })
        self.assert_report(0, 0, 2, 'Boot SRAM self-test', 0.0)

    def test_requests_qos_two_and_accepts_lower_grants(self):
        client = MagicMock()
        client.subscribe.side_effect = [(MQTT_ERR_SUCCESS, 1), (MQTT_ERR_SUCCESS, 2)]
        self.core._on_mqtt_connect(client, None, None, 0, None)
        self.assertEqual(client.subscribe.call_args_list, [
            call('application/+/device/+/event/up', qos=2),
            call('kr920/gateway/+/event/up', qos=2),
        ])
        with patch('EdgeEye.report_worker') as ready:
            self.core._on_mqtt_subscribe(client, None, 1, [ReasonCode(PacketTypes.SUBACK, identifier=0)], None)
            ready.assert_not_called()
            self.core._on_mqtt_subscribe(client, None, 2, [ReasonCode(PacketTypes.SUBACK, identifier=1)], None)
            ready.assert_called_once_with('ready')
