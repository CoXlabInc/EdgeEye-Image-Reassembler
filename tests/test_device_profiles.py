"""Run in Docker; validate profile configuration and startup rejection paths."""
import pathlib
import subprocess
import sys
import unittest

SOURCE = pathlib.Path(__file__).resolve().parents[1] / 'post-processor'
sys.path.insert(0, str(SOURCE))
from EdgeEye import parse_device_profiles


class DeviceProfilesTests(unittest.TestCase):
    def test_single_profile_and_mixed_session_counts(self):
        self.assertEqual(parse_device_profiles('one', 2), {'one': 0})
        self.assertEqual(parse_device_profiles(' one:0, two:2, three:1 ', 2),
                         {'one': 0, 'two': 2, 'three': 1})

    def test_invalid_profiles(self):
        for spec in ('one:3', 'one:-1', 'one:bad', ':1', 'one:0,one:2'):
            with self.subTest(spec=spec), self.assertRaises(ValueError):
                parse_device_profiles(spec, 2)

    def test_startup_rejects_missing_empty_invalid_and_removed_options(self):
        for args in ([], ['--device_profiles', ''], ['--device_profiles', ' , '],
                     ['--device_profiles', 'one:3'],
                     ['--device_profiles', 'one:0', '--device_profile_id', 'one'],
                     ['--device_profiles', 'one:0', '--multi_session', '1'],
                     ['--device_profiles', 'one:0', '--num_sessions', '2']):
            with self.subTest(args=args):
                result = subprocess.run(
                    [sys.executable, str(SOURCE / 'EdgeEye.py'),
                     '--mqtt_url', 'tcp://localhost:1883', '--redis_url', 'redis://localhost', *args],
                    capture_output=True, text=True, timeout=10)
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertIn('error:', result.stderr)


if __name__ == '__main__':
    unittest.main()
