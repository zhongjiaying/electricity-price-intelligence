from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sys
import unittest
from unittest.mock import patch
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'jobs'))
from google.api_core.exceptions import NotFound, PreconditionFailed
from live_service import Lease, active_until, run


class FakeBucket:
    def __init__(self):
        self.data, self.version = None, 0
    def blob(self, name):
        bucket = self
        class Blob:
            generation = None
            def reload(self):
                if bucket.data is None: raise NotFound('missing')
                self.generation = bucket.version
            def download_as_bytes(self, if_generation_match):
                if bucket.version != if_generation_match: raise PreconditionFailed('stale')
                return bucket.data.encode()
            def upload_from_string(self, value, content_type, if_generation_match):
                if bucket.version != if_generation_match: raise PreconditionFailed('stale')
                bucket.data = value
                bucket.version += 1
                self.generation = bucket.version
        return Blob()


class RuntimeGuardsTests(unittest.TestCase):
    def test_active_owner_blocks_second_service(self):
        bucket = FakeBucket()
        first, second = Lease(bucket, 'lease', 'a'), Lease(bucket, 'lease', 'b')
        first.acquire()
        with self.assertRaises(RuntimeError): second.acquire()
        first.release()
        second.acquire()
        self.assertEqual(json.loads(bucket.data)['owner'], 'b')
        with self.assertRaises(PreconditionFailed): first.renew()
        with self.assertRaises(PreconditionFailed): first.release()

    def test_expired_owner_can_be_replaced(self):
        bucket = FakeBucket()
        bucket.data = json.dumps({'owner':'old', 'expires_utc':(datetime.now(timezone.utc)-timedelta(minutes=1)).isoformat()})
        bucket.version = 5
        lease = Lease(bucket, 'lease', 'new')
        lease.acquire()
        self.assertEqual(bucket.version, 6)
        self.assertEqual(json.loads(bucket.data)['owner'], 'new')

    def test_deadline_prevents_clients_or_source_calls(self):
        with patch('live_service.storage.Client') as client:
            run({'stop_utc':'2020-01-01T00:00:00Z'})
            client.assert_not_called()
        self.assertEqual(active_until('2026-12-12T00:00:00-06:00').isoformat(), '2026-12-12T06:00:00+00:00')
        with self.assertRaises(ValueError): active_until('2026-12-12T00:00:00')
