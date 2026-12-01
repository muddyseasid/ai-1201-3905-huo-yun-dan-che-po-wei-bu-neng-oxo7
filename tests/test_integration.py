import json
import subprocess
import sys
import threading
from urllib.error import HTTPError
from urllib.request import Request as Call, urlopen

from cargowatt.http_api import Server
from tests.fixture import Base, DEGRADED, QUERY, REGISTRY, SAMPLE


class TestEntryPoint(Base):
    def test_cli_demo_applies_correction_with_quarantine(self):
        output = subprocess.check_output([sys.executable,'-m','cargowatt','demo','--degraded'], text=True)
        result = json.loads(output)
        self.assertEqual(result['previous']['version'], 1)
        self.assertEqual(result['decision']['version'], 2)
        self.assertGreater(len(result['update']['rejected']), 0)
        self.assertNotIn('private', [item['key'] for item in result['decision']['items']])
        self.assertTrue(result['previous']['items'])

    def test_http_same_state_then_reopen(self):
        with Server(('127.0.0.1', 0), self.home) as server:
            runner = threading.Thread(target=server.serve_forever, kwargs={'poll_interval': .02})
            runner.start()
            try:
                base = f'http://127.0.0.1:{server.server_port}'
                def request(path, payload=None):
                    body = json.dumps(payload).encode() if payload is not None else None
                    req = Call(base+path, data=body, headers={'Content-Type':'application/json'})
                    with urlopen(req, timeout=3) as res:
                        self.assertEqual(res.status, 200)
                        return json.load(res)

                self.assertIn('/find-charge', request('/routes')['POST'])
                self.assertEqual(request('/healthz')['epoch'], 0)
                one = request('/releases', REGISTRY)
                first = request('/find-charge', QUERY)
                self.assertEqual((one['version'], first['version']), (1,1))
                self.assertTrue(first['items'])
                self.assertEqual(request('/find-charge', QUERY), first)
                two = request('/releases', DEGRADED)
                self.assertEqual(len(two['rejected']), 1)
                with self.assertRaises(HTTPError) as error:
                    request('/releases', DEGRADED)
                self.assertEqual(error.exception.code, 409)
                error.exception.close()
                self.assertEqual(request('/activity')['generation']['version'], 2)
            finally:
                server.shutdown()
                runner.join(timeout=3)
        self.assertEqual(self.restart().status()['version'], 2)


class TestGenerationLifecycle(Base):
    def find(self, request_id, at=12000):
        return self.desk.find(QUERY | {'request_id': request_id, 'at': at})

    def fail(self, run, epoch, at=12100):
        return self.desk.receipts.record_outcome(
            {'event': f'ev-{run}', 'run': run, 'epoch': epoch, 'at': at, 'failed': True})

    def test_hold_blocks_replay_and_counts_suspended(self):
        self.publish()
        first = self.find('day-shift')
        self.assertEqual(first['epoch'], 1)
        self.assertIn('first', [item['key'] for item in first['items']])
        held = self.hold(1)
        self.assertEqual((held['epoch'], held['version']), (2, 1))
        second = self.find('day-shift')
        self.assertEqual(second['epoch'], 2)
        self.assertNotEqual(second, first)
        self.assertNotIn('first', [item['key'] for item in second['items']])
        self.assertEqual(second['filtered']['LIVE_HOLD'], 1)
        self.assertEqual(self.find('day-shift'), second)  # idempotent within the new generation

    def test_failure_pressure_survives_hold(self):  # TRAP-55, TRAP-58
        self.publish()
        for index in range(3):
            self.find(f'run-{index}')
            self.fail(f'run-{index}', 1)
        self.hold(1)
        self.assertEqual(self.desk.receipts.observations(1, 0, 12200), {'standard': {'total': 3, 'failed': 3}})
        result = self.find('after-hold', at=12200)
        self.assertEqual(result['route'], 'standard')
        self.assertEqual(result['route_reason'], 'RECENT_FAILURE_PRESSURE')
        self.assertEqual(result['decision'], 'NEEDS_REVIEW')
        self.assertEqual(result['filtered']['LIVE_HOLD'], 1)

    def test_rollback_isolates_failure_records_by_version(self):  # TRAP-56
        self.publish()
        self.find('v1-run')
        self.desk.catalog.promote({'expected_epoch': 1, 'records': [SAMPLE | {'revision': 2}]})
        for index in range(3):
            self.find(f'v2-run-{index}')
            self.fail(f'v2-run-{index}', 2)
        restored = self.desk.catalog.restore({'expected_epoch': 2, 'version': 1})
        self.assertEqual((restored['epoch'], restored['version']), (3, 1))
        result = self.find('after-rollback', at=12200)
        self.assertEqual(result['version'], 1)
        self.assertEqual(result['route_reason'], 'DEFAULT_ROUTE')
        self.assertEqual(result['decision'], 'SUGGESTED')
        self.assertEqual(self.desk.receipts.observations(1, 0, 12200), {})
        self.assertEqual(self.desk.receipts.observations(2, 0, 12200), {'standard': {'total': 3, 'failed': 3}})

    def test_receipt_skipped_when_generation_drifts(self):  # TRAP-57
        self.publish()
        original = self.desk.catalog.read
        reads = []
        def drifting():
            if len(reads) == 1:  # drift right before the receipt write
                self.hold(reads[0])
            snapshot = original()
            reads.append(snapshot.epoch)
            return snapshot
        self.desk.catalog.read = drifting
        try:
            result = self.find('drift-check')
        finally:
            self.desk.catalog.read = original
        self.assertEqual(result['epoch'], 2)
        self.assertEqual(self.desk.receipts.summary(1)['requests'], 0)  # no orphan under the stale generation
        self.assertEqual(self.desk.receipts.summary(2)['requests'], 1)

    def test_funnel_tracks_content_version(self):
        self.publish()
        self.find('run-a')
        self.fail('run-a', 1)
        report = self.desk.funnel({'at': 12200, 'version': 1})
        self.assertEqual(report['version'], 1)
        self.assertEqual(report['windows'][0]['observed'], 1)
        self.assertEqual(report['windows'][0]['failed'], 1)
        empty = self.desk.funnel({'at': 12200, 'version': 2})
        self.assertEqual(empty['windows'][0]['observed'], 0)
        via_epoch = self.desk.funnel({'at': 12200, 'epoch': 1})
        self.assertEqual(via_epoch['windows'][0]['failed'], 1)
