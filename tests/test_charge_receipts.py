from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
import json
import sqlite3

from cargowatt.charge_receipts.contracts import RunKey
from cargowatt.charge_receipts.service import Receipts
from cargowatt.model import Conflict, ContractError, Missing, Request
from tests.fixture import Base, QUERY


class TestReceipt(Base):
    def setUp(self):
        super().setUp()
        self.publish()
        self.results = self.desk.receipts
        self.key = RunKey.build(Request.parse(QUERY), self.desk.catalog.read())

    def initial(self):
        return self.results.save(self.key, 'pilot', {'items': [], 'filtered':{'SLOT_IN_USE':2}})

    def event(self, **updates):
        payload = {'event':'visit-failed', 'run':self.key.request_id, 'epoch':self.key.epoch, 'at':12100, 'failed':True}
        return payload | updates

    def test_write_once_across_concurrent_retries(self):
        with ThreadPoolExecutor(2) as workers:
            results = list(workers.map(lambda _: self.initial(), (0,1)))
        self.assertEqual(results[0], results[1])
        self.assertEqual(self.results.summary(self.key.epoch)['requests'], 1)
        self.assertEqual(self.results.summary(self.key.epoch)['filtered']['SLOT_IN_USE'], 2)

    def test_reused_request_must_match_signature(self):
        self.initial()
        alt = RunKey.build(Request.parse(QUERY | {'limit': 1}), self.desk.catalog.read())
        with self.assertRaisesRegex(Conflict, 'REUSED_REQUEST_ID'):
            self.results.replay(alt)

    def test_outcome_is_idempotent_if_identical(self):
        self.initial()
        self.assertFalse(self.results.record_outcome(self.event())['duplicate'])
        self.assertTrue(self.results.record_outcome(self.event())['duplicate'])
        self.assertEqual(self.results.observations(1, 1, 12101), {'pilot':{'total':1,'failed':1}})

    def test_event_at_end_not_visible_to_same_time_request(self):
        self.initial()
        self.results.record_outcome(self.event())
        self.assertEqual(self.results.observations(1, 1, 12100), {})
        self.assertEqual(self.results.observations(2, 1, 13000), {})

    def test_conflicting_outcome_rejected(self):
        self.initial()
        self.results.record_outcome(self.event())
        with self.assertRaisesRegex(Conflict, 'OUTCOME_ALREADY_RECORDED'):
            self.results.record_outcome(self.event(failed=False))

    def test_unlinked_event_cannot_move_metric(self):
        with self.assertRaisesRegex(Missing, 'EXPOSURE_NOT_FOUND'):
            self.results.record_outcome(self.event())
        self.assertEqual(self.results.observations(1, 1, 20000), {})

    def test_earlier_outcome_refused_by_contract(self):
        self.initial()
        with self.assertRaisesRegex(ContractError, 'OUTCOME_PRECEDES_REQUEST'):
            self.results.record_outcome(self.event(at=10000))

    def test_ordered_timeline_survives_reopen(self):
        expected = self.initial()
        renewed = self.restart().receipts
        self.assertEqual(renewed.recall_decision(1, self.key.request_id)['response'], expected)
        self.assertEqual(len(renewed.timeline(1, 12000, 1)), 1)
        self.assertEqual(renewed.timeline(1, 12001, 1), [])

    def test_observations_follow_content_version_across_epochs(self):  # TRAP-55
        self.initial()
        self.results.record_outcome(self.event())
        later = replace(self.key, epoch=2)  # same version, next generation (e.g. after a hold)
        self.results.save(later, 'pilot', {'items': []})
        self.results.record_outcome(self.event(event='visit-failed-2', epoch=2, at=12200))
        self.assertEqual(self.results.observations(1, 1, 13000), {'pilot': {'total': 2, 'failed': 2}})
        self.assertEqual(self.results.observations(2, 1, 13000), {})

    def test_outcomes_stay_with_their_content_version(self):  # TRAP-56
        self.initial()
        self.results.record_outcome(self.event())
        newer = replace(self.key, epoch=2, version=2)
        self.results.save(newer, 'pilot', {'items': []})
        self.results.record_outcome(self.event(event='visit-failed-2', epoch=2, at=12200))
        self.assertEqual(self.results.observations(1, 1, 13000), {'pilot': {'total': 1, 'failed': 1}})
        self.assertEqual(self.results.observations(2, 1, 13000), {'pilot': {'total': 1, 'failed': 1}})

    def test_save_guard_blocks_orphan_receipt(self):  # TRAP-57
        def moved():
            raise Conflict('CATALOG_MOVED_DURING_REQUEST')
        with self.assertRaisesRegex(Conflict, 'CATALOG_MOVED_DURING_REQUEST'):
            self.results.save(self.key, 'pilot', {'items': []}, guard=moved)
        self.assertEqual(self.results.summary(self.key.epoch)['requests'], 0)
        self.assertIsNone(self.results.replay(self.key))

    def test_legacy_journal_gains_version_on_open(self):
        path = self.home / 'legacy.sqlite3'
        with sqlite3.connect(path) as conn:
            conn.executescript('''
                CREATE TABLE trace (
                    kind TEXT NOT NULL CHECK (kind IN ('decision','outcome')),
                    name TEXT NOT NULL, epoch INTEGER NOT NULL, token TEXT NOT NULL,
                    occurred INTEGER NOT NULL, lane TEXT NOT NULL, body TEXT NOT NULL,
                    PRIMARY KEY (kind, epoch, name)
                );
                CREATE UNIQUE INDEX unique_feedback ON trace(token) WHERE kind='outcome';
                CREATE INDEX trace_window ON trace(kind,epoch,occurred);
            ''')
            conn.execute("INSERT INTO trace VALUES ('decision','run-1',1,'hash',12000,'pilot',?)",
                         (json.dumps({'version': 1, 'items': []}),))
            conn.execute("INSERT INTO trace VALUES ('outcome','run-1',1,'ev-1',12100,'pilot',?)",
                         (json.dumps({'failed': True}),))
        journal = Receipts(path)
        self.assertEqual(journal.observations(1, 0, 13000), {'pilot': {'total': 1, 'failed': 1}})
        self.assertEqual(journal.observations(2, 0, 13000), {})
