import json, pathlib, tempfile, unittest
from cloudlab.store import Store
from cloudlab.engine import SYSTEMS, CAPABILITIES, ingest, report

ROOT=pathlib.Path(__file__).resolve().parents[1]

class ContractTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.db=Store(pathlib.Path(self.tmp.name)/'state.sqlite')
    def tearDown(self):self.db.close();self.tmp.cleanup()
    def fixture(self,n,kind='normal'):
        return json.loads((ROOT/'examples'/f'generic-{n}-{kind}.json').read_text(encoding='utf-8'))
    def test_each_capability_has_persisted_verdict(self):
        for n,system in enumerate(SYSTEMS,1):
            actual=ingest(self.db,system,self.fixture(n))
            self.assertEqual(set(CAPABILITIES[system]),{x['capability'] for x in actual})
            self.assertEqual(self.db.db.execute(f'SELECT COUNT(*) FROM system_{n}_inputs').fetchone()[0],1)
            self.assertEqual(self.db.db.execute(f'SELECT COUNT(*) FROM system_{n}_verdicts').fetchone()[0],len(actual))
    def test_stale_version_cannot_replace_current(self):
        ingest(self.db,SYSTEMS[0],self.fixture(1,'failure'))
        ingest(self.db,SYSTEMS[0],self.fixture(1,'normal'))
        self.assertEqual(self.db.current(SYSTEMS[0],'demo')['version'],2)
        self.assertEqual(self.db.history(SYSTEMS[0],'demo')[0]['status'],'stale')
    def test_conflicting_inputs_are_quarantined(self):
        item=self.fixture(1);item['body']['conflict_inputs']=True
        actual=ingest(self.db,SYSTEMS[0],item)
        self.assertTrue(any(x['outcome']=='quarantine' for x in actual))
        self.assertEqual(report(self.db,'demo')['outcome'],'blocked')
    def test_report_uses_current_decision_evidence(self):
        for n,system in enumerate(SYSTEMS,1):ingest(self.db,system,self.fixture(n))
        first=report(self.db,'demo');second=report(self.db,'demo')
        self.assertEqual(first['digest'],second['digest'])
        self.assertEqual(first['evidence_count'],len(self.db.decisions('demo')))
    def test_failure_preserves_previous_evidence(self):
        for n,system in enumerate(SYSTEMS,1):
            ingest(self.db,system,self.fixture(n));ingest(self.db,system,self.fixture(n,'failure'))
            rows=self.db.history(system,'demo')
            self.assertEqual([x['version'] for x in rows],[1,2])
            self.assertEqual([x['status'] for x in rows],['superseded','current'])
