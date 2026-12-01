import pathlib, tempfile, unittest, json
from cloudlab.store import Store, Conflict
from cloudlab.engine import ingest, report, SYSTEMS
import cloudlab

ROOT=pathlib.Path(__file__).resolve().parents[1]
print('IMPORTED_MODULE_FILE', cloudlab.__file__)

class BusinessTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory(); self.db=Store(pathlib.Path(self.tmp.name)/'state.db')
    def tearDown(self): self.db.close();self.tmp.cleanup()
    def fixture(self,n,kind): return json.loads((ROOT/'examples'/f'generic-{n}-{kind}.json').read_text(encoding='utf-8'))
    def test_each_subsystem_and_failure(self):
        for n,system in enumerate(SYSTEMS,1):
            with self.subTest(system=system):
                result=ingest(self.db,system,self.fixture(n,'normal'))
                self.assertTrue(result);self.assertEqual(self.db.current(system,'demo')['version'],1)
                result2=ingest(self.db,system,self.fixture(n,'failure'))
                self.assertTrue(any(x['outcome']!='allow' for x in result2))
                self.assertEqual(len(self.db.history(system,'demo')),2)
    def test_idempotency_and_conflict(self):
        item=self.fixture(1,'normal'); ingest(self.db,SYSTEMS[0],item)
        ingest(self.db,SYSTEMS[0],item)
        self.assertEqual(len(self.db.history(SYSTEMS[0],'demo')),1)
        item['body']['tamper']=1
        with self.assertRaises(Conflict): ingest(self.db,SYSTEMS[0],item)
    def test_cross_system_report_changes(self):
        for n,system in enumerate(SYSTEMS,1): ingest(self.db,system,self.fixture(n,'normal'))
        old=report(self.db,'demo')
        ingest(self.db,SYSTEMS[0],self.fixture(1,'failure'))
        new=report(self.db,'demo')
        self.assertNotEqual(old['digest'],new['digest'])
        self.assertEqual(new['outcome'],'blocked')

if __name__=='__main__':unittest.main()
