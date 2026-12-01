SYSTEM_SLUGS={'期望登记': 'system_1', '重试队列': 'system_2', '终态归责': 'system_3'}
import json, sqlite3, hashlib
from contextlib import contextmanager

SCHEMA = """
PRAGMA foreign_keys=ON;
CREATE TABLE IF NOT EXISTS facts (
  system TEXT NOT NULL, object_id TEXT NOT NULL, version INTEGER NOT NULL,
  body TEXT NOT NULL, digest TEXT NOT NULL, status TEXT NOT NULL,
  PRIMARY KEY(system, object_id, version));
CREATE TABLE IF NOT EXISTS decisions (
  id INTEGER PRIMARY KEY AUTOINCREMENT, system TEXT NOT NULL, object_id TEXT NOT NULL,
  version INTEGER NOT NULL, capability TEXT NOT NULL, outcome TEXT NOT NULL,
  reason TEXT NOT NULL, upstream_digest TEXT NOT NULL, evidence_digest TEXT NOT NULL,
  UNIQUE(system, object_id, version, capability, upstream_digest));
  CREATE TABLE IF NOT EXISTS reports (
  id INTEGER PRIMARY KEY AUTOINCREMENT, object_id TEXT NOT NULL, digest TEXT NOT NULL,
  outcome TEXT NOT NULL, explanation TEXT NOT NULL);
"""

class Conflict(ValueError): pass

def digest(value):
    return hashlib.sha256(json.dumps(value, ensure_ascii=False, sort_keys=True).encode()).hexdigest()

class Store:
    def __init__(self, path):
        self.db=sqlite3.connect(str(path))
        self.db.row_factory=sqlite3.Row
        self.db.executescript(SCHEMA)
        for name,slug in SYSTEM_SLUGS.items():
            self.db.execute(f'CREATE TABLE IF NOT EXISTS {slug}_inputs (object_id TEXT, version INTEGER, digest TEXT, body TEXT, PRIMARY KEY(object_id,version))')
            self.db.execute(f'CREATE TABLE IF NOT EXISTS {slug}_verdicts (object_id TEXT, version INTEGER, capability TEXT, outcome TEXT, reason TEXT, evidence_digest TEXT, PRIMARY KEY(object_id,version,capability,evidence_digest))')

    def close(self): self.db.close()

    def put(self, system, object_id, version, body):
        if not isinstance(version,int) or version<1: raise ValueError('version must be positive integer')
        text=json.dumps(body,ensure_ascii=False,sort_keys=True)
        old=self.db.execute('SELECT digest FROM facts WHERE system=? AND object_id=? AND version=?',(system,object_id,version)).fetchone()
        d=digest(body)
        if old:
            if old['digest']!=d: raise Conflict('same version carries different evidence')
            return False
        maximum=self.db.execute('SELECT MAX(version) AS v FROM facts WHERE system=? AND object_id=?',(system,object_id)).fetchone()['v'] or 0
        status='stale' if version<maximum else 'current'
        with self.db:
            if status=='current':
                self.db.execute('UPDATE facts SET status=? WHERE system=? AND object_id=? AND status=?',('superseded',system,object_id,'current'))
            self.db.execute('INSERT INTO facts VALUES (?,?,?,?,?,?)',(system,object_id,version,text,d,status))
            slug=SYSTEM_SLUGS[system]
            self.db.execute(f'INSERT INTO {slug}_inputs VALUES (?,?,?,?)',(object_id,version,d,text))
        return True

    def current(self,system,object_id):
        row=self.db.execute('SELECT * FROM facts WHERE system=? AND object_id=? AND status=?',(system,object_id,'current')).fetchone()
        return dict(row) if row else None

    def history(self,system,object_id):
        return [dict(x) for x in self.db.execute('SELECT * FROM facts WHERE system=? AND object_id=? ORDER BY version',(system,object_id))]

    def decide(self,system,object_id,version,capability,outcome,reason,upstream):
        evidence={'system':system,'object_id':object_id,'version':version,'capability':capability,'outcome':outcome,'reason':reason,'upstream':upstream}
        ed=digest(evidence)
        with self.db:
            old=self.db.execute('SELECT * FROM decisions WHERE system=? AND object_id=? AND version=? AND capability=? AND upstream_digest=?',(system,object_id,version,capability,digest(upstream))).fetchone()
            if old:
                if old['evidence_digest']!=ed: raise Conflict('same decision version has changed evidence')
                return dict(old)
            self.db.execute('INSERT INTO decisions(system,object_id,version,capability,outcome,reason,upstream_digest,evidence_digest) VALUES (?,?,?,?,?,?,?,?)',(system,object_id,version,capability,outcome,reason,digest(upstream),ed))
            slug=SYSTEM_SLUGS[system]
            self.db.execute(f'INSERT INTO {slug}_verdicts VALUES (?,?,?,?,?,?)',(object_id,version,capability,outcome,reason,ed))
        return dict(self.db.execute('SELECT * FROM decisions WHERE evidence_digest=?',(ed,)).fetchone())

    def decisions(self,object_id):
        return [dict(x) for x in self.db.execute('SELECT * FROM decisions WHERE object_id=? AND id IN (SELECT MAX(id) FROM decisions WHERE object_id=? GROUP BY system, capability) ORDER BY id',(object_id,object_id))]

    def report(self,object_id,explanation):
        evidence=[(x['system'],x['version'],x['capability'],x['outcome'],x['evidence_digest']) for x in self.decisions(object_id)]
        outcome='blocked' if any(x[3] in ('deny','blocked','incomplete','quarantine') for x in evidence) else ('ready' if len({x[0] for x in evidence}) == len(SYSTEM_SLUGS) else 'incomplete')
        d=digest(evidence)
        with self.db:
            self.db.execute('INSERT INTO reports(object_id,digest,outcome,explanation) VALUES (?,?,?,?)',(object_id,d,outcome,explanation))
        return {'object_id':object_id,'digest':d,'outcome':outcome,'explanation':explanation,'evidence_count':len(evidence)}
