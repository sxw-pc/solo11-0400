RULE_SYSTEMS=['期望登记', '重试队列', '终态归责']
RULE_CAPABILITIES={'期望登记': ['期望 spec 代际固定', '重复触发合并', '迟到观测隔离', '期望登记冲突证据归责决定：在两个有效输入相互矛盾时选择保留或隔离并说明责任'], '重试队列': ['错误分类退避', '尝试预算隔离', '新代际旧票据失效', '重试队列冲突证据归责决定：在两个有效输入相互矛盾时选择保留或隔离并说明责任'], '终态归责': ['副作用确认终态', '隔离重放去重', '输出代际级未收敛原因和责任归属：依据执行回执与隔离项和持久化终态凭证作出独立业务裁定', '终态归责冲突证据归责决定：在两个有效输入相互矛盾时选择保留或隔离并说明责任']}

import json
from .store import Store, digest
from . import rules

SYSTEMS = RULE_SYSTEMS
CAPABILITIES = RULE_CAPABILITIES

def ingest(db,system,event):
    if system not in SYSTEMS: raise ValueError('unknown subsystem')
    object_id=event['id']; version=event['version']
    body=event['body']
    db.put(system,object_id,version,body)
    return evaluate(db,system,object_id)

def evaluate(db,system,object_id):
    row=db.current(system,object_id)
    if row is None: return []
    body=json.loads(row['body'])
    upstream={s:db.current(s,object_id) for s in SYSTEMS if s!=system}
    decisions=[]
    for name in CAPABILITIES[system]:
        if '冲突证据归责决定' in name:
            outcome,reason=('quarantine','conflicting input versions need explicit attribution') if body.get('conflict_inputs') else ('allow','no conflicting source evidence')
        else:
            outcome,reason=rules.evaluate(system,name,body,upstream,db,object_id)
        decisions.append(db.decide(system,object_id,row['version'],name,outcome,reason,{s:(v['digest'] if v else None) for s,v in upstream.items()}))
    return decisions

def reconcile(db,object_id):
    result={}
    for system in SYSTEMS:
        result[system]=evaluate(db,system,object_id)
    return result

def report(db,object_id):
    reconcile(db,object_id)
    return db.report(object_id,'Decision recomputed from current subsystem facts and recorded evidence')
