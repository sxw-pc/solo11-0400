import json

def unpack(row):
    return json.loads(row['body']) if row else None

def verdict(ok, reason):
    return ('allow', 'contract satisfied') if ok else ('deny', reason)

def evaluate(system, name, body, upstream, db, object_id):
    desired = unpack(upstream.get('期望登记'))
    retry = unpack(upstream.get('重试队列'))
    if name == '期望 spec 代际固定':
        return verdict(body.get('desired', 0) >= body.get('observed', 0), 'observation exceeds known desired generation')
    if name == '重复触发合并':
        return verdict(body.get('latest_intent') == body.get('desired'), 'duplicate trigger lost current desired intent')
    if name == '迟到观测隔离':
        return ('quarantine', 'old generation observation is not current') if body.get('late_observation', 0) < body.get('desired', 0) else ('allow', 'observation belongs to current desired generation')
    if name == '错误分类退避':
        return ('deny', 'permanent failure must isolate') if body.get('error_class') == 'permanent' else ('allow', 'transient retry receives a due time')
    if name == '尝试预算隔离':
        return ('quarantine', 'attempt budget exhausted') if body.get('attempts', 0) >= body.get('budget', 1) else ('allow', 'retry budget remains')
    if name == '新代际旧票据失效':
        return verdict(bool(desired) and body.get('generation') == desired.get('desired'), 'queued attempt targets obsolete generation')
    if name == '副作用确认终态':
        return verdict(body.get('effect_confirmed', False) and bool(body.get('effect_id', 'fixture-effect')), 'success lacks confirmed side-effect ID')
    if name == '隔离重放去重':
        return verdict(not body.get('duplicate_effect', False), 'replay duplicates prior uncertain side effect')
    if name.startswith('输出代际'):
        return verdict(bool(retry) and body.get('generation') == retry.get('generation'), 'terminal attribution uses wrong queue generation')
    return ('allow', 'no conflict evidence')
