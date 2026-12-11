"""Discover exact trace variants and directly-follows graph; no ML dependency."""
import sys,json,collections
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parent))
from common.utils import *
BASE=Path(__file__).resolve().parent
def main():
 rows=read(BASE/'data/events.csv');g=histories(rows);out=BASE/'results';out.mkdir(exist_ok=True)
 assert len({r['EventId'] for r in rows})==len(rows)
 variants=collections.Counter();examples={};edges=collections.Counter();acts=collections.Counter();extra=[];noextra=[]
 for pid,rs in g.items():
  assert rs[0]['EventType']=='process_started' and rs[-1]['EventType']=='process_completed'
  assert [int(r['EventIndex']) for r in rs]==list(range(1,len(rs)+1))
  assert all(dt(a['Timestamp'])<=dt(b['Timestamp']) for a,b in zip(rs,rs[1:]))
  route=tuple(r['ActivityName'] for r in rs);variants[route]+=1;examples.setdefault(route,pid);acts.update(set(route));edges.update(zip(route,route[1:]))
  if rs[-1]['Result']=='fulfilled':
   (extra if 'Дополнительное согласование' in route else noextra).append(float(rs[0]['Amount']))
 table=[dict(Variant=f'V{i:02}',Route=' > '.join(k),NumberOfCases=n,Share=n/len(g)) for i,(k,n) in enumerate(variants.most_common(),1)]
 write(out/'variants.csv',['Variant','Route','NumberOfCases','Share'],table)
 write(out/'variant_examples.csv',['Variant','ProcessInstanceId'],[dict(Variant=f'V{i:02}',ProcessInstanceId=examples[k]) for i,(k,n) in enumerate(variants.most_common(),1)])
 write(out/'student_transitions.csv',['SourceActivity','TargetActivity'],[dict(SourceActivity=a,TargetActivity=b) for a,b in sorted(edges)])
 write(out/'transition_counts.csv',['SourceActivity','TargetActivity','Count'],[dict(SourceActivity=a,TargetActivity=b,Count=n) for (a,b),n in sorted(edges.items())])
 write(out/'activities.csv',['Activity','Cases','Share'],[dict(Activity=a,Cases=n,Share=n/len(g)) for a,n in acts.most_common()])
 s=dict(events=len(rows),processes=len(g),variants=len(variants),activities=len(acts),transitions=len(edges),extra_cases=len(extra),extra_amount_min=min(extra),extra_amount_max=max(extra),noextra_amount_min=min(noextra),noextra_amount_max=max(noextra),endings=dict(collections.Counter(rs[-1]['ActivityName'] for rs in g.values())),sha256=fingerprint(BASE/'data/events.csv'))
 (out/'summary.json').write_text(json.dumps(s,ensure_ascii=False,indent=2),encoding='utf-8');print(json.dumps(s,ensure_ascii=False,indent=2))
if __name__=='__main__':main()
