from monthly import *
p=read(D/'plan.json')
pilot=read(D/'pilot.json')
valid=[]
for g in grps:
 r=[z for z in pilot if z['key'][0]==g]
 if all(z['ok'] for z in r):
  groups=defaultdict(set)
  for z in r:groups[tuple(z['key'][2:])].add(z['value'])
  guard(all(len(seq)==2 for seq in groups.values()),'flat sample')
  valid.append(g)
guard(set(valid)=={'global_value','bond_risk','nanhua'},valid)
write(D/'approved.json',dict(groups=valid,pilot_hash=sha(pilot)))
keys=[k for k in p['needed'] if k[0]=='ftm' and k[1][:7] in ('2017-06','2019-06','2021-06','2023-06','2024-06')]
guard(len(keys)==30,'boundary')
collect('boundary01',keys)
