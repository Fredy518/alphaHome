from monthly import *
plan=read(D/'plan.json')
def chunks(g,keys,months):
 seq=sorted({k[1] for k in keys})
 for j in range(0,len(seq),months):
  dates=set(seq[j:j+months])
  yield [k for k in keys if k[1] in dates]
def main():
 for g in sys.argv[1:]:
  previous={tuple(k) for p in D.glob('*.sent') for k in read(p)['keys']}
  keys=[k for k in plan['needed'] if k[0]==g and tuple(k) not in previous]
  if g=='ftm':keys=[k for k in keys if k[1] in read(D/'ftm_approved.json')['dates']]
  for batch in chunks(g,keys,{'global_value':24,'bond_risk':36,'nanhua':120,'ftm':24}[g]):
   label='hist_'+g+'_'+batch[0][1]+'_'+batch[-1][1]
   answers=collect(label,batch)
   if any(not x['ok'] for x in answers):
    print('Paused group pending review',g,flush=True)
    if any(x['status']=='error' for x in answers):return
    break
   sequences=defaultdict(set)
   for x in answers:sequences[tuple(x['key'][2:])].add(x['value'])
   if len(batch)>20 and min(len(v) for v in sequences.values())<2:raise RuntimeError('Static series')
   if g=='ftm':
    matched=defaultdict(dict)
    for x in answers:matched[tuple(x['key'][1:3])][x['key'][3]]=x['value']
    for pair,fields in matched.items():
     if len(fields)==3:
      pe,y,f=[fields[k] for k in grps['ftm'][1]]
      guard(0.25<y/f<4 and 1<wind.ftm_pe(fy_pe=pe,fy_profit=y,ftm_profit=f)<300,pair)
if __name__=='__main__':main()
