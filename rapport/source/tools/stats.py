import json, sys, collections, math, statistics as st
hist, fac_path, out = sys.argv[1], sys.argv[2], sys.argv[3]
ev=[json.loads(l) for l in open(hist,encoding='utf-8')]
fac={}
for l in open(fac_path,encoding='utf-8'):
    l=l.strip()
    if l: d=json.loads(l); fac[d['facility_id']]=d
R={}
R['n_raw']=len(ev)
# Jalon 1 (raw)
cs=[e for e in ev if e['status']=='CARE_STARTED']
city=collections.defaultdict(lambda:[0,0])
for e in cs: city[e['city']][0]+=e['wait_minutes']; city[e['city']][1]+=1
R['j1_city']={c:(v[1],round(v[0]/v[1],2)) for c,v in sorted(city.items())}
R['j1_prio']=dict(sorted(collections.Counter(e['priority'] for e in ev if e['status']=='TRIAGED').items()))
R['j1_top5']=collections.Counter(e['facility_id'] for e in cs).most_common(5)
R['status_raw']=dict(collections.Counter(e['status'] for e in ev))
# Silver dedup
seen=set(); sil=[]
for e in sorted(ev,key=lambda e:e['event_time']):
    k=(e['visit_id'],e['status'])
    if k in seen: continue
    seen.add(k); sil.append(e)
R['n_silver']=len(sil); R['n_visits']=len({e['visit_id'] for e in ev}); R['n_patients']=len({e['patient_id'] for e in sil})
R['status_silver']=dict(collections.Counter(e['status'] for e in sil))
G=lambda f: fac[f]['hospital_group'] if f in fac else None
# wait bands silver
wb=collections.Counter()
for e in sil:
    if e['status']=='CARE_STARTED':
        w=e['wait_minutes']; wb['court' if w<15 else ('moyen' if w<=45 else 'long')]+=1
R['wait_band']=dict(wb)
# graph
arr=[e for e in sil if e['status']=='ARRIVED']
first={}
groups=collections.defaultdict(set)
for e in sorted(arr,key=lambda e:(e['event_time'],e['visit_id'])):
    first.setdefault(e['patient_id'],G(e['facility_id'])); groups[e['patient_id']].add(G(e['facility_id']))
pv=collections.Counter(first.values())
dept={(G(e['facility_id']),e['department']) for e in sil}
fd={(e['facility_id'],e['department']) for e in sil}
R['vertices']={'PATIENT':len(first),'FACILITY':len(fac),'DEPARTMENT':len(dept)}
R['vertices_by_group']={g:{'PATIENT':pv[g],'FACILITY':sum(1 for f in fac.values() if f['hospital_group']==g),'DEPARTMENT':sum(1 for d in dept if d[0]==g)} for g in sorted(pv)}
R['multi_group_patients']=sum(1 for s in groups.values() if len(s)>1)
tr=[e for e in sil if e['status']=='TRANSFERRED']
R['edges']={'ADMITTED_AT':len(arr),'TREATED_IN':len(cs and [e for e in sil if e['status']=='CARE_STARTED']),'HAS_DEPARTMENT':len(fd),'TRANSFERRED_TO':len(tr)}
known=[e for e in tr if e['transfer_to'] in fac and e['transfer_to']!=e['facility_id']]
R['C1']=sum(1 for e in tr if e['transfer_to'] not in fac); R['C2']=sum(1 for e in tr if e['transfer_to']==e['facility_id'])
mat=collections.Counter((G(e['facility_id']),G(e['transfer_to']),fac[e['transfer_to']]['type']) for e in known)
R['transfer_matrix']={f"{a}|{b}|{t}":n for (a,b,t),n in sorted(mat.items())}
R['inter_group']=sum(n for (a,b,t),n in mat.items() if a!=b); R['inter_non_chu']=sum(n for (a,b,t),n in mat.items() if a!=b and t!='CHU')
# patients multi facility
pf=collections.defaultdict(set)
for e in arr: pf[e['patient_id']].add(e['facility_id'])
R['multi_facility_patients']=sum(1 for s in pf.values() if len(s)>1)
# structural motifs
pairs=collections.Counter((e['facility_id'],e['transfer_to']) for e in known)
P=set(pairs); outs=collections.defaultdict(set)
for a,b in P: outs[a].add(b)
R['struct_pairs']=len(P)
R['struct_chains']=sum(1 for a,b in P for c in outs[b] if c!=a)
R['struct_loops_pairs']=sum(1 for a,b in P if (b,a) in P and a<b)
byp=collections.defaultdict(list)
for e in known: byp[e['patient_id']].append(e)
chains=loops=0; r1=[]; r3=[]
for p,l in byp.items():
    l.sort(key=lambda e:e['event_time'])
    if len(l)>=4: r1.append((p,len(l)))
    for i in range(len(l)):
        for j in range(len(l)):
            if l[i]['event_time']<l[j]['event_time'] and l[i]['transfer_to']==l[j]['facility_id']:
                if l[j]['transfer_to']!=l[i]['facility_id']: chains+=1
                else: loops+=1; r3.append(p)
R['patient_chains']=chains; R['patient_loops']=loops
R['transfers_per_patient']=dict(sorted(collections.Counter(len(l) for l in byp.values()).items()))
R['R1']=r1; R['R3']=sorted(set(r3)); R['R4']=R['inter_non_chu']
# R2
size=collections.Counter(f['hospital_group'] for f in fac.values())
intra=collections.Counter((G(e['transfer_to']),e['transfer_to']) for e in known if G(e['facility_id'])==G(e['transfer_to']))
tot=collections.Counter(); 
for (g,f),n in intra.items(): tot[g]+=n
R['R2']=[(f,g,n,tot[g],round(n/tot[g]*100,1),round(100/(size[g]-1),1)) for (g,f),n in sorted(intra.items()) if n/tot[g]>=2/(size[g]-1)]
R['R2_max']={g:max(((f,n,round(n/tot[g]*100,1)) for (gg,f),n in intra.items() if gg==g),key=lambda x:x[1]) for g in tot}
R['R2_expected']={g:round(100/(size[g]-1),1) for g in size}
# per-group subgraph: transfers emitted by facilities of group
metrics=[]
for g in sorted(size):
    eg=[e for e in tr if G(e['facility_id'])==g]
    ids=sorted({e['facility_id'] for e in eg}|{e['transfer_to'] for e in eg if e['transfer_to'] in fac})
    ind=collections.Counter(e['transfer_to'] for e in eg); outd=collections.Counter(e['facility_id'] for e in eg)
    # weighted pagerank (multigraph), damping .85, 30 it, dangling handled like GraphFrames? standard: lost mass
    w=collections.Counter((e['facility_id'],e['transfer_to']) for e in eg if e['transfer_to'] in fac)
    pr={i:1.0 for i in ids}
    for _ in range(30):
        nx={i:0.15 for i in ids}
        for (a,b),n in w.items(): nx[b]+=0.85*pr[a]*n/outd[a]
        pr=nx
    s=sum(pr.values())
    ins=[ind[i] for i in ids]; mu=st.mean(ins); sd=st.stdev(ins)
    outs_=[outd[i] for i in ids]; mo=st.mean(outs_); so=st.stdev(outs_)
    for i in ids:
        metrics.append(dict(group=g,id=i,type=fac[i]['type'],own_group=fac[i]['hospital_group'],city=fac[i]['city'],indeg=ind[i],outdeg=outd[i],pr=round(pr[i]/s,4),z_in=round((ind[i]-mu)/sd,2),z_out=round((outd[i]-mo)/so,2),nbrs=len({b for (a,b) in w if a==i}|{a for (a,b) in w if b==i})))
    R.setdefault('subgraph',{})[g]=dict(n_vertices=len(ids),n_transfers=len(eg),distinct_pairs=len(w))
R['metrics']=metrics
R['flag_z2']=[(m['group'],m['id'],m['type'],m['indeg'],m['z_in']) for m in metrics if m['z_in']>=2]+[(m['group'],m['id'],m['type'],'out',m['outdeg'],m['z_out']) for m in metrics if m['z_out']>=2]
R['edges_by_group']={g:collections.Counter((e['facility_id'],e['transfer_to']) for e in tr if G(e['facility_id'])==g and e['transfer_to'] in fac).most_common() for g in sorted(size)}
json.dump(R,open(out,'w',encoding='utf-8'),ensure_ascii=False,indent=1,default=str)
for k,v in R.items():
    if k in('metrics','edges_by_group','transfer_matrix'): continue
    print(k,':',v)
print('matrix',R['transfer_matrix'])
