import json, sys, math, collections
import matplotlib; matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib.patches import FancyArrowPatch, Rectangle
R=json.load(open(sys.argv[1],encoding='utf-8')); OUT=sys.argv[2]
BLUE,ORANGE,AQUA,YEL,GRAY='#257de0','#f47230','#00b894','#f2a600','#a3a3a3'
TXT,SEC,GRID='#191919','#666666','#e6e6e6'
plt.rcParams.update({'font.family':'DejaVu Sans','font.size':9,'axes.edgecolor':'#bdbdbd','axes.labelcolor':SEC,'xtick.color':SEC,'ytick.color':SEC,'axes.spines.top':False,'axes.spines.right':False,'axes.titleweight':'bold','axes.titlesize':10,'axes.titlecolor':TXT})
def save(f,name): f.savefig(f"{OUT}/{name}.png",dpi=200,bbox_inches='tight',facecolor='white'); plt.close(f)
def hbar(ax,labels,vals,color,fmt):
    y=range(len(labels)); b=ax.barh(list(y),vals,color=color,height=0.55)
    ax.set_yticks(list(y),labels); ax.invert_yaxis(); ax.xaxis.grid(True,color=GRID); ax.set_axisbelow(True)
    for i,v in enumerate(vals): ax.text(v,i,' '+fmt(v),va='center',color=TXT,fontsize=8.5)
# 1 city
c=R['j1_city']; cities=list(c)
f,(a1,a2)=plt.subplots(1,2,figsize=(8,2.3))
hbar(a1,cities,[c[k][0] for k in cities],BLUE,lambda v:f"{v:,}".replace(',',' ')); a1.set_title('Prises en charge (CARE_STARTED)',loc='left'); a1.set_xlim(0,3700)
hbar(a2,cities,[c[k][1] for k in cities],BLUE,lambda v:f"{v:.2f}".replace('.',',')); a2.set_title('Attente moyenne (min)',loc='left'); a2.set_xlim(0,56)
f.tight_layout(); save(f,'j1_city')
# 2 priorities + wait bands
f,(a1,a2)=plt.subplots(1,2,figsize=(8,2.3))
p=R['j1_prio']; ks=list(p)
a1.bar([f"P{k}" for k in ks],[p[k] for k in ks],color=BLUE,width=0.55); a1.yaxis.grid(True,color=GRID); a1.set_axisbelow(True)
for i,k in enumerate(ks): a1.text(i,p[k]+30,f"{p[k]:,}".replace(',',' '),ha='center',fontsize=8.5,color=TXT)
a1.set_title('Passages triés par priorité (TRIAGED, brut)',loc='left'); a1.set_ylim(0,2900)
wb=R['wait_band']; order=['court','moyen','long']; lab={'court':'court (< 15 min)','moyen':'moyen (15–45 min)','long':'long (> 45 min)'}
hbar(a2,[lab[k] for k in order],[wb[k] for k in order],BLUE,lambda v:f"{v:,}".replace(',',' ')); a2.set_title('Catégories d’attente (Silver, 12 250 prises en charge)',loc='left'); a2.set_xlim(0,7600)
f.tight_layout(); save(f,'j1_prio_bands')
# 3 P4 heatmap
data={'Casablanca':[135,127,123,120,109],'Marrakech':[118,130,117,139,138],'Rabat':[129,130,128,133,128],'Tanger':[124,116,117,117,130]}
f,ax=plt.subplots(figsize=(5.2,2.2))
import numpy as np
M=np.array(list(data.values()))
from matplotlib.colors import LinearSegmentedColormap
cm=LinearSegmentedColormap.from_list('b',['#eaf2fc','#257de0'])
ax.imshow(M,cmap=cm,vmin=100,vmax=145,aspect='auto')
ax.set_xticks(range(5),[f"P{i}" for i in range(1,6)]); ax.set_yticks(range(4),list(data))
for i in range(4):
    for j in range(5): ax.text(j,i,M[i,j],ha='center',va='center',fontsize=9,color='white' if M[i,j]>132 else TXT)
for s in ax.spines.values(): s.set_visible(False)
ax.tick_params(length=0); ax.set_title('Passages TRIAGED par ville et priorité (sink complete, batch 8)',loc='left',fontsize=9.5)
save(f,'p4_heatmap')
# 4 late events
bands=['1–5 min','5–10 min','10–13 min','13–15 min']; acc=[39,39,22,21]; dr=[0,0,1,0]
f,ax=plt.subplots(figsize=(6,2.1))
ax.barh(bands,acc,color=BLUE,height=0.55,label='accepté (fenêtre ouverte)')
ax.barh(bands,dr,left=[a+0.4 for a in acc],color=ORANGE,height=0.55,label='écarté (fenêtre close)')
ax.invert_yaxis(); ax.xaxis.grid(True,color=GRID); ax.set_axisbelow(True)
for i,(a,d) in enumerate(zip(acc,dr)): ax.text(a+d+0.9,i,f"{a}"+(f" + {d} écarté" if d else ''),va='center',fontsize=8.5,color=TXT)
ax.set_xlim(0,50); ax.set_xlabel('événements tardifs observés (exécution de 3 min)')
ax.legend(frameon=False,loc='lower right',fontsize=8); ax.set_title('Sort des événements en retard selon leur retard à l’arrivée',loc='left')
save(f,'p4_late')
# 5 watermark timeline
f,ax=plt.subplots(figsize=(7.6,2.3))
def m(h,mm,s=0): return h*60+mm+s/60
ax.set_xlim(m(17,15),m(17,50)); ax.set_ylim(0,3)
for x0 in [m(17,20),m(17,30),m(17,40)]:
    ax.add_patch(Rectangle((x0,1.7),10,0.6,facecolor='#eaf2fc',edgecolor=BLUE,lw=1))
ax.text(m(17,35),2.0,'fenêtre [17:30, 17:40) — ouverte',ha='center',va='center',fontsize=8,color=TXT)
ax.text(m(17,25),2.0,'[17:20, 17:30) — close',ha='center',va='center',fontsize=8,color=SEC)
ax.text(m(17,45),2.0,'[17:40, 17:50)',ha='center',va='center',fontsize=8,color=SEC)
ax.axvline(m(17,29,1),color=ORANGE,lw=2); ax.text(m(17,29,1),2.55,'watermark 17:29:01',color=TXT,ha='center',fontsize=8.5)
ax.axvline(m(17,44,21),color=GRAY,lw=1.5,ls='--'); ax.text(m(17,44,21),2.55,'max(event_time) 17:44:21',ha='center',fontsize=8.5,color=TXT)
ax.plot([m(17,30,33)],[0.9],'o',color=BLUE,ms=8); ax.text(m(17,31,30),0.75,'V-0009919 DISCHARGED — event_time 17:30:33\n13,8 min de retard → accepté',ha='left',fontsize=8,color=TXT)
ax.annotate('',xy=(m(17,29,1),1.2),xytext=(m(17,44,21),1.2),arrowprops=dict(arrowstyle='<->',color=SEC))
ax.text(m(17,37),1.3,'10 min de tolérance',fontsize=8,color=SEC,ha='center')
ax.set_yticks([]); ax.spines['left'].set_visible(False)
ax.set_xticks([m(17,x) for x in range(15,51,5)],[f"17:{x:02d}" for x in range(15,51,5)])
ax.set_title('Exemple réel : la fin de fenêtre (17:40) est postérieure au watermark, l’événement est intégré',loc='left',fontsize=9.5)
save(f,'p4_watermark')
# 6 transfer matrix
groups=['GHT-Atlantique','GHT-Nord','GHT-Sud']; types=['CHU','HOPITAL_REGIONAL','CLINIQUE','CENTRE_SANTE']
tm=R['transfer_matrix']
cols=[(g,t) for g in groups for t in types]
M=np.array([[tm.get(f"{s}|{g}|{t}",0) for g,t in cols] for s in groups])
f,ax=plt.subplots(figsize=(8.2,2.3))
cm2=LinearSegmentedColormap.from_list('b',['#ffffff','#257de0'])
ax.imshow(M,cmap=cm2,vmin=0,vmax=210,aspect='auto')
short={'CHU':'CHU','HOPITAL_REGIONAL':'Hôp. rég.','CLINIQUE':'Clinique','CENTRE_SANTE':'C. santé'}
ax.set_xticks(range(len(cols)),[short[t] for g,t in cols],fontsize=8); ax.set_yticks(range(3),[f"de {g}" for g in groups])
for i in range(3):
    for j in range(len(cols)):
        v=M[i,j]; inter=groups[i]!=cols[j][0]
        ax.text(j,i,str(v),ha='center',va='center',fontsize=8.5,color='white' if v>120 else (TXT if v else '#b0b0b0'),fontweight='bold' if inter and v else 'normal')
for k in (4,8): ax.axvline(k-0.5,color=TXT,lw=1)
for k,g in enumerate(groups): ax.text(k*4+1.5,-0.85,f"vers {g}",ha='center',fontsize=8.5,color=TXT,fontweight='bold')
for s in ax.spines.values(): s.set_visible(False)
ax.tick_params(length=0)
save(f,'p6_matrix')
# 7 graph per group
met=R['metrics']; ebg=R['edges_by_group']
TC={'CHU':BLUE,'HOPITAL_REGIONAL':ORANGE,'CLINIQUE':AQUA,'CENTRE_SANTE':GRAY}
f,axs=plt.subplots(1,3,figsize=(12,4.6))
for ax,g in zip(axs,groups):
    ms={m['id']:m for m in met if m['group']==g}
    own=sorted(i for i in ms if ms[i]['own_group']==g); ext=sorted(i for i in ms if ms[i]['own_group']!=g)
    pos={}
    for k,i in enumerate(own):
        a=2*math.pi*k/len(own)+math.pi/2; pos[i]=(math.cos(a),math.sin(a))
    for k,i in enumerate(ext):
        a=-math.pi/2+(k-(len(ext)-1)/2)*0.55; pos[i]=(1.55*math.cos(a)*0.9,1.55*math.sin(a)-0.05)
    E=ebg[g]; wmax=max(n for _,n in E)
    for (a,b),n in E:
        if a==b: continue
        xa,ya=pos[a];xb,yb=pos[b]
        ax.add_patch(FancyArrowPatch((xa,ya),(xb,yb),arrowstyle='-|>',mutation_scale=6,lw=0.3+2.2*n/wmax,color='#4a4a4a',alpha=0.18+0.5*n/wmax,connectionstyle='arc3,rad=0.12',shrinkA=6,shrinkB=7))
    for i,(x,y) in pos.items():
        m=ms[i]; s=120+5200*m['pr']
        ax.scatter([x],[y],s=s,color=TC[m['type']],edgecolors=TXT if i in ext else 'white',linewidths=1.6 if i in ext else 1,zorder=3)
        ax.text(x*1.24 if i in own else x,(y*1.2 if i in own else y-0.22),i,ha='center',va='center',fontsize=7,color=TXT,zorder=4)
    sg=R['subgraph'][g]
    ax.set_title(f"{g}\n{sg['n_transfers']} transferts émis · {sg['n_vertices']} établissements",fontsize=9)
    ax.set_xlim(-1.5,1.5); ax.set_ylim(-1.75,1.35); ax.set_aspect('equal'); ax.axis('off')
from matplotlib.lines import Line2D
h=[Line2D([],[],marker='o',ls='',color=TC[t],ms=8,label={'CHU':'CHU','HOPITAL_REGIONAL':'Hôpital régional','CLINIQUE':'Clinique','CENTRE_SANTE':'Centre de santé'}[t]) for t in types]+[Line2D([],[],marker='o',ls='',color='white',markeredgecolor=TXT,ms=8,label='CHU d’un autre groupe')]
f.legend(handles=h,loc='lower center',ncol=5,frameon=False,fontsize=8.5,bbox_to_anchor=(0.5,0.035))
f.text(0.5,0.005,'Taille du nœud = PageRank pondéré · épaisseur de l’arête = nombre de transferts',ha='center',fontsize=8,color=SEC)
f.subplots_adjust(bottom=0.14,wspace=0.06); save(f,'p6_graph')
# 8 in-degree per facility per group
f,axs=plt.subplots(1,3,figsize=(11,3.6),sharex=True)
for ax,g in zip(axs,groups):
    ms=sorted([m for m in met if m['group']==g],key=lambda m:-m['indeg'])[:10]
    ys=range(len(ms)); ax.barh(list(ys),[m['indeg'] for m in ms],color=[TC[m['type']] for m in ms],height=0.6)
    ax.set_yticks(list(ys),[m['id']+('*' if m['own_group']!=g else '') for m in ms],fontsize=8); ax.invert_yaxis()
    for i,m in enumerate(ms): ax.text(m['indeg']+1,i,f"{m['indeg']}  (z={m['z_in']:+.2f})".replace('.',','),va='center',fontsize=7.5,color=TXT)
    ax.set_title(g,fontsize=9.5,loc='left'); ax.xaxis.grid(True,color=GRID); ax.set_axisbelow(True); ax.set_xlim(0,58)
axs[1].set_xlabel('degré entrant (transferts reçus dans le sous-graphe du groupe) — * = CHU d’un autre groupe')
f.legend(handles=h[:4],loc='lower center',ncol=4,frameon=False,fontsize=8.5,bbox_to_anchor=(0.5,-0.06))
f.tight_layout(); save(f,'p6_degrees')
print('ok')
