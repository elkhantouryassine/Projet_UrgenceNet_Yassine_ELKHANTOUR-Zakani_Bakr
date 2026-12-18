import re, sys, os, subprocess, json, concurrent.futures as cf
B=sys.argv[1]; mode=sys.argv[2] if len(sys.argv)>2 else 'full'
CHROME=r"C:\Program Files\Google\Chrome\Application\chrome.exe"
s=open(os.path.join(B,'src.html'),encoding='utf-8').read()
toc=[]; ch=0; sec=0; cur_num=True
def hrep(m):
    global ch,sec,cur_num
    tag,attrs,text=m.group(1),m.group(2),m.group(3)
    idm=re.search(r'id="([^"]+)"',attrs); hid=idm.group(1) if idm else None
    nonum='nonum' in attrs
    if tag=='h1':
        if nonum: cur_num=False; label=text
        else: ch+=1; sec=0; cur_num=True; label=f'<span class="num">{ch}</span>{text}'
        if hid not in ('resume','sommaire','tdf'): toc.append((1,hid,(f'{ch}&nbsp;&nbsp;' if not nonum else '')+text))
    else:
        if nonum or not cur_num: label=text
        else: sec+=1; label=f'{ch}.{sec}&nbsp;&nbsp;{text}'
        if hid not in ('ldt',): toc.append((2,hid,label))
    return f'<{tag}{attrs}>{label}</{tag}>'
s=re.sub(r'<(h[12])([^>]*)>(.*?)</\1>',hrep,s)
figs=[]; tabs=[]; ref={}
def frep(m):
    fid=m.group(1); n=len(figs)+1; ref[fid]=f'Figure {n}'
    body=m.group(2)
    cap=re.search(r'<figcaption>(.*?)</figcaption>',body,re.S).group(1)
    figs.append((fid,n,cap))
    body=body.replace(f'<figcaption>{cap}</figcaption>',f'<figcaption><b>Figure {n} –</b> {cap}</figcaption>')
    return f'<figure id="{fid}">{body}</figure>'
s=re.sub(r'<figure id="([^"]+)">(.*?)</figure>',frep,s,flags=re.S)
def trep(m):
    tid,cap=m.group(1),m.group(2); n=len(tabs)+1; ref[tid]=f'Tableau {n}'; tabs.append((tid,n,cap))
    return f'<div class="tcap" id="{tid}"><b>Tableau {n} –</b> {cap}</div>'
s=re.sub(r'<div class="tcap" id="([^"]+)">(.*?)</div>',trep,s)
s=re.sub(r'<a>\{\{([^}]+)\}\}</a>',lambda m:ref[m.group(1)],s)
s=re.sub(r'\{\{([^}]+)\}\}',lambda m:ref[m.group(1)].replace('Figure ','Fig. '),s)
pages=json.load(open(os.path.join(B,'pages.json'))) if mode=='final' and os.path.exists(os.path.join(B,'pages.json')) else {}
def P(i): return str(pages.get(i,'00'))
strip=lambda t: re.sub(r'<span class="num">\d+</span>','',t)
toch='<div class="toc">'+''.join(f'<div class="e l{l}"><a class="t" href="#{i}">{strip(t)}</a><span class="d"></span><span class="p">{P(i)}</span></div>' for l,i,t in toc)+'</div>'
lof='<div class="toc lof">'+''.join(f'<div class="e"><a class="t" href="#{i}">Figure {n} – {re.sub("<[^>]+>","",c)}</a><span class="d"></span><span class="p">{P(i)}</span></div>' for i,n,c in figs)+'</div>'
lot='<div class="toc lof">'+''.join(f'<div class="e"><a class="t" href="#{i}">Tableau {n} – {re.sub("<[^>]+>","",c)}</a><span class="d"></span><span class="p">{P(i)}</span></div>' for i,n,c in tabs)+'</div>'
s=s.replace('<!--TOC-->',toch).replace('<!--LOF-->',lof).replace('<!--LOT-->',lot)
from PIL import Image as _I
def _dim(m):
    src=m.group(1); w,h=_I.open(os.path.join(B,src)).size
    return f'<img width="{w}" height="{h}" src="{src}"'
s=re.sub(r'<img src="(img/[^"]+\.(?:png|jpg))"',_dim,s)
s=re.sub(r'<img class="shot" src="(img/[^"]+)"',lambda m:_dim(m).replace('<img','<img class="shot"'),s)
cut='''<script>
(function(){var h=location.hash;if(h.indexOf('#cut=')!==0)return;var el=document.getElementById(h.slice(5));if(!el)return;
var k=el;if(/^H[12]$/.test(el.tagName)||el.classList.contains('tcap')){k=el.nextElementSibling||el;}
var n=k;while(n&&n!==document.body){while(n.nextSibling)n.parentNode.removeChild(n.nextSibling);n=n.parentNode;}})();
</script>'''
s=s.replace('</body>',cut+'\n</body>')
out=os.path.join(B,'rapport.html'); open(out,'w',encoding='utf-8').write(s)
ids=[i for _,i,_ in toc]+[i for i,_,_ in figs]+[i for i,_,_ in tabs]
def render(url,pdf,prof):
    if os.path.exists(pdf): os.remove(pdf)
    subprocess.run(['node',os.path.join(os.path.dirname(os.path.abspath(__file__)),'..','wordgen','pdfprint.js'),url[len('file:///'):],pdf],capture_output=True,timeout=300,env=dict(os.environ,PROFILE=prof))
    d=open(pdf,'rb').read(); return len(re.findall(rb'/Type\s*/Page[^s]',d))
url='file:///'+out.replace('\\','/')
if mode=='measure':
    os.makedirs(os.path.join(B,'tmp'),exist_ok=True)
    def job(k):
        i=ids[k]; return i,render(url+'#cut='+i,os.path.join(B,'tmp',f'{k}.pdf'),os.path.join(B,'tmp',f'prof{k%4}'))
    res={}
    # 4 workers, each worker its own profile: group by k%4 sequentially
    def worker(w):
        r={}
        for k in range(w,len(ids),4): i,p=job(k); r[i]=p
        return r
    with cf.ThreadPoolExecutor(4) as ex:
        for r in ex.map(worker,range(4)): res.update(r)
    json.dump(res,open(os.path.join(B,'pages.json'),'w'),indent=0); print(res)
elif mode in('full','final'):
    n=render(url,os.path.join(B,'rapport.pdf'),os.path.join(B,'tmp','prof0')); print('pages',n,'figs',len(figs),'tabs',len(tabs),'toc',len(toc))
