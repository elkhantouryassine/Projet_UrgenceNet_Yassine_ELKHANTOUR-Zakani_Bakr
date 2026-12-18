import re, sys, json
d=open(sys.argv[1],'rb').read()
objs={int(m.group(1)):m.group(2) for m in re.finditer(rb'(?<![0-9])(\d+) 0 obj\s*(.*?)endobj',d,re.S)}
root=int(re.search(rb'/Root (\d+) 0 R',d).group(1))
cat=objs[root]
pages_ref=int(re.search(rb'/Pages (\d+) 0 R',cat).group(1))
order=[]
def walk(n):
    o=objs[n]
    if re.search(rb'/Type\s*/Pages',o):
        kids=re.search(rb'/Kids\s*\[(.*?)\]',o,re.S).group(1)
        for k in re.findall(rb'(\d+) 0 R',kids): walk(int(k))
    else: order.append(n)
walk(pages_ref)
pidx={n:i+1 for i,n in enumerate(order)}
dref=int(re.search(rb'/Dests (\d+) 0 R',cat).group(1))
def names(n):
    o=objs[n]; out={}
    k=re.search(rb'/Kids\s*\[(.*?)\]',o,re.S)
    if k:
        for r in re.findall(rb'(\d+) 0 R',k.group(1)): out.update(names(int(r)))
    m=re.search(rb'/Names\s*\[(.*)\]',o,re.S)
    if m:
        for nm,pg in re.findall(rb'\((.*?)\)\s*\[\s*(\d+) 0 R',m.group(1)): out[nm.decode()]=pidx[int(pg)]
    # plain dict form
    for nm,pg in re.findall(rb'/([^\s/\[]+)\s*\[\s*(\d+) 0 R\s*/XYZ',o): out.setdefault(nm.decode(),pidx.get(int(pg)))
    return out
res=names(dref)
json.dump(res,open(sys.argv[2],'w'),indent=0); print(len(order),len(res)); print(list(res.items())[:8])
