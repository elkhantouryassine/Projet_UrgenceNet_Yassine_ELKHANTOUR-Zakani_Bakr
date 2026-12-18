"""Rend des cellules réelles d'un notebook exécuté (code + sortie) en HTML façon JupyterLab,
puis capture PNG avec Chrome headless.
usage: python nbshot.py spec.json   (liste de {nb, out, cells:[{i, src_lines?, keep?, drop?, max_out?}], width})
"""
import html, json, re, subprocess, sys, os

CHROME = r"C:\Program Files\Google\Chrome\Application\chrome.exe"
CSS = """
body{margin:0;background:#fff;font-family:'Segoe UI',system-ui,sans-serif}
.nb{padding:14px 18px 10px 8px}
.top{font:600 13px 'Segoe UI';color:#555;padding:6px 10px 10px 74px;border-bottom:1px solid #e0e0e0;margin-bottom:8px}
.cell{display:grid;grid-template-columns:66px 1fr;margin:0 0 6px}
.p{font:12.5px Consolas,monospace;color:#307fc1;text-align:right;padding:7px 8px 0 0}
.po{color:#bf5b3d}
.code{background:#f5f5f5;border:1px solid #e0e0e0;border-radius:2px;padding:6px 9px;font:12.5px/1.45 Consolas,monospace;white-space:pre;color:#202020;overflow:hidden}
.out{padding:5px 9px;font:12.5px/1.38 Consolas,monospace;white-space:pre;color:#111;overflow:hidden}
.k{color:#008000;font-weight:bold}.s{color:#ba2121}.c{color:#3d7b7b;font-style:italic}.n{color:#666}
.ell{color:#888}
"""
KW = r"\b(from|import|def|for|in|if|else|return|print|lambda|and|or|not|True|False|None|while|with|as)\b"


def hl(code):
    out = []
    for line in code.split("\n"):
        e = html.escape(line)
        if line.lstrip().startswith("#"):
            out.append(f'<span class="c">{e}</span>')
            continue
        e = re.sub(r'(&quot;.*?&quot;|&#x27;.*?&#x27;)', r'<span class="s">\1</span>', e)
        e = re.sub(KW, r'<span class="k">\1</span>', e)
        out.append(e)
    return "\n".join(out)


def outputs_text(cell):
    t = ""
    for o in cell.get("outputs", []):
        if "text" in o:
            t += "".join(o["text"]) + "\n"
        elif "data" in o and "text/plain" in o["data"]:
            t += "".join(o["data"]["text/plain"]) + "\n"
    t = re.sub(r"\[Stage[^\]]*\][^\n\[]*", "", t)
    lines = [l for l in t.splitlines()
             if l.strip() and not re.search(r"WARN|ERROR|^\tat |Exception|InterruptedException|were supplied but", l)]
    return lines


def render(spec):
    nb = json.load(open(spec["nb"], encoding="utf-8"))
    parts = [f"<div class='nb'>"]
    if spec.get("title"):
        parts.append(f"<div class='top'>{html.escape(spec['title'])}</div>")
    for c in spec["cells"]:
        cell = nb["cells"][c["i"]]
        src = "".join(cell["source"]).split("\n")
        if "src_lines" in c:
            a, b = c["src_lines"]
            sel = src[a:b]
            if b < len(src):
                sel.append("…")
            src = sel
        n = cell.get("execution_count") or ""
        if not c.get("hide_src"):
            parts.append(f"<div class='cell'><div class='p'>[{n}]:</div><div class='code'>{hl(chr(10).join(src))}</div></div>")
        lines = outputs_text(cell)
        if "keep" in c:
            lines = [l for l in lines if re.search(c["keep"], l)]
        if "drop" in c:
            lines = [l for l in lines if not re.search(c["drop"], l)]
        if "cut" in c:
            lines = [l[: c["cut"]] for l in lines]
        if "max_out" in c and len(lines) > c["max_out"]:
            lines = lines[: c["max_out"]] + ["…"]
        parts.append(f"<div class='cell'><div class='p po'></div><div class='out'>{html.escape(chr(10).join(lines))}</div></div>")
    parts.append("</div>")
    page = f"<!DOCTYPE html><meta charset='utf-8'><style>{CSS}</style>{''.join(parts)}"
    htmlp = spec["out"].replace(".png", ".html")
    open(htmlp, "w", encoding="utf-8").write(page)
    return htmlp


def shoot(htmlp, png, width, height, prof):
    subprocess.run([CHROME, "--headless=new", "--disable-gpu", f"--user-data-dir={prof}", "--no-first-run",
                    "--hide-scrollbars", f"--window-size={width},{height}", "--force-device-scale-factor=2",
                    f"--screenshot={png}", "file:///" + htmlp.replace("\\", "/")],
                   check=True, capture_output=True)


if __name__ == "__main__":
    from PIL import Image, ImageChops
    specs = json.load(open(sys.argv[1], encoding="utf-8"))
    prof = os.path.join(os.path.dirname(sys.argv[1]), "tmp", "profshot")
    for spec in specs:
        h = render(spec)
        shoot(h, spec["out"], spec.get("width", 1100), 3000, prof)
        im = Image.open(spec["out"]).convert("RGB")
        bg = Image.new("RGB", im.size, (255, 255, 255))
        box = ImageChops.difference(im, bg).getbbox()
        im.crop((0, 0, im.size[0], min(im.size[1], box[3] + 24))).save(spec["out"])
        print(spec["out"], im.size, "->", box)
