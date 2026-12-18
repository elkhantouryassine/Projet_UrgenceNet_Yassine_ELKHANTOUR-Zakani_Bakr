// Vraies captures d'écran de JupyterLab (http://127.0.0.1:8888) avec Chrome piloté.
// usage : node jlab_shot.js spec.json
// spec : [{nb:"executions/x.ipynb", shots:[{out, anchor, occurrence?, before?, height, width?}]}]
const fs = require("fs");
const puppeteer = require("puppeteer-core");
const spec = JSON.parse(fs.readFileSync(process.argv[2], "utf8"));
const CHROME = "C:/Program Files/Google/Chrome/Application/chrome.exe";
const sleep = ms => new Promise(r => setTimeout(r, ms));

(async () => {
  const browser = await puppeteer.launch({ executablePath: CHROME, headless: "new",
    userDataDir: process.env.PROFILE, args: ["--no-first-run", "--window-size=1500,1100"] });
  const page = await browser.newPage();
  await page.setViewport({ width: +(process.env.VW || 1500), height: +(process.env.VH || 1100), deviceScaleFactor: 2 });
  for (const nb of spec) {
    await page.goto("http://127.0.0.1:8888/lab/tree/" + nb.nb, { waitUntil: "networkidle2", timeout: 90000 });
    await page.waitForSelector(".jp-Notebook .jp-Cell", { timeout: 90000 });
    await sleep(4000);
    await page.addStyleTag({ content: ".Toastify, .jp-toast-container { display: none !important; }" });
    // fermer la barre latérale gauche si elle est ouverte
    const open = await page.evaluate(() => !!document.querySelector("#jp-left-stack:not(.lm-mod-hidden)") );
    if (open && !nb.keepSidebar) { await page.keyboard.down("Control"); await page.keyboard.press("b"); await page.keyboard.up("Control"); await sleep(800); }
    for (const s of nb.shots) {
      // faire défiler le notebook jusqu'à l'ancre (le rendu est fenêtré : on descend pas à pas)
      const found = await page.evaluate(async (anchor, occ, before) => {
        const sc = document.querySelector(".jp-NotebookPanel:not(.lm-mod-hidden) .jp-WindowedPanel-outer") ||
                   document.querySelector(".jp-NotebookPanel:not(.lm-mod-hidden) .jp-Notebook");
        const wait = ms => new Promise(r => setTimeout(r, ms));
        sc.scrollTop = 0; await wait(400);
        function locate() {
          const roots = sc.querySelectorAll(".jp-Cell");
          let n = 0;
          for (const r of roots) {
            const walker = document.createTreeWalker(r, NodeFilter.SHOW_TEXT);
            let t;
            while ((t = walker.nextNode())) {
              let idx = t.data.indexOf(anchor);
              while (idx >= 0) {
                if (n === occ) { const rg = document.createRange(); rg.setStart(t, idx); rg.setEnd(t, idx + anchor.length); const rc = rg.getBoundingClientRect(); return (rc.height > 0) ? rc : null; }
                n++; idx = t.data.indexOf(anchor, idx + 1);
              }
            }
          }
          return null;
        }
        for (let k = 0; k < 4000; k++) {
          const rc = locate();
          if (rc) {
            for (let j = 0; j < 4; j++) {
              const r2 = locate(); if (!r2) break;
              const top = sc.getBoundingClientRect().top;
              const d = r2.top - top - before; if (Math.abs(d) < 2) break;
              sc.scrollTop += d; await wait(700);
            }
            return true;
          }
          document.querySelectorAll('.jp-TrimmedOutputs button, .jp-TrimmedOutputs').forEach(e => e.click());
          const prev = sc.scrollTop; sc.scrollTop += 500; await wait(120);
          if (sc.scrollTop === prev) return false;
        }
        return false;
      }, s.anchor, s.occurrence || 0, s.before ?? 40);
      if (!found) { console.log("ANCRE INTROUVABLE", s.anchor); continue; }
      await sleep(s.wait || 600);
      await page.mouse.wheel({ deltaY: 1 }); await sleep(800); await page.mouse.wheel({ deltaY: -1 }); await sleep(800);
      const box = await page.evaluate(() => {
        const p = document.querySelector(".jp-NotebookPanel:not(.lm-mod-hidden)").getBoundingClientRect();
        const m = document.querySelector("#jp-top-panel") ? document.querySelector("#jp-top-panel").getBoundingClientRect() : { top: 0 };
        return { x: p.left, y: p.top, w: p.width, h: p.height, top: m.top };
      });
      // la capture garde l'onglet du notebook, la barre d'outils et la zone de cellules
      const header = s.header === false ? 0 : 1;
      const clip = s.full ? { x: 0, y: 0, width: box.x + box.w, height: Math.min(box.y + box.h, (process.env.VH || 1100)) }
        : { x: box.x, y: header ? box.y - 30 : box.y + 40, width: s.width || box.w, height: s.height };
      await page.screenshot({ path: s.out, clip });
      console.log("ok", s.out);
    }
  }
  // fermer les kernels ouverts par ces captures
  await page.evaluate(async () => {
    const ks = await (await fetch("/api/sessions")).json();
    for (const k of ks.filter(k => (k.path || "").startsWith("executions/"))) await fetch("/api/sessions/" + k.id, { method: "DELETE" });
  });
  await browser.close();
})().catch(e => { console.error(e); process.exit(1); });
