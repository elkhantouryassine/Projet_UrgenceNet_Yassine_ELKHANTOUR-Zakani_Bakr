const puppeteer = require("puppeteer-core");
(async () => {
  const [html, out] = process.argv.slice(2);
  const b = await puppeteer.launch({ executablePath: "C:/Program Files/Google/Chrome/Application/chrome.exe", headless: "new", userDataDir: process.env.PROFILE });
  const p = await b.newPage();
  p.on("console", m => console.log("console:", m.text()));
  p.on("requestfailed", r => console.log("failed:", r.url()));
  const t0 = Date.now();
  await p.goto("file:///" + html, { waitUntil: "load", timeout: 120000 });
  console.log("loaded", (Date.now() - t0) / 1000);
  await p.pdf({ path: out, preferCSSPageSize: true, printBackground: true, timeout: 300000 });
  console.log("pdf", (Date.now() - t0) / 1000);
  await b.close();
})().catch(e => { console.error(e.message); process.exit(1); });
