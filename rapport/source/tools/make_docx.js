// Convertit build/rapport.html (rapport numéroté) en document Word natif.
// usage : node make_docx.js <dossier build> <dossier fig> <sizes.json> <sortie.docx>
const fs = require("fs");
const path = require("path");
const { parse, NodeType } = require("node-html-parser");
const D = require("docx");
const {
  Document, Packer, Paragraph, TextRun, ImageRun, Table, TableRow, TableCell, WidthType,
  ShadingType, BorderStyle, AlignmentType, HeadingLevel, Header, Footer, PageNumber,
  TableOfContents, StyleLevel, LevelFormat, PositionalTab, PositionalTabAlignment,
  PositionalTabRelativeTo, PositionalTabLeader, TabStopType, VerticalAlign, PageBreak,
} = D;

const [BUILD, FIGDIR, SIZES, OUT] = process.argv.slice(2);
const sizes = JSON.parse(fs.readFileSync(SIZES, "utf8"));
const html = fs.readFileSync(path.join(BUILD, "rapport.html"), "utf8");
const root = parse(html, { comment: false, blockTextElements: { script: false, style: false, pre: true } });
const body = root.querySelector("body");

const GREEN = "548235", GREEN_DARK = "3D6326", LIGHT = "E2EFD9", LIGHTER = "F6FAF3", GREY = "5F5F5F";
const FONT = "Calibri", MONO = "Consolas";
const PAGE_W = 11906, MARG_LR = 1077, CONTENT_W = PAGE_W - 2 * MARG_LR; // A4, 19 mm
const MAX_IMG_PX = 640; // largeur utile ~ 6,7 pouces à 96 dpi

// ---------------------------------------------------------------- texte en ligne
function decode(t) {
  return t.replace(/&nbsp;/g, " ").replace(/&amp;/g, "&").replace(/&lt;/g, "<").replace(/&gt;/g, ">")
    .replace(/&quot;/g, '"').replace(/&#x27;/g, "'").replace(/&#39;/g, "'");
}
function inline(node, fmt = {}, out = []) {
  for (const c of node.childNodes) {
    if (c.nodeType === NodeType.TEXT_NODE) {
      let t = decode(c.rawText).replace(/\s+/g, " ");
      if (!t) continue;
      const o = { text: t, font: fmt.code ? MONO : FONT, size: fmt.size };
      if (fmt.b) o.bold = true;
      if (fmt.i) o.italics = true;
      if (fmt.sup) o.superScript = true;
      if (fmt.color) o.color = fmt.color;
      if (fmt.code) { o.size = Math.round((fmt.size || 21) * 0.86); o.shading = { type: ShadingType.CLEAR, color: "auto", fill: "F1F4EE" }; }
      out.push(new TextRun(o));
      continue;
    }
    if (c.nodeType !== NodeType.ELEMENT_NODE) continue;
    const tag = c.rawTagName.toLowerCase();
    const cls = c.getAttribute("class") || "";
    if (tag === "br") { out.push(new TextRun({ break: 1 })); continue; }
    if (cls.includes("num")) { inline(c, fmt, out); out.push(new TextRun({ text: "  ", size: fmt.size })); continue; }
    const f = { ...fmt };
    if (tag === "b" || tag === "strong") f.b = true;
    if (tag === "i" || tag === "em") f.i = true;
    if (tag === "code") f.code = true;
    if (tag === "sup") f.sup = true;
    inline(c, f, out);
  }
  return out;
}
// supprime les espaces en tête/fin de paragraphe
function trimRuns(runs) { return runs; }

// ---------------------------------------------------------------- images
function imgSize(abs) {
  const k = abs.replace(/\\/g, "/");
  const s = sizes[k];
  if (!s) throw new Error("taille inconnue : " + k);
  return s;
}
function imageParagraph(abs, pct, opts = {}) {
  const [w, h] = imgSize(abs);
  const ext = path.extname(abs).slice(1).toLowerCase().replace("jpeg", "jpg");
  let width = Math.round(MAX_IMG_PX * pct);
  let height = Math.round(width * h / w);
  const maxH = opts.maxH || 820;
  if (height > maxH) { height = maxH; width = Math.round(height * w / h); }
  return new Paragraph({
    alignment: AlignmentType.CENTER, keepNext: true, spacing: { before: 120, after: 60 },
    children: [new ImageRun({ type: ext, data: fs.readFileSync(abs), transformation: { width, height },
      altText: { title: opts.alt || "figure", description: opts.alt || "figure", name: opts.alt || "figure" } })],
  });
}

// ---------------------------------------------------------------- tableaux
function textLen(n) { return decode(n.text || "").trim().length; }
function table(node, small) {
  const rows = node.querySelectorAll("tr");
  if (!rows.length) return null;
  const ncol = Math.max(...rows.map(r => r.childNodes.filter(c => c.nodeType === 1 && /^(td|th)$/i.test(c.rawTagName)).length));
  // largeur de colonne proportionnelle à la longueur du texte (bornée)
  const lens = Array(ncol).fill(4);
  for (const r of rows) {
    const cells = r.childNodes.filter(c => c.nodeType === 1 && /^(td|th)$/i.test(c.rawTagName));
    cells.forEach((c, i) => { lens[i] = Math.max(lens[i], Math.min(textLen(c), 60)); });
  }
  const sqrt = lens.map(l => Math.sqrt(l) + 1.2);
  const tot = sqrt.reduce((a, b) => a + b, 0);
  let widths = sqrt.map(s => Math.round(CONTENT_W * s / tot));
  widths[widths.length - 1] += CONTENT_W - widths.reduce((a, b) => a + b, 0);
  const size = small ? 18 : 19;
  let dataRow = 0;
  const trows = rows.map(r => {
    const cells = r.childNodes.filter(c => c.nodeType === 1 && /^(td|th)$/i.test(c.rawTagName));
    const isHead = cells.every(c => c.rawTagName.toLowerCase() === "th");
    const fill = isHead ? GREEN : (dataRow++ % 2 === 0 ? LIGHT : LIGHTER);
    const tcells = [];
    cells.forEach((c, i) => {
      const right = (c.getAttribute("class") || "").includes("n");
      const runs = inline(c, isHead ? { b: true, color: "FFFFFF", size } : { size });
      tcells.push(new TableCell({
        width: { size: widths[i], type: WidthType.DXA },
        shading: { type: ShadingType.CLEAR, color: "auto", fill },
        margins: { top: 50, bottom: 50, left: 90, right: 90 },
        verticalAlign: VerticalAlign.TOP,
        borders: { top: { style: BorderStyle.SINGLE, size: 4, color: "FFFFFF" }, bottom: { style: BorderStyle.SINGLE, size: 4, color: "FFFFFF" },
                   left: { style: BorderStyle.NONE, size: 0, color: "FFFFFF" }, right: { style: BorderStyle.NONE, size: 0, color: "FFFFFF" } },
        children: [new Paragraph({ alignment: right ? AlignmentType.RIGHT : AlignmentType.LEFT, spacing: { before: 0, after: 0, line: 252 }, children: runs })],
      }));
    });
    while (tcells.length < ncol) tcells.push(new TableCell({ width: { size: widths[tcells.length], type: WidthType.DXA }, shading: { type: ShadingType.CLEAR, color: "auto", fill }, children: [new Paragraph("")] }));
    return new TableRow({ children: tcells, tableHeader: isHead, cantSplit: true });
  });
  return new Table({ width: { size: CONTENT_W, type: WidthType.DXA }, columnWidths: widths, rows: trows,
    borders: { top: { style: BorderStyle.NONE, size: 0, color: "FFFFFF" }, bottom: { style: BorderStyle.NONE, size: 0, color: "FFFFFF" },
               left: { style: BorderStyle.NONE, size: 0, color: "FFFFFF" }, right: { style: BorderStyle.NONE, size: 0, color: "FFFFFF" },
               insideHorizontal: { style: BorderStyle.SINGLE, size: 4, color: "FFFFFF" }, insideVertical: { style: BorderStyle.NONE, size: 0, color: "FFFFFF" } } });
}

// ---------------------------------------------------------------- blocs
const out = [];
function para(runs, o = {}) { out.push(new Paragraph({ children: runs, ...o })); }

function block(node) {
  if (node.nodeType === NodeType.TEXT_NODE) {
    const t = decode(node.rawText).trim();
    if (t) para([new TextRun({ text: t })], { style: "Corps" });
    return;
  }
  if (node.nodeType !== NodeType.ELEMENT_NODE) return;
  const tag = node.rawTagName.toLowerCase();
  const cls = node.getAttribute("class") || "";
  const id = node.getAttribute("id") || "";

  if (cls.includes("cover")) return; // couverture construite à part
  if (cls.split(" ").includes("toc")) return; // sommaires remplacés par des champs Word

  if (tag === "h1") {
    const front = ["resume", "sommaire", "tdf"].includes(id);
    out.push(new Paragraph({ style: front ? "TitreLiminaire" : undefined, heading: front ? undefined : HeadingLevel.HEADING_1,
      pageBreakBefore: true, children: inline(node) }));
    if (id === "sommaire") out.push(new TableOfContents("Table des matières", { hyperlink: true, headingStyleRange: "1-2" }));
    if (id === "tdf") out.push(new TableOfContents("Table des figures", { hyperlink: true, stylesWithLevels: [new StyleLevel("Legende figure", 1)] }));
    return;
  }
  if (tag === "h2") {
    const front = id === "ldt";
    out.push(new Paragraph({ style: front ? "TitreLiminaire2" : undefined, heading: front ? undefined : HeadingLevel.HEADING_2, children: inline(node) }));
    if (id === "ldt") out.push(new TableOfContents("Liste des tableaux", { hyperlink: true, stylesWithLevels: [new StyleLevel("Legende tableau", 1)] }));
    return;
  }
  if (tag === "h3") { out.push(new Paragraph({ heading: HeadingLevel.HEADING_3, children: inline(node) })); return; }
  if (tag === "p") {
    const small = cls.includes("small");
    para(inline(node, small ? { size: 19 } : {}), { style: "Corps" });
    return;
  }
  if (tag === "ul" || tag === "ol") {
    const ref = tag === "ul" ? "puces" : "numeros";
    const inst = tag === "ol" ? ++olCount : 0;
    for (const li of node.childNodes.filter(c => c.nodeType === 1 && c.rawTagName.toLowerCase() === "li")) {
      out.push(new Paragraph({ style: "Corps", numbering: { reference: ref, level: 0, instance: inst }, spacing: { after: 40 }, children: inline(li) }));
    }
    return;
  }
  if (tag === "div" && cls.includes("tcap")) {
    out.push(new Paragraph({ style: "LegendeTableau", children: inline(node) }));
    return;
  }
  if (tag === "table") { const t = table(node, cls.includes("small")); if (t) { out.push(t); out.push(new Paragraph({ spacing: { after: 60 }, children: [] })); } return; }
  if (tag === "figure") { figure(node); return; }
  if (tag === "div" && cls.includes("note")) {
    const warn = cls.includes("warn");
    const ps = node.childNodes.filter(c => c.nodeType === 1);
    ps.forEach((p, k) => out.push(new Paragraph({
      style: "Corps", children: inline(p, { size: 19 }),
      shading: { type: ShadingType.CLEAR, color: "auto", fill: warn ? "FDF6E9" : "F3F8EF" },
      border: { left: { style: BorderStyle.SINGLE, size: 18, color: warn ? "C77700" : GREEN, space: 8 } },
      indent: { left: 170, right: 113 },
      spacing: { before: k === 0 ? 120 : 0, after: k === ps.length - 1 ? 160 : 60 },
    })));
    return;
  }
  if (tag === "pre") {
    decode(node.rawText).split("\n").forEach(l => out.push(new Paragraph({ spacing: { after: 0, line: 240 },
      shading: { type: ShadingType.CLEAR, color: "auto", fill: "F4F4F4" },
      children: [new TextRun({ text: l || " ", font: MONO, size: 16 })] })));
    return;
  }
  // conteneurs (div.two, section, ...)
  for (const c of node.childNodes) block(c);
}
let olCount = 0;

function figure(node) {
  const id = node.getAttribute("id");
  const cap = node.querySelector("figcaption");
  const img = node.querySelectorAll("img");
  const rendered = path.join(FIGDIR, id + ".png");
  const onlyImg = img.length === 1 && node.childNodes.filter(c => c.nodeType === 1 && c.rawTagName.toLowerCase() !== "figcaption").length === 1;
  if (onlyImg) {
    const src = img[0].getAttribute("src");
    const st = img[0].getAttribute("style") || "";
    const m = st.match(/width:\s*(\d+)%/);
    const pct = m ? +m[1] / 100 : 1;
    out.push(imageParagraph(path.resolve(BUILD, src), pct, { alt: decode(cap ? cap.text : id).slice(0, 120) }));
  } else if (fs.existsSync(rendered)) {
    const [w] = imgSize(path.resolve(rendered));
    out.push(imageParagraph(path.resolve(rendered), Math.min(1, w / 3 / 650 * 1.0) || 1, { alt: decode(cap ? cap.text : id).slice(0, 120) }));
  } else {
    throw new Error("figure sans image : " + id);
  }
  if (cap) out.push(new Paragraph({ style: "LegendeFigure", children: inline(cap) }));
}

// ---------------------------------------------------------------- couverture
function cover() {
  const c = body.querySelector(".cover");
  const get = sel => decode(c.querySelector(sel).text).trim();
  const logo = (f, h) => { const abs = path.resolve(BUILD, "img", f); const [w, hh] = imgSize(abs);
    return new ImageRun({ type: "png", data: fs.readFileSync(abs), transformation: { width: Math.round(h * w / hh), height: h },
      altText: { title: f, description: f, name: f } }); };
  const P = (o) => new Paragraph({ alignment: AlignmentType.CENTER, ...o });
  const res = [
    new Paragraph({ tabStops: [{ type: TabStopType.RIGHT, position: CONTENT_W }], children: [logo("logo_emsi.png", 72), new TextRun("\t"), logo("logo_honoris.png", 64)] }),
    P({ spacing: { before: 2600 }, children: [new TextRun({ text: get(".module").toUpperCase(), size: 26, color: GREY, characterSpacing: 10 })] }),
    P({ spacing: { before: 200 }, children: [new TextRun({ text: get(".proj"), size: 44, bold: true })] }),
    P({ spacing: { before: 160 }, children: [new TextRun({ text: get(".title"), size: 62, font: "Arial Black", color: GREEN })] }),
    P({ spacing: { before: 200 }, children: [new TextRun({ text: get(".sub"), size: 28, bold: true })] }),
    P({ spacing: { before: 300, after: 300 }, border: { bottom: { style: BorderStyle.SINGLE, size: 18, color: GREEN, space: 1 } }, indent: { left: 3300, right: 3300 }, children: [] }),
    P({ indent: { left: 900, right: 900 }, children: [new TextRun({ text: get(".desc"), size: 22, color: GREY })] }),
    P({ spacing: { before: 3000 }, children: [new TextRun({ text: get(".by"), size: 28, bold: true, italics: true })] }),
  ];
  for (const tr of c.querySelectorAll(".who tr")) {
    const [a, b] = tr.querySelectorAll("td");
    res.push(P({ spacing: { before: 60 }, children: [new TextRun({ text: decode(a.text).trim() + " : ", size: 20, color: GREY }), ...inline(b, { size: 20 })] }));
  }
  return res;
}

// ---------------------------------------------------------------- en-tête / pied
function header() {
  const logo = (f, h) => { const abs = path.resolve(BUILD, "img", f); const [w, hh] = imgSize(abs);
    return new ImageRun({ type: "png", data: fs.readFileSync(abs), transformation: { width: Math.round(h * w / hh), height: h },
      altText: { title: f, description: f, name: f } }); };
  return new Header({ children: [new Paragraph({ tabStops: [{ type: TabStopType.RIGHT, position: CONTENT_W }],
    children: [logo("logo_emsi.png", 34), new TextRun("\t"), logo("logo_honoris.png", 30)] })] });
}
function footer() {
  return new Footer({ children: [new Paragraph({ tabStops: [{ type: TabStopType.RIGHT, position: CONTENT_W }],
    border: { top: { style: BorderStyle.SINGLE, size: 4, color: "D9D9D9", space: 4 } },
    children: [new TextRun({ text: "UrgenceNet.ma — Rapport de projet, Jalons 1 et 2", size: 16, color: "7A7A7A" }),
      new TextRun({ children: ["\t", PageNumber.CURRENT, " / ", PageNumber.TOTAL_PAGES], size: 17, color: "444444" })] })] });
}

// ---------------------------------------------------------------- assemblage
for (const c of body.childNodes) block(c);

const H = (size, extra = {}) => ({ run: { font: "Calibri Light", size, color: GREEN }, paragraph: { spacing: { before: 0, after: 200 }, keepNext: true, keepLines: true, ...extra } });
const doc = new Document({
  creator: "Yassine El Khantour, Bakr Zakani",
  title: "UrgenceNet.ma — Rapport de projet (Jalons 1 et 2)",
  description: "Rapport de projet Big Data, Jalons 1 et 2",
  features: { updateFields: true },
  styles: {
    default: {
      document: { run: { font: FONT, size: 21 }, paragraph: { spacing: { after: 100, line: 288 } } },
      heading1: { run: { font: "Calibri Light", size: 44, color: GREEN }, paragraph: { outlineLevel: 0, spacing: { before: 0, after: 240 }, keepNext: true, keepLines: true,
        border: { bottom: { style: BorderStyle.SINGLE, size: 12, color: GREEN, space: 4 } } } },
      heading2: { run: { font: FONT, size: 29, color: GREEN }, paragraph: { outlineLevel: 1, spacing: { before: 280, after: 120 }, keepNext: true, keepLines: true } },
      heading3: { run: { font: FONT, size: 23, bold: true, color: GREEN_DARK }, paragraph: { outlineLevel: 2, spacing: { before: 200, after: 80 }, keepNext: true, keepLines: true } },
    },
    paragraphStyles: [
      { id: "Corps", name: "Corps", basedOn: "Normal", quickFormat: true, paragraph: { alignment: AlignmentType.JUSTIFIED, spacing: { after: 100, line: 288 } } },
      { id: "TitreLiminaire", name: "Titre liminaire", basedOn: "Normal", next: "Corps", run: { font: "Calibri Light", size: 44, color: GREEN },
        paragraph: { spacing: { before: 0, after: 240 }, keepNext: true, border: { bottom: { style: BorderStyle.SINGLE, size: 12, color: GREEN, space: 4 } } } },
      { id: "TitreLiminaire2", name: "Titre liminaire 2", basedOn: "Normal", next: "Corps", run: { font: FONT, size: 29, color: GREEN },
        paragraph: { spacing: { before: 360, after: 120 }, keepNext: true } },
      { id: "LegendeFigure", name: "Legende figure", basedOn: "Normal", next: "Corps", run: { size: 18, italics: true, color: GREY },
        paragraph: { alignment: AlignmentType.CENTER, spacing: { before: 40, after: 220 } } },
      { id: "LegendeTableau", name: "Legende tableau", basedOn: "Normal", next: "Corps", run: { size: 18, italics: true, color: GREY },
        paragraph: { spacing: { before: 160, after: 60 }, keepNext: true } },
    ],
  },
  numbering: { config: [
    { reference: "puces", levels: [{ level: 0, format: LevelFormat.BULLET, text: "•", alignment: AlignmentType.LEFT,
      style: { paragraph: { indent: { left: 360, hanging: 240 } } } }] },
    { reference: "numeros", levels: [{ level: 0, format: LevelFormat.DECIMAL, text: "%1.", alignment: AlignmentType.LEFT,
      style: { paragraph: { indent: { left: 360, hanging: 280 } } } }] },
  ] },
  sections: [{
    properties: { titlePage: true, page: { size: { width: PAGE_W, height: 16838 },
      margin: { top: 1531, bottom: 1134, left: MARG_LR, right: MARG_LR, header: 567, footer: 454 } } },
    headers: { default: header(), first: new Header({ children: [new Paragraph("")] }) },
    footers: { default: footer(), first: new Footer({ children: [new Paragraph("")] }) },
    children: [...cover(), ...out],
  }],
});
Packer.toBuffer(doc).then(buf => { fs.writeFileSync(OUT, buf); console.log("écrit", OUT, buf.length, "octets,", out.length, "blocs"); });
