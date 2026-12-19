// Smart Energy Code Guide — Interactive Logic (Mobile + Desktop + EN/AR)

let currentFileId = window.CODE_FILES[0].id;
let currentLang = localStorage.getItem("cg_lang") || "both";
let currentTheme = localStorage.getItem("cg_theme") || "dark";
let wrapCode =
  localStorage.getItem("cg_wrap") === "1" ||
  (localStorage.getItem("cg_wrap") === null && (Math.min(window.innerWidth, screen.width || 9999) < 900));

function applyTheme() {
  document.documentElement.setAttribute("data-theme", currentTheme);
  document.getElementById("theme-btn").textContent = currentTheme === "light" ? "🌙" : "☀";
  const meta = document.querySelector('meta[name="theme-color"]');
  if (meta) meta.setAttribute("content", currentTheme === "light" ? "#f1f5f9" : "#080f1d");
}

function applyWrap() {
  document.body.classList.toggle("wrap-code", wrapCode);
  const btn = document.getElementById("wrap-btn");
  if (btn) btn.classList.toggle("is-on", wrapCode);
}

function toggleWrap() {
  wrapCode = !wrapCode;
  localStorage.setItem("cg_wrap", wrapCode ? "1" : "0");
  applyWrap();
}

function scrollToTop() {
  window.scrollTo({ top: 0, behavior: "smooth" });
}

function toggleTheme() {
  currentTheme = currentTheme === "light" ? "dark" : "light";
  localStorage.setItem("cg_theme", currentTheme);
  applyTheme();
}

function setLang(lang) {
  currentLang = lang;
  localStorage.setItem("cg_lang", lang);
  ["en", "ar", "both"].forEach((l) => {
    document.getElementById(`lang-${l}`).classList.toggle("active", l === lang);
  });
  renderFileList();
  renderHero();
  renderSections();
}

function selectFile(id) {
  currentFileId = id;
  document.getElementById("search-input").value = "";
  renderFileList();
  renderHero();
  renderSections();
  renderBottomNav();
  window.scrollTo({ top: 0, behavior: "smooth" });
}

function getCurrentFile() {
  return window.CODE_FILES.find((f) => f.id === currentFileId) || window.CODE_FILES[0];
}

function escapeHtml(text) {
  return text
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;");
}

// Single-pass syntax highlighter (safe: comments/strings never collide)
function highlightPython(line) {
  const escaped = escapeHtml(line);
  const tokenRe =
    /(#.*$)|("""[\s\S]*?"""|"[^"]*"|'[^']*')|\b(import|from|as|def|return|if|else|elif|for|while|in|not|and|or|with|try|finally|is|None|True|False)\b|\b(\d+(?:\.\d+)?)\b|\b(print|len|min|max|round|float|str|set|range|enumerate|open|Path|SparkSession|Pipeline|PipelineModel|DAG|BashOperator)\b/g;

  return escaped.replace(tokenRe, (match, cm, str, kw, num, fn) => {
    if (cm) return `<span class="cm">${cm}</span>`;
    if (str) return `<span class="str">${str}</span>`;
    if (kw) return `<span class="kw">${kw}</span>`;
    if (num) return `<span class="num">${num}</span>`;
    if (fn) return `<span class="fn">${fn}</span>`;
    return match;
  });
}

function renderCodeBlock(code, startLine) {
  const lines = code.split("\n");
  return lines
    .map((line, idx) => {
      const ln = startLine + idx;
      return `<div class="code-line"><span class="ln">${ln}</span><span>${highlightPython(line)}</span></div>`;
    })
    .join("");
}

function renderFileList() {
  const container = document.getElementById("file-list");
  container.innerHTML = window.CODE_FILES.map((file) => {
    const active = file.id === currentFileId ? "active" : "";
    const meta = currentLang === "ar" ? `${file.lines} سطر` : `${file.lines} lines · ${file.sections.length} parts`;
    return `
      <button type="button" class="file-btn ${active}" onclick="selectFile('${file.id}')">
        <div class="file-name">${escapeHtml(file.name)}</div>
        <div class="file-meta">${meta}</div>
      </button>
    `;
  }).join("");
}

function renderHero() {
  const file = getCurrentFile();
  const showEn = currentLang === "en" || currentLang === "both";
  const showAr = currentLang === "ar" || currentLang === "both";
  const gridClass = currentLang === "both" ? "summary-grid both" : "summary-grid";

  const enBox = showEn
    ? `<div class="summary-box"><div class="lang-tag">English Summary</div><div><strong>${escapeHtml(file.roleEn)}.</strong> ${escapeHtml(file.summaryEn)}</div></div>`
    : "";
  const arBox = showAr
    ? `<div class="summary-box lang-ar"><div class="lang-tag">ملخص بالعربي</div><div><strong>${escapeHtml(file.roleAr)}.</strong> ${escapeHtml(file.summaryAr)}</div></div>`
    : "";

  document.getElementById("file-hero").innerHTML = `
    <div class="hero-top">
      <h1>${escapeHtml(file.name)}</h1>
      <span class="pill">${file.lines} lines · ${file.sections.length} sections</span>
    </div>
    <div class="${gridClass}">${enBox}${arBox}</div>
  `;
}

function renderSections() {
  const file = getCurrentFile();
  const query = document.getElementById("search-input").value.trim().toLowerCase();
  const showEn = currentLang === "en" || currentLang === "both";
  const showAr = currentLang === "ar" || currentLang === "both";
  const explainClass = currentLang === "both" ? "explain-grid both" : "explain-grid";

  const filtered = file.sections.filter((sec) => {
    if (!query) return true;
    return (
      sec.code.toLowerCase().includes(query) ||
      sec.en.toLowerCase().includes(query) ||
      sec.ar.toLowerCase().includes(query) ||
      sec.titleEn.toLowerCase().includes(query) ||
      sec.titleAr.toLowerCase().includes(query)
    );
  });

  const container = document.getElementById("sections-container");
  if (!filtered.length) {
    container.innerHTML = `<div class="empty-msg">No matching lines found / لا توجد نتائج مطابقة لـ "${escapeHtml(query)}"</div>`;
    return;
  }

  container.innerHTML = filtered
    .map((sec) => {
      const endLine = sec.start + sec.code.split("\n").length - 1;
      const titleText =
        currentLang === "ar"
          ? sec.titleAr
          : currentLang === "en"
          ? sec.titleEn
          : `${sec.titleEn} · ${sec.titleAr}`;

      const enBox = showEn
        ? `<div class="explain-box"><div class="lang-tag">English</div><p>${escapeHtml(sec.en)}</p></div>`
        : "";
      const arBox = showAr
        ? `<div class="explain-box lang-ar"><div class="lang-tag">بالعربي</div><p>${escapeHtml(sec.ar)}</p></div>`
        : "";

      return `
        <article class="section-card">
          <div class="section-header">
            <span class="section-title">${escapeHtml(titleText)}</span>
            <span class="section-lines">Lines ${sec.start}–${endLine}</span>
          </div>
          <div class="section-body">
            <div class="code-wrap">${renderCodeBlock(sec.code, sec.start)}</div>
            <div class="${explainClass}">${enBox}${arBox}</div>
          </div>
        </article>
      `;
    })
    .join("");
}

function renderBottomNav() {
  const idx = window.CODE_FILES.findIndex((f) => f.id === currentFileId);
  const prev = idx > 0 ? window.CODE_FILES[idx - 1] : null;
  const next = idx < window.CODE_FILES.length - 1 ? window.CODE_FILES[idx + 1] : null;

  document.getElementById("nav-bottom").innerHTML = `
    <div style="min-width:0;">${prev ? `<button type="button" class="btn" onclick="selectFile('${prev.id}')">← ${escapeHtml(prev.name)}</button>` : ""}</div>
    <div style="min-width:0;">${next ? `<button type="button" class="btn" onclick="selectFile('${next.id}')">${escapeHtml(next.name)} →</button>` : ""}</div>
  `;
}

// Show Back-to-Top button after scrolling down
window.addEventListener("scroll", () => {
  const btn = document.getElementById("top-btn");
  if (btn) btn.classList.toggle("hidden", window.scrollY < 320);
}, { passive: true });

// Init
applyTheme();
applyWrap();
setLang(currentLang);
renderBottomNav();
