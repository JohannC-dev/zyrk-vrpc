(function () {
  if (window.hljs) document.querySelectorAll("pre code").forEach(function (el) {
    if (!el.className) el.classList.add("language-ts");
    try { hljs.highlightElement(el); } catch (e) {}
  });

  function flash(btn, text) {
    var old = btn.textContent;
    btn.textContent = text;
    setTimeout(function () { btn.textContent = old; }, 1400);
  }
  function copyText(text, btn) {
    (navigator.clipboard ? navigator.clipboard.writeText(text) : Promise.reject())
      .then(function () { flash(btn, "Copied"); }, function () { flash(btn, "Copy failed"); });
  }

  document.querySelectorAll(".doc pre").forEach(function (pre) {
    var b = document.createElement("button");
    b.className = "copy"; b.type = "button"; b.textContent = "Copy";
    b.onclick = function () { copyText(pre.querySelector("code").innerText, b); };
    pre.appendChild(b);
  });

  var md = document.querySelector(".copy-md");
  if (md) md.onclick = function () {
    fetch(md.dataset.md).then(function (r) { return r.text(); })
      .then(function (t) { copyText(t, md); }, function () { flash(md, "Copy failed"); });
  };

  var menu = document.querySelector(".menu");
  if (menu) menu.onclick = function () {
    var open = document.body.classList.toggle("nav-open");
    menu.setAttribute("aria-expanded", open);
  };

  // Plan de la page : surligne la section visible.
  var links = Array.prototype.slice.call(document.querySelectorAll(".toc a"));
  if (links.length && "IntersectionObserver" in window) {
    var byId = {};
    links.forEach(function (a) { byId[a.getAttribute("href").slice(1)] = a; });
    var io = new IntersectionObserver(function (entries) {
      entries.forEach(function (e) {
        if (!e.isIntersecting) return;
        links.forEach(function (a) { a.classList.remove("on"); });
        var a = byId[e.target.id]; if (a) a.classList.add("on");
      });
    }, { rootMargin: "-60px 0px -70% 0px" });
    document.querySelectorAll(".doc h2[id],.doc h3[id]").forEach(function (h) { io.observe(h); });
  }

  // Recherche : index chargé au premier usage, tout dans le navigateur.
  var input = document.querySelector(".search input");
  var box = document.querySelector(".results");
  var index = null, sel = -1;
  function load() {
    if (!index) index = fetch("/docs/search.json").then(function (r) { return r.json(); });
    return index;
  }
  function esc(s) { return s.replace(/[&<>"]/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c]; }); }
  function run() {
    var q = input.value.trim().toLowerCase();
    if (q.length < 2) { box.hidden = true; return; }
    load().then(function (pages) {
      var words = q.split(/\s+/), hits = [];
      pages.forEach(function (p) {
        var text = p.text.toLowerCase();
        if (!words.every(function (w) { return text.indexOf(w) >= 0 || p.title.toLowerCase().indexOf(w) >= 0; })) return;
        var score = p.title.toLowerCase().indexOf(q) >= 0 ? 10 : 0;
        p.sections.forEach(function (s) {
          if (s[1].toLowerCase().indexOf(q) >= 0) { hits.push({ url: "/docs/" + p.slug + "#" + s[0], title: s[1], where: p.title, score: 8 }); }
        });
        var i = text.indexOf(words[0]);
        var snip = i >= 0 ? p.text.slice(Math.max(0, i - 40), i + 80) : "";
        hits.push({ url: "/docs/" + p.slug, title: p.title, where: p.group, snip: snip, score: score + 1 });
      });
      hits.sort(function (a, b) { return b.score - a.score; });
      hits = hits.slice(0, 12); sel = -1;
      box.innerHTML = hits.length ? hits.map(function (h) {
        return '<a href="' + h.url + '">' + esc(h.title) + "<small>" + esc(h.where) + "</small>" + (h.snip ? "<em>…" + esc(h.snip) + "…</em>" : "") + "</a>";
      }).join("") : '<a aria-disabled="true">No result</a>';
      box.hidden = false;
    });
  }
  if (input) {
    input.addEventListener("focus", load);
    input.addEventListener("input", run);
    input.addEventListener("keydown", function (e) {
      var items = box.querySelectorAll("a[href]");
      if (e.key === "ArrowDown" || e.key === "ArrowUp") {
        e.preventDefault();
        sel = Math.max(0, Math.min(items.length - 1, sel + (e.key === "ArrowDown" ? 1 : -1)));
        items.forEach(function (a, i) { a.classList.toggle("sel", i === sel); });
      } else if (e.key === "Enter" && items.length) {
        location.href = items[Math.max(sel, 0)].getAttribute("href");
      } else if (e.key === "Escape") { box.hidden = true; input.blur(); }
    });
    document.addEventListener("click", function (e) { if (!e.target.closest(".search")) box.hidden = true; });
    document.addEventListener("keydown", function (e) {
      if (e.key === "/" && document.activeElement !== input) { e.preventDefault(); input.focus(); }
    });
  }
})();
