// icd10.heissa.de: filters + chart + tables, rendered from the JSON embedded in index.html.
// No external requests, no inline script (CSP script-src 'self').
(function () {
  "use strict";
  var D = JSON.parse(document.getElementById("data").textContent);
  var LANG = document.documentElement.lang === "en" ? "en" : "de";
  var TX = {
    de: { open: "offen", aria: "Krankenhausfälle je 100.000 Einwohner nach ICD-10-Gruppe",
          census: "Einwohner: Zensus 2011 → 2022",
          per: " je 100.000 Einw.", cases: " Fälle", since: "ab ", allAges: "alle Altersgruppen", age: "Alter ",
          andOlder: " und älter", to: " bis unter ",
          hint1: "Je 100.000 Einwohner der gewählten Altersgruppe (", hint2: "; Rangfolge nach Veränderung je 100.000.",
          none: " Keine Gruppe passt zu dieser Auswahl.",
          per100k: " je 100.000", compare: " – zum Vergleich", vals: "Werte je 100.000 Einwohner (", year: "Jahr",
          total: "Gesamt", totalPct: "Gesamt % zu ", source: "Quelle", all1: "Alle Gruppen ", sorted: "), sortiert nach ",
          dec: "Abnahme", inc: "Zunahme", group: "Gruppe", change: "Veränderung", inPct: "in %",
          totalRow: "Gesamt (alle Gruppen)",
          pct: " %", locale: "de-DE", top: "größter Beitrag: ", ofChange: " der Veränderung", german: "",
          aAria: "Anteil der Bevölkerung mit ambulanter Diagnose", share: " % der Bevölkerung", pp: " Prozentpunkte",
          ppShort: "Pkt.", all0: "alle", women: "Frauen", men: "Männer", ageG: "Alter ", ageOld: " und älter",
          aHint1: "Anteil in % (", aHint2: "; Rangfolge nach Veränderung in Prozentpunkten. Nicht in der Rangfolge: ",
          aHint3: " (Kodierartefakt).", aAll: "Alle ambulanten Diagnosen ", aExcl: "Kodierartefakt, nicht in der Rangfolge",
          diag: "Diagnose", aNone: " Keine Diagnose passt zu dieser Auswahl." },
    en: { open: "open", aria: "Hospital cases per 100,000 inhabitants by ICD-10 group",
          census: "Population: census 2011 → 2022",
          per: " per 100,000 inh.", cases: " cases", since: "from ", allAges: "all ages", age: "age ",
          andOlder: " and older", to: " to under ",
          hint1: "Per 100,000 inhabitants of the selected age group (", hint2: "; ranked by change per 100,000.",
          none: " No group matches this selection.",
          per100k: " per 100,000", compare: " – for comparison", vals: "Values per 100,000 inhabitants (", year: "Year",
          total: "Total", totalPct: "Total % vs ", source: "Source", all1: "All groups ", sorted: "), sorted by ",
          dec: "decrease", inc: "increase", group: "Group", change: "Change", inPct: "in %",
          totalRow: "Total (all groups)",
          pct: "%", locale: "en-GB", top: "largest contribution: ", ofChange: " of the change", german: " (German)",
          aAria: "Share of the population with an outpatient diagnosis", share: "% of the population", pp: " percentage points",
          ppShort: "pts", all0: "all", women: "women", men: "men", ageG: "age ", ageOld: " and older",
          aHint1: "Share in % (", aHint2: "; ranked by change in percentage points. Not ranked: ",
          aHint3: " (coding artifact).", aAll: "All outpatient diagnoses ", aExcl: "coding artifact, not ranked",
          diag: "Diagnosis", aNone: " No diagnosis matches this selection." }
  }[LANG];
  D.groups = D.groups[LANG]; D.short = D.short[LANG];
  var B = D.ageBounds, OPEN = 999, TOP = 5, REF = "C", MIN_GROUP = 50;
  var $ = function (id) { return document.getElementById(id); };
  var TAB = "kh";  // active tab: "kh" (hospital, default) or "amb" (outpatient)

  // Bootstrap 5.3 colour mode follows the system setting
  var mq = window.matchMedia("(prefers-color-scheme: dark)");
  var setTheme = function () { document.documentElement.setAttribute("data-bs-theme", mq.matches ? "dark" : "light"); };
  setTheme();
  if (mq.addEventListener) mq.addEventListener("change", setTheme);

  var nf0 = new Intl.NumberFormat(TX.locale, { maximumFractionDigits: 0 });
  var nf1 = new Intl.NumberFormat(TX.locale, { minimumFractionDigits: 1, maximumFractionDigits: 1 });
  var f0 = function (v) { return nf0.format(v); };
  var fr = function (v) { return Math.abs(v) < 100 ? nf1.format(v) : nf0.format(v); };
  var sg = function (v, f) { return (v >= 0 ? "+" : "−") + f(Math.abs(v)); };
  var esc = function (s) {
    return String(s).replace(/[&<>"']/g, function (c) {
      return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c];
    });
  };

  // ---- controls -------------------------------------------------------------------------
  function opt(sel, value, text) {
    var o = document.createElement("option");
    o.value = value; o.textContent = text; sel.appendChild(o);
  }
  B.forEach(function (b) { opt($("ageFrom"), b, b === 0 ? "0" : String(b)); });
  B.slice(1).forEach(function (b) { opt($("ageTo"), b, String(b)); });
  opt($("ageTo"), OPEN, TX.open);
  $("ageTo").value = OPEN;  // default: all ages
  var yl = D.years[D.years.length - 1];
  D.starts.forEach(function (y) { opt($("period"), y, y + "–" + yl); });
  if (D.starts.indexOf(2020) >= 0) $("period").value = 2020;  // default as before; 2019 = pre-COVID reference

  function readHash() {
    var h = {};
    location.hash.replace(/^#/, "").split("&").forEach(function (p) {
      var kv = p.split("="); if (kv[0]) h[kv[0]] = decodeURIComponent(kv[1] || "");
    });
    var set = function (id, v) {
      if (v === undefined) return;
      var el = $(id);
      if (el.type === "checkbox") el.checked = v === "1";
      else if ([].some.call(el.options, function (o) { return o.value === v; })) el.value = v;
    };
    set("ageFrom", h.von); set("ageTo", h.bis); set("period", h.zeit); set("mode", h.anzeige); set("ref", h.krebs);
    set("aWho", h.amb); set("aPeriod", h.azeit); set("aMode", h.aanzeige);
    if (h.tab === "amb" || h.tab === "kh") TAB = h.tab;
  }
  function writeHash() {
    var h = "#tab=" + TAB + "&amb=" + $("aWho").value + "&azeit=" + $("aPeriod").value + "&aanzeige=" + $("aMode").value +
      "&von=" + $("ageFrom").value + "&bis=" + $("ageTo").value + "&zeit=" + $("period").value +
      "&anzeige=" + $("mode").value + "&krebs=" + ($("ref").checked ? 1 : 0);
    if (history.replaceState) history.replaceState(null, "", h);
    ["de", "en"].forEach(function (l) {  // language switch keeps the filter
      var a = $("lang-" + l); if (a) a.setAttribute("href", (l === "de" ? "/" : "/en/") + h);
    });
  }

  function state() {
    var from = +$("ageFrom").value, to = +$("ageTo").value;
    if (to <= from) {  // keep the range valid: move "bis" to the next bound
      to = B.filter(function (b) { return b > from; })[0] || OPEN;
      $("ageTo").value = to;
    }
    var allAges = from === 0 && to === OPEN;
    var start = +$("period").value;
    return { from: from, to: to, allAges: allAges, start: start, mode: $("mode").value, ref: $("ref").checked,
             years: D.years.filter(function (y) { return y >= start; }) };
  }

  // ---- data -------------------------------------------------------------------------------
  function inRange(i, s) { return B[i] >= s.from && B[i] < s.to; }
  function cell(L, y, s) {  // [cases, rate per 100k] or null
    if (s.allAges) {
      var c = (D.tot[L] || {})[y];
      return c === undefined ? null : [c, 1e5 * c / D.pop[y]];
    }
    var a = (D.age[L] || {})[y], p = D.popAge[y];
    if (!a || !p) return null;
    var cs = 0, ps = 0;
    for (var i = 0; i < B.length; i++) if (inRange(i, s)) { cs += a[i]; ps += p[i]; }
    return ps ? [cs, 1e5 * cs / ps] : null;
  }
  function total(y, s) {  // all groups together: [cases, rate per 100k]
    var cs = 0, ok = false;
    Object.keys(D.groups).forEach(function (L) { var c = cell(L, y, s); if (c) { cs += c[0]; ok = true; } });
    if (!ok) return null;
    if (s.allAges) return [cs, 1e5 * cs / D.pop[y]];
    var ps = 0, p = D.popAge[y];
    for (var i = 0; i < B.length; i++) if (inRange(i, s)) ps += p[i];
    return [cs, 1e5 * cs / ps];
  }
  function analyse(s) {
    return Object.keys(D.groups).map(function (L) {
      var v = s.years.map(function (y) { return cell(L, y, s); });
      if (v.some(function (x) { return x === null; })) return null;
      var first = v[0][1], last = v[v.length - 1][1];
      return { L: L, v: v, first: first, last: last, delta: last - first,
               pct: first > 0 ? 100 * (last / first - 1) : null };
    }).filter(function (g) { return g && (g.first > 0 || g.last > 0); });
  }

  function codeCell(k, y, s) {  // single code: [cases, rate per 100k]
    var c = D.detail[k];
    if (s.allAges) {
      var n = c.tot[y] || 0;
      return [n, 1e5 * n / D.pop[y]];
    }
    var a = c.age[y], p = D.popAge[y], cs = 0, ps = 0;
    for (var i = 0; i < B.length; i++) if (inRange(i, s)) { cs += a ? a[i] : 0; ps += p[i]; }
    return [cs, ps ? 1e5 * cs / ps : 0];
  }
  function topDetail(g, s) {  // code with the largest contribution in the direction of the group change
    var y0 = s.years[0], y1 = s.years[s.years.length - 1], best = null;
    Object.keys(D.detail).forEach(function (k) {
      if (k[0] !== g.L) return;
      var d = codeCell(k, y1, s)[1] - codeCell(k, y0, s)[1];
      if (best === null || (g.delta >= 0 ? d > best.d : d < best.d)) best = { k: k, d: d };
    });
    return best && best.d !== 0 && (g.delta >= 0) === (best.d > 0) ? best : null;
  }
  function codeTitle(k) {
    var t = D.detail[k].t;
    if (LANG === "en") return D.icdEn[k] ? esc(D.icdEn[k]) : esc(t) + '<span class="text-body-secondary">' + TX.german + "</span>";
    return esc(t);
  }

  // ---- chart --------------------------------------------------------------------------------
  function nice(span) {
    var raw = span / 6, p = Math.pow(10, Math.floor(Math.log10(raw))), m = raw / p;
    return (m <= 1 ? 1 : m <= 2 ? 2 : m <= 2.5 ? 2.5 : m <= 5 ? 5 : 10) * p;
  }
  function spread(want, gap, lo, hi) {
    // labels keep their order; first push down from the top, then pull up from the bottom limit
    var idx = want.map(function (_, i) { return i; }).sort(function (a, b) { return want[a] - want[b]; });
    var pos = want.slice(), prev = lo - gap;
    idx.forEach(function (i) { pos[i] = Math.max(want[i], prev + gap); prev = pos[i]; });
    var next = hi + gap;
    idx.slice().reverse().forEach(function (i) { pos[i] = Math.min(pos[i], next - gap); next = pos[i]; });
    return pos;
  }
  // lines: {key, name, short, cls, ref, pts: [[year, value, cases?]]}; cfg: {aria, tip(ln, p), fromZero}
  function chart(lines, s, cfg) {
    var n = lines.length, W = 780, L = 56, R = 230, T = 30, Bm = 44;
    var H = Math.max(420, T + Bm + n * 18 + 30);
    var vals = [];
    lines.forEach(function (ln) { ln.pts.forEach(function (p) { vals.push(p[1]); }); });
    var vmin = Math.min.apply(null, vals), vmax = Math.max.apply(null, vals);
    var fromZero = cfg.fromZero || vmin < 0.35 * vmax;
    var step = nice((vmax - (fromZero ? 0 : vmin)) || 1);
    var lo = fromZero ? 0 : Math.floor(vmin / step) * step, hi = Math.ceil(vmax / step) * step;
    if (hi === lo) hi = lo + step;
    var ys = s.years, X = function (yr) { return L + (yr - ys[0]) * (W - L - R) / Math.max(1, ys.length - 1); };
    var Y = function (v) { return T + (H - T - Bm) * (1 - (v - lo) / (hi - lo)); };
    var o = ['<svg viewBox="0 0 ' + W + " " + H + '" class="chart" role="img" aria-label="' + cfg.aria + '">'];
    for (var v = lo; v <= hi + 1e-9; v += step) {
      o.push('<line x1="' + L + '" x2="' + (W - R) + '" y1="' + Y(v).toFixed(1) + '" y2="' + Y(v).toFixed(1) + '" class="grid"/>');
      o.push('<text x="' + (L - 8) + '" y="' + (Y(v) + 4).toFixed(1) + '" class="tick" text-anchor="end">' + fr(v) + "</text>");
    }
    ys.forEach(function (yr) {
      o.push('<text x="' + X(yr).toFixed(1) + '" y="' + (H - Bm + 20) + '" class="tick" text-anchor="middle">' + yr + "</text>");
    });
    [[2023.5, TX.census]].forEach(function (m) {
      if (ys[0] < m[0] && m[0] < ys[ys.length - 1]) {
        o.push('<line x1="' + X(m[0]).toFixed(1) + '" x2="' + X(m[0]).toFixed(1) + '" y1="' + (T - 14) + '" y2="' + (H - Bm) + '" class="seam"/>');
        o.push('<text x="' + (X(m[0]) + 4).toFixed(1) + '" y="' + (T - 4) + '" class="note">' + m[1] + "</text>");
      }
    });
    var xe = X(ys[ys.length - 1]);
    var ends = lines.map(function (ln) { return Y(ln.pts[ln.pts.length - 1][1]); });
    var lab = spread(ends, 17, T, H - Bm);
    lines.forEach(function (ln, i) {
      o.push('<g class="ser ' + ln.cls + '">');
      o.push('<polyline points="' + ln.pts.map(function (p) { return X(p[0]).toFixed(1) + "," + Y(p[1]).toFixed(1); }).join(" ") +
             '" class="line' + (ln.ref ? " ref" : "") + '"/>');
      ln.pts.forEach(function (p) {
        o.push('<g class="pt"><title>' + esc(cfg.tip(ln, p)) + "</title><circle cx=\"" + X(p[0]).toFixed(1) + '" cy="' + Y(p[1]).toFixed(1) +
               '" r="12" class="hit"/><circle cx="' + X(p[0]).toFixed(1) + '" cy="' + Y(p[1]).toFixed(1) + '" r="4" class="dot"/></g>');
      });
      if (Math.abs(lab[i] - ends[i]) > 1)
        o.push('<line x1="' + (xe + 6).toFixed(1) + '" y1="' + ends[i].toFixed(1) + '" x2="' + (xe + 14).toFixed(1) +
               '" y2="' + lab[i].toFixed(1) + '" class="lead"/>');
      var short = ln.short + (ln.pts[0][0] > ys[0] ? " (" + TX.since + ln.pts[0][0] + ")" : "");
      o.push('<text x="' + (xe + 18).toFixed(1) + '" y="' + (lab[i] + 4).toFixed(1) + '" class="lab">' + ln.key +
             ' <tspan class="lab2">' + esc(short) + "</tspan></text>");
      o.push("</g>");
    });
    o.push('<line x1="' + L + '" x2="' + (W - R) + '" y1="' + (H - Bm) + '" y2="' + (H - Bm) + '" class="axis"/>');
    o.push("</svg>");
    return o.join("");
  }

  // ---- render -------------------------------------------------------------------------------
  function render() {
    var s = state();
    $("ref").disabled = s.mode === "all";  // all groups: cancer is in the chart anyway
    writeHash();
    var groups = analyse(s), shown;
    // never rank rare groups: at least MIN_GROUP per 100,000 in the first or last year
    var rankable = groups.filter(function (g) { return Math.max(g.first, g.last) >= MIN_GROUP; });
    if (s.mode === "up") shown = rankable.filter(function (g) { return g.delta > 0; }).sort(function (a, b) { return b.delta - a.delta; }).slice(0, TOP);
    else if (s.mode === "down") shown = rankable.filter(function (g) { return g.delta < 0; }).sort(function (a, b) { return a.delta - b.delta; }).slice(0, TOP);
    else shown = groups.slice().sort(function (a, b) { return b.last - a.last; });
    var mk = function (g, cls, ref) {
      return { L: g.L, key: g.L, name: D.groups[g.L], short: D.short[g.L] || D.groups[g.L], g: g, cls: cls, ref: ref,
               pts: g.v.map(function (x, k) { return [s.years[k], x[1], x[0]]; }) };
    };
    var lines = shown.map(function (g, i) { return mk(g, s.mode === "all" ? "sall" : "s" + i, false); });
    if (s.mode !== "all" && s.ref && !shown.some(function (g) { return g.L === REF; })) {
      var c = groups.filter(function (g) { return g.L === REF; })[0];
      if (c) lines.push(mk(c, "sref", true));
    }

    var ageTxt = s.allAges ? TX.allAges : TX.age + s.from + (s.to === OPEN ? TX.andOlder : TX.to + s.to);
    var period = s.years[0] + "–" + s.years[s.years.length - 1];
    var hint = TX.hint1 + ageTxt + "), " + period + TX.hint2;
    if (!lines.length) hint += TX.none;
    $("hint").textContent = hint;

    $("legend").innerHTML = s.mode === "all" ? "" : lines.map(function (ln) {
      var g = ln.g;
      return '<li class="' + ln.cls + '"><span class="sw' + (ln.ref ? " ref" : "") + '"></span><b>' + ln.L + "</b> " +
        esc(D.groups[ln.L]) + ' <span class="text-body-secondary">' + sg(g.delta, fr) + TX.per100k +
        (g.pct === null ? "" : " (" + sg(g.pct, f0) + TX.pct + ")") + (ln.ref ? TX.compare : "") + "</span></li>";
    }).join("");
    $("chart").innerHTML = lines.length ? chart(lines, s, {
      aria: TX.aria, fromZero: s.mode === "all",
      tip: function (ln, p) { return ln.key + " " + ln.name + " " + p[0] + ": " + fr(p[1]) + TX.per + " (" + f0(p[2]) + TX.cases + ")"; }
    }) : "";

    var tt = s.years.map(function (y) { return total(y, s); });
    $("valsTitle").textContent = TX.vals + ageTxt + ")";
    $("vals").innerHTML = "<thead><tr><th>" + TX.year + "</th>" + lines.map(function (ln) { return '<th class="text-end">' + ln.L + "</th>"; }).join("") +
      "<th class=\"text-end\">" + TX.total + "</th><th class=\"text-end\">" + TX.totalPct + s.years[0] + "</th></tr></thead><tbody>" + s.years.map(function (y, k) {
        return "<tr><td>" + y + "</td>" + lines.map(function (ln) {
          var x = ln.g.v[k];
          return '<td class="text-end">' + (x ? fr(x[1]) : "–") + "</td>";
        }).join("") + '<td class="text-end fw-semibold">' + (tt[k] ? fr(tt[k][1]) : "–") + '</td><td class="text-end">' +
          (tt[k] && tt[0] ? (k === 0 ? "0" + TX.pct : sg(100 * (tt[k][1] / tt[0][1] - 1), nf1.format) + TX.pct) : "–") +
          "</td></tr>";
      }).join("") + "</tbody>";

    function detailRow(g) {
      var b = topDetail(g, s);
      if (!b) return "";
      var share = g.delta !== 0 ? 100 * b.d / g.delta : null;
      if (share !== null && share > 100) share = null;  // other codes moved the opposite way
      return '<tr class="detail"><td></td><td colspan="5" class="wrap small text-body-secondary ps-3 pt-0">↳ ' + TX.top +
        "<b>" + esc(b.k) + "</b> " + codeTitle(b.k) + " · " + sg(b.d, fr) + TX.per100k +
        (share === null ? "" : " (" + f0(share) + TX.pct + TX.ofChange + ")") + "</td></tr>";
    }
    var order = groups.slice().sort(function (a, b) { return s.mode === "down" ? a.delta - b.delta : b.delta - a.delta; });
    $("allTitle").textContent = TX.all1 + period + " (" + ageTxt + TX.sorted +
      (s.mode === "down" ? TX.dec : TX.inc) + TX.per100k;
    $("all").innerHTML = '<thead><tr><th>ICD</th><th>' + TX.group + '</th><th class="text-end">' + s.years[0] + '</th><th class="text-end">' +
      s.years[s.years.length - 1] + '</th><th class="text-end">' + TX.change + '</th><th class="text-end">' + TX.inPct + '</th></tr></thead><tbody>' +
      order.map(function (g) {
        return "<tr><td>" + g.L + '</td><td class="wrap">' + esc(D.groups[g.L]) + '</td><td class="text-end">' + fr(g.first) +
          '</td><td class="text-end">' + fr(g.last) + '</td><td class="text-end">' + sg(g.delta, fr) + '</td><td class="text-end">' +
          (g.pct === null ? "–" : sg(g.pct, f0) + TX.pct) + "</td></tr>" + detailRow(g);
      }).join("") + (function () {
        var t0 = tt[0], t1 = tt[tt.length - 1];
        if (!t0 || !t1) return "";
        var d = t1[1] - t0[1];
        return '<tr class="fw-semibold table-group-divider"><td></td><td>' + TX.totalRow + '</td><td class="text-end">' + fr(t0[1]) +
          '</td><td class="text-end">' + fr(t1[1]) + '</td><td class="text-end">' + sg(d, fr) + '</td><td class="text-end">' +
          sg(100 * (t1[1] / t0[1] - 1), f0) + TX.pct + "</td></tr>";
      })() + "</tbody>";
  }

  // ---- outpatient (BARMER Arztreport) ----------------------------------------------------------
  var A = D.amb, AYL = A.years[A.years.length - 1];
  A.slices.forEach(function (sl, i) {
    var t = sl[1] === "Insgesamt" ? (sl[0] === "W" ? TX.women : sl[0] === "M" ? TX.men : TX.all0)
      : TX.ageG + (/\+$/.test(sl[1]) ? sl[1].replace("+", "") + TX.ageOld : sl[1].replace("-", "–"));
    opt($("aWho"), i, t);
  });
  A.starts.forEach(function (y) { opt($("aPeriod"), y, y + "–" + AYL); });
  var nf2 = new Intl.NumberFormat(TX.locale, { minimumFractionDigits: 2, maximumFractionDigits: 2 });
  var fpp = function (v) { return Math.abs(v) < 1 ? nf2.format(v) : nf1.format(v); };
  var short = function (t) {
    t = t.replace(/^(Bösartige Neubildung|Malignant neoplasm)( der| des| of(?: the)?)? /, LANG === "en" ? "Cancer: " : "Krebs: ");
    return t.length > 24 ? t.slice(0, 23).replace(/[ ,(\[]+\S*$/, "") + "…" : t; };
  var ambNote = function (k) {
    return A.note[k] ? ' <span class="badge text-bg-warning fw-normal">' + esc(A.note[k][LANG]) + "</span>" : "";
  };
  function ambTitle(k) {
    if (LANG === "en") return D.icdEn[k] || A.t[k] + TX.german;
    return A.t[k];
  }
  function renderAmb() {
    var si = +$("aWho").value, start = +$("aPeriod").value, mode = $("aMode").value;
    var i0 = A.years.indexOf(start), years = A.years.slice(i0);
    var rows = Object.keys(A.v).map(function (k) {
      var v = A.v[k][si].slice(i0), first = v[0], last = v[v.length - 1];
      return { k: k, v: v, first: first, last: last, ok: first !== null && last !== null,
               delta: first !== null && last !== null ? last - first : null,
               pct: first ? 100 * (last / first - 1) : null, excl: A.exclude.indexOf(k) >= 0 };
    });
    var rank = rows.filter(function (r) { return r.ok && !r.excl; }), shown;
    if (mode === "up") shown = rank.filter(function (r) { return r.delta > 0; }).sort(function (a, b) { return b.delta - a.delta; });
    else if (mode === "down") shown = rank.filter(function (r) { return r.delta < 0; }).sort(function (a, b) { return a.delta - b.delta; });
    else shown = rows.filter(function (r) { return r.k[0] === mode && r.last !== null && r.last > 0; })
                     .sort(function (a, b) { return b.last - a.last; });
    shown = shown.slice(0, TOP);
    var lines = shown.map(function (r, i) {
      var t = ambTitle(r.k);
      return { key: r.k, name: t, short: short(t), r: r, cls: "s" + i, ref: false,
               pts: r.v.map(function (x, k) { return [years[k], x]; }).filter(function (p) { return p[1] !== null; }) };
    });
    writeHash();
    var who = $("aWho").options[si].textContent, period = years[0] + "–" + AYL;
    $("aHint").textContent = TX.aHint1 + who + "), " + period + TX.aHint2 + A.exclude.join(", ") + TX.aHint3 +
      (lines.length ? "" : TX.aNone);
    $("aLegend").innerHTML = lines.map(function (ln) {
      var r = ln.r;
      return '<li class="' + ln.cls + '"><span class="sw"></span><b>' + ln.key + "</b> " + esc(ln.name) + ambNote(ln.key) +
        ' <span class="text-body-secondary">' + (r.ok ? sg(r.delta, fpp) + TX.pp +
        (r.pct === null ? "" : " (" + sg(r.pct, f0) + TX.pct + ")") : "") + "</span></li>";
    }).join("");
    $("aChart").innerHTML = lines.length ? chart(lines, { years: years }, {
      aria: TX.aAria, fromZero: false,
      tip: function (ln, p) { return ln.key + " " + ln.name + " " + p[0] + ": " + nf1.format(p[1]) + TX.share +
                                      (A.note[ln.key] ? " – " + A.note[ln.key][LANG] : ""); }
    }) : "";
    var order = rows.slice().sort(function (a, b) {
      if (a.delta === null || b.delta === null) return (a.delta === null) - (b.delta === null);
      return mode === "down" ? a.delta - b.delta : b.delta - a.delta;
    });
    $("aAllTitle").textContent = TX.aAll + "(" + order.length + ", " + who + ", " + period + TX.sorted +
      (mode === "down" ? TX.dec : TX.inc) + ")";
    var f2 = function (x) { return x === null ? "–" : nf1.format(x); };
    $("aAll").innerHTML = "<thead><tr><th>ICD</th><th>" + TX.diag + '</th><th class="text-end">' + years[0] +
      '</th><th class="text-end">' + AYL + '</th><th class="text-end">' + TX.ppShort + '</th><th class="text-end">' + TX.inPct +
      "</th></tr></thead><tbody>" + order.map(function (r) {
        return "<tr><td>" + r.k + '</td><td class="wrap">' + esc(ambTitle(r.k)) + ambNote(r.k) +
          (r.excl ? ' <span class="text-body-secondary">(' + TX.aExcl + ")</span>" : "") + '</td><td class="text-end">' +
          f2(r.first) + '</td><td class="text-end">' + f2(r.last) + '</td><td class="text-end">' +
          (r.delta === null ? "–" : sg(r.delta, fpp)) + '</td><td class="text-end">' +
          (r.pct === null ? "–" : sg(r.pct, f0) + TX.pct) + "</td></tr>";
      }).join("") + "</tbody>";
  }

  // ---- tabs (hospital / outpatient); without JS both sections stay visible ----------------
  function showTab(t) {
    TAB = t;
    [["kh", "krankenhaus"], ["amb", "ambulant"]].forEach(function (p) {
      var on = p[0] === t, b = $("tab-" + p[0]);
      b.classList.toggle("active", on); b.setAttribute("aria-selected", on ? "true" : "false");
      $(p[1]).hidden = !on;
    });
  }
  ["kh", "amb"].forEach(function (t) {
    $("tab-" + t).addEventListener("click", function () { showTab(t); writeHash(); });
  });

  readHash();
  showTab(TAB);
  ["ageFrom", "ageTo", "period", "mode", "ref"].forEach(function (id) { $(id).addEventListener("change", render); });
  ["aWho", "aPeriod", "aMode"].forEach(function (id) { $(id).addEventListener("change", renderAmb); });
  renderAmb();
  render();
})();
