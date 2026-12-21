// Schémas Mermaid (layouts/_markup/render-codeblock-mermaid.html), dessinés aux couleurs du thème actif.
// Bibliothèque : assets/vendor/mermaid/mermaid.min.js (v11.17.2), chargée uniquement sur les pages qui ont un schéma.
(function () {
  "use strict";

  var root = document.documentElement;
  var blocks = Array.prototype.map.call(document.querySelectorAll(".prag-mermaid"), function (el) {
    return { el: el, source: el.textContent };
  });
  if (!blocks.length || !window.mermaid) return;

  function config() {
    var css = getComputedStyle(root);
    function color(name) { return css.getPropertyValue("--color-" + name).trim(); }
    var theme = root.getAttribute("data-theme");
    var bg = color("bg-primary");
    var text = color("fg-blog-texte");
    var node = color("bg-blog-code");
    var group = color("bg-blog-note");
    var border = color("fg-blog-border");
    return {
      startOnLoad: false,
      securityLevel: "strict",
      suppressErrorRendering: true,
      theme: "base",
      themeVariables: {
        darkMode: theme === "sombre" || theme === "crepuscule",
        fontFamily: getComputedStyle(blocks[0].el).fontFamily,
        background: bg,
        primaryColor: node,
        primaryTextColor: text,
        primaryBorderColor: border,
        secondaryColor: group,
        tertiaryColor: group,
        lineColor: text,
        textColor: text,
        titleColor: text,
        clusterBkg: group,
        clusterBorder: border,
        edgeLabelBackground: bg,
        noteBkgColor: group,
        noteTextColor: text,
        noteBorderColor: border
      }
    };
  }

  // ----- Visionneuse plein écran : agrandir, zoomer, déplacer un schéma -----
  var viewer = null;

  function label(el, name) { return el.getAttribute("data-label-" + name) || ""; }

  function iconButton(text, title, action) {
    var b = document.createElement("button");
    b.type = "button";
    b.className = "prag-diagram-btn";
    b.textContent = text;
    b.title = title;
    b.setAttribute("aria-label", title);
    b.setAttribute("data-diagram-action", action);
    return b;
  }

  function createViewer(src) {
    var dialog = document.createElement("dialog");
    dialog.className = "prag-diagram-viewer";

    var bar = document.createElement("div");
    bar.className = "prag-diagram-viewer-bar";
    var level = document.createElement("span");
    level.className = "prag-diagram-level";
    level.setAttribute("aria-live", "polite");
    bar.appendChild(iconButton("\u2212", label(src, "zoom-out"), "out"));
    bar.appendChild(level);
    bar.appendChild(iconButton("+", label(src, "zoom-in"), "in"));
    bar.appendChild(iconButton("\u2922", label(src, "fit"), "fit"));
    bar.appendChild(iconButton("1:1", label(src, "actual"), "actual"));
    bar.appendChild(iconButton("\u00d7", label(src, "close"), "close"));

    var stage = document.createElement("div");
    stage.className = "prag-diagram-viewer-stage";

    dialog.appendChild(bar);
    dialog.appendChild(stage);
    document.body.appendChild(dialog);

    var v = { dialog: dialog, stage: stage, level: level, svg: null, w: 0, h: 0, scale: 1 };

    function setScale(s, cx, cy) {
      s = Math.min(8, Math.max(0.1, s));
      // garder sous le pointeur (ou au centre) le même point du schéma
      var rect = stage.getBoundingClientRect();
      var px = cx === undefined ? rect.width / 2 : cx - rect.left;
      var py = cy === undefined ? rect.height / 2 : cy - rect.top;
      var fx = (stage.scrollLeft + px) / v.scale;
      var fy = (stage.scrollTop + py) / v.scale;
      v.scale = s;
      v.svg.setAttribute("width", Math.round(v.w * s));
      v.svg.setAttribute("height", Math.round(v.h * s));
      stage.scrollLeft = fx * s - px;
      stage.scrollTop = fy * s - py;
      level.textContent = Math.round(s * 100) + " %";
    }
    function fit() {
      var pad = 32;
      setScale(Math.min((stage.clientWidth - pad) / v.w, (stage.clientHeight - pad) / v.h));
      stage.scrollTo(0, 0);
    }
    v.setScale = setScale;
    v.fit = fit;

    bar.addEventListener("click", function (e) {
      var b = e.target.closest("[data-diagram-action]");
      if (!b) return;
      var a = b.getAttribute("data-diagram-action");
      if (a === "close") dialog.close();
      else if (a === "in") setScale(v.scale * 1.25);
      else if (a === "out") setScale(v.scale / 1.25);
      else if (a === "fit") fit();
      else if (a === "actual") setScale(1);
    });

    // Ctrl + molette (ou pincement sur pavé tactile) : zoom autour du pointeur ; molette seule : défilement
    stage.addEventListener("wheel", function (e) {
      if (!e.ctrlKey && !e.metaKey) return;
      e.preventDefault();
      setScale(v.scale * (e.deltaY < 0 ? 1.15 : 1 / 1.15), e.clientX, e.clientY);
    }, { passive: false });

    // Glisser pour déplacer le schéma
    var drag = null;
    stage.addEventListener("pointerdown", function (e) {
      if (e.button !== 0) return;
      drag = { x: e.clientX, y: e.clientY, l: stage.scrollLeft, t: stage.scrollTop };
      stage.setPointerCapture(e.pointerId);
      stage.classList.add("prag-dragging");
    });
    stage.addEventListener("pointermove", function (e) {
      if (!drag) return;
      stage.scrollLeft = drag.l - (e.clientX - drag.x);
      stage.scrollTop = drag.t - (e.clientY - drag.y);
    });
    function stop() { drag = null; stage.classList.remove("prag-dragging"); }
    stage.addEventListener("pointerup", stop);
    stage.addEventListener("pointercancel", stop);

    // Raccourcis clavier : + / - / 0 (ajuster) ; Échap ferme (natif)
    dialog.addEventListener("keydown", function (e) {
      if (e.key === "+" || e.key === "=") { setScale(v.scale * 1.25); e.preventDefault(); }
      else if (e.key === "-") { setScale(v.scale / 1.25); e.preventDefault(); }
      else if (e.key === "0") { fit(); e.preventDefault(); }
    });

    dialog.addEventListener("close", function () {
      root.style.overflow = "";
      stage.innerHTML = "";
      v.svg = null;
      if (v.opener && v.opener.isConnected) v.opener.focus(); // retour du focus sur le bouton d'ouverture
    });
    return v;
  }

  function openViewer(block) {
    var svg = block.querySelector("svg");
    if (!svg) return;
    if (!viewer) viewer = createViewer(block);
    var vb = svg.viewBox.baseVal;
    var clone = svg.cloneNode(true);
    clone.removeAttribute("style"); // largeurs min et max posées pour l'article
    clone.setAttribute("preserveAspectRatio", "xMidYMid meet");
    viewer.stage.innerHTML = "";
    viewer.stage.appendChild(clone);
    viewer.svg = clone;
    viewer.w = vb.width;
    viewer.h = vb.height;
    viewer.scale = 1;
    viewer.opener = block.querySelector(".prag-diagram-open");
    root.style.overflow = "hidden";
    viewer.dialog.showModal();
    viewer.fit();
  }

  // Accessibilité : nom du schéma (titre de la section qui le contient), source lisible, défilement au clavier
  function sectionTitle(el) {
    for (var n = el.previousElementSibling; n; n = n.previousElementSibling) {
      if (/^H[2-4]$/.test(n.tagName)) return n.textContent.trim();
    }
    return "";
  }

  function describe(el, source) {
    var svg = el.querySelector("svg");
    var title = sectionTitle(el);
    svg.setAttribute("role", "img");
    svg.setAttribute("aria-label", label(el, "name") + (title ? " - " + title : ""));
    var details = document.createElement("details");
    details.className = "prag-mermaid-source";
    var summary = document.createElement("summary");
    summary.textContent = label(el, "source");
    var pre = document.createElement("pre");
    pre.textContent = source.trim();
    details.appendChild(summary);
    details.appendChild(pre);
    el.appendChild(details);
  }

  // Zone de défilement atteignable au clavier, seulement si le schéma déborde
  function scrollable() {
    document.querySelectorAll(".prag-mermaid-scroll").forEach(function (box) {
      if (box.scrollWidth > box.clientWidth + 1) {
        box.setAttribute("tabindex", "0");
        box.classList.add("prag-scrollable");
        box.setAttribute("role", "region");
        box.setAttribute("aria-label", label(box.parentElement, "scroll"));
      } else {
        box.removeAttribute("tabindex");
        box.classList.remove("prag-scrollable");
        box.removeAttribute("role");
        box.removeAttribute("aria-label");
      }
    });
  }
  window.addEventListener("resize", scrollable);

  function addOpenButton(el) {
    var b = document.createElement("button");
    b.type = "button";
    b.className = "prag-diagram-open";
    b.title = label(el, "open");
    b.setAttribute("aria-label", b.title);
    b.textContent = "\u2922";
    el.appendChild(b);
  }

  // Ouverture : bouton, ou clic sur le schéma lorsque le bouton est affiché (masqué dans la variante « actuel »)
  document.addEventListener("click", function (e) {
    var block = e.target.closest(".prag-mermaid");
    if (!block || e.target.closest("a")) return;
    var b = block.querySelector(".prag-diagram-open");
    if (!b || b.offsetParent === null) return;
    if (e.target.closest(".prag-diagram-open") || e.target.closest("svg")) openViewer(block);
  });

  var drawing = false;
  var again = false;
  var count = 0;

  // Dessin en série ; un changement de thème pendant le dessin relance un passage complet.
  async function draw() {
    if (drawing) { again = true; return; }
    drawing = true;
    do {
      again = false;
      window.mermaid.initialize(config());
      for (var i = 0; i < blocks.length && !again; i++) {
        try {
          var out = await window.mermaid.render("prag-mermaid-" + count++, blocks[i].source);
          // Le schéma défile dans un conteneur interne : le bouton « Agrandir » reste fixe dans le coin du cadre
          blocks[i].el.innerHTML = '<div class="prag-mermaid-scroll">' + out.svg + "</div>";
          // Schéma large : réduit jusqu'à 75 % au plus, puis défilement horizontal, pour que le texte reste lisible
          var svg = blocks[i].el.querySelector("svg");
          svg.style.minWidth = Math.round(svg.viewBox.baseVal.width * 0.75) + "px";
          addOpenButton(blocks[i].el);
          describe(blocks[i].el, blocks[i].source);
        } catch (err) {
          console.error("Schéma Mermaid non dessiné :", err); // le source reste affiché
        }
      }
    } while (again);
    drawing = false;
    scrollable();
  }

  new MutationObserver(draw).observe(root, { attributes: true, attributeFilter: ["data-theme"] });

  // Les polices doivent être chargées pour que la taille des libellés soit juste
  document.fonts.ready.then(draw);
})();
