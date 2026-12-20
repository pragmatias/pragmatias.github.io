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
          blocks[i].el.innerHTML = out.svg;
          // Schéma large : réduit jusqu'à 75 % au plus, puis défilement horizontal, pour que le texte reste lisible
          var svg = blocks[i].el.querySelector("svg");
          svg.style.minWidth = Math.round(svg.viewBox.baseVal.width * 0.75) + "px";
        } catch (err) {
          console.error("Schéma Mermaid non dessiné :", err); // le source reste affiché
        }
      }
    } while (again);
    drawing = false;
  }

  new MutationObserver(draw).observe(root, { attributes: true, attributeFilter: ["data-theme"] });

  // Les polices doivent être chargées pour que la taille des libellés soit juste
  document.fonts.ready.then(draw);
})();
