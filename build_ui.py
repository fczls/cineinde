#!/usr/bin/env python3
"""Assemble index.html depuis les sources src/ (fichier GÉNÉRÉ — ne pas éditer à la main).

Chaîne de build :
    src/ui/tokens.json ──(build_tokens.py)──▶ src/ui/tokens.css ─┐
    src/components.css ─────────────────────────────────────┤
    src/app/*.js ───────────────────────────────────────────┤
    src/ui/*.js, *.css (liste : src/ui/composants.json) ────┤
    src/template.html  ─────────────────────────────────────┴─▶ index.html

Le template contient des emplacements, remplacés par le contenu des fichiers :
    /*@@COWORK_TOKENS@@*/      -> src/ui/tokens.css
    /*@@COWORK_COMPONENTS@@*/  -> src/components.css
    /*@@JS:nom.js@@*/          -> src/app/nom.js
    /*@@UI_CSS@@*/, /*@@UI_JS@@*/ -> les composants, dans l'ordre de src/ui/composants.json

Les mêmes composants sont posés dans composants.html, entre les repères <!-- @ui:… -->.

Usage :
    python3 build_ui.py           # régénère src/ui/tokens.css puis index.html
    python3 build_ui.py --check   # échoue si index.html n'est pas à jour (pour la CI)
"""
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "design"))
import build_tokens  # noqa: E402
import build_gallery  # noqa: E402

TEMPLATE = ROOT / "src" / "template.html"
TOKENS_CSS = ROOT / "src" / "ui" / "tokens.css"
COMPONENTS_CSS = ROOT / "src" / "components.css"
APP_JS = ROOT / "src" / "app"
INDEX = ROOT / "index.html"
UI = ROOT / "src" / "ui"
PAGE_COMPOSANTS = ROOT / "composants.html"

P_TOKENS = "/*@@COWORK_TOKENS@@*/"
P_COMPONENTS = "/*@@COWORK_COMPONENTS@@*/"
P_JS = re.compile(r"/\*@@JS:([\w.-]+)@@\*/\n")


def composants() -> list[str]:
    """La liste unique, dans l'ordre de chargement. Un composant oublié ne partirait jamais en ligne."""
    noms = json.loads((UI / "composants.json").read_text(encoding="utf-8"))
    presents = {f.stem for f in UI.glob("*.js")}
    if set(noms) != presents:
        sys.exit(f"ERREUR : src/ui/composants.json et les fichiers de src/ui/ divergent : {sorted(set(noms) ^ presents)}")
    return noms


def feuilles_et_scripts() -> tuple[str, str]:
    noms = composants()
    css = "".join((UI / f"{n}.css").read_text(encoding="utf-8") for n in noms if (UI / f"{n}.css").exists())
    return css, "".join((UI / f"{n}.js").read_text(encoding="utf-8") for n in noms)


def page_composants() -> str:
    noms = composants()
    page = PAGE_COMPOSANTS.read_text(encoding="utf-8")
    blocs = {
        "css": "".join(f'<link rel="stylesheet" href="src/ui/{n}.css">\n' for n in noms if (UI / f"{n}.css").exists()),
        "js": "".join(f'<script src="src/ui/{n}.js"></script>\n' for n in noms),
    }
    for nom, contenu in blocs.items():
        repere = re.compile(rf"(<!-- @ui:{nom} -->\n).*?(<!-- /@ui:{nom} -->)", re.S)
        if not repere.search(page):
            sys.exit(f"ERREUR : repères @ui:{nom} absents de composants.html.")
        page = repere.sub(lambda m: m.group(1) + contenu + m.group(2), page)
    return page


def assemble() -> str:
    build_tokens.build()  # régénère src/ui/tokens.css depuis tokens.json
    template = TEMPLATE.read_text(encoding="utf-8")
    for marker, path in ((P_TOKENS, TOKENS_CSS), (P_COMPONENTS, COMPONENTS_CSS)):
        if marker not in template:
            sys.exit(f"ERREUR : marqueur {marker} absent de src/template.html.")
        template = template.replace(marker, path.read_text(encoding="utf-8"), 1)
    for marker, contenu in zip(("/*@@UI_CSS@@*/", "/*@@UI_JS@@*/"), feuilles_et_scripts()):
        if marker not in template:
            sys.exit(f"ERREUR : marqueur {marker} absent de src/template.html.")
        template = template.replace(marker, contenu, 1)
    # Le JavaScript vit dans src/app/ (vérifiable par TypeScript) et revient
    # à sa place au build. Un fichier orphelin ne partirait jamais en ligne.
    cites = set(P_JS.findall(template))
    presents = {f.name for f in APP_JS.glob("*.js")}
    if cites != presents:
        sys.exit(f"ERREUR : src/app/ et les marqueurs @@JS du gabarit divergent : "
                 f"{sorted(cites ^ presents)}")
    return P_JS.sub(lambda m: (APP_JS / m.group(1)).read_text(encoding="utf-8"), template)


def main() -> None:
    result = assemble()
    if "--check" in sys.argv:
        current = INDEX.read_text(encoding="utf-8") if INDEX.exists() else ""
        if current != result:
            sys.exit("ERREUR : index.html n'est pas à jour avec src/. "
                     "Lancer : python3 build_ui.py")
        if PAGE_COMPOSANTS.read_text(encoding="utf-8") != page_composants():
            sys.exit("ERREUR : composants.html ne charge pas la liste de src/ui/composants.json. "
                     "Lancer : python3 build_ui.py")
        print("OK : index.html est à jour avec src/.")
        return
    INDEX.write_text(result, encoding="utf-8")
    PAGE_COMPOSANTS.write_text(page_composants(), encoding="utf-8")
    print(f"index.html assemblé depuis src/ ({len(result)} octets).")
    build_gallery.build()  # garde la galerie design.html synchronisée avec tokens.json
    print("design.html : galerie synchronisée.")


if __name__ == "__main__":
    main()
