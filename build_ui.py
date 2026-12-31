#!/usr/bin/env python3
"""Assemble index.html depuis les sources src/ (fichier GÉNÉRÉ — ne pas éditer à la main).

Chaîne de build :
    src/ui/tokens.json ──(build_tokens.py)──▶ src/ui/tokens.css ─┐
    src/components.css ─────────────────────────────────────┤
    src/app/*.js ───────────────────────────────────────────┤
    src/template.html  ─────────────────────────────────────┴─▶ index.html

Le template contient des emplacements, remplacés par le contenu des fichiers :
    /*@@COWORK_TOKENS@@*/      -> src/ui/tokens.css
    /*@@COWORK_COMPONENTS@@*/  -> src/components.css
    /*@@JS:nom.js@@*/          -> src/app/nom.js

Usage :
    python3 build_ui.py           # régénère src/ui/tokens.css puis index.html
    python3 build_ui.py --check   # échoue si index.html n'est pas à jour (pour la CI)
"""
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

P_TOKENS = "/*@@COWORK_TOKENS@@*/"
P_COMPONENTS = "/*@@COWORK_COMPONENTS@@*/"
P_JS = re.compile(r"/\*@@JS:([\w.-]+)@@\*/\n")


def assemble() -> str:
    build_tokens.build()  # régénère src/ui/tokens.css depuis tokens.json
    template = TEMPLATE.read_text(encoding="utf-8")
    for marker, path in ((P_TOKENS, TOKENS_CSS), (P_COMPONENTS, COMPONENTS_CSS)):
        if marker not in template:
            sys.exit(f"ERREUR : marqueur {marker} absent de src/template.html.")
        template = template.replace(marker, path.read_text(encoding="utf-8"), 1)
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
        print("OK : index.html est à jour avec src/.")
        return
    INDEX.write_text(result, encoding="utf-8")
    print(f"index.html assemblé depuis src/ ({len(result)} octets).")
    build_gallery.build()  # garde la galerie design.html synchronisée avec tokens.json
    print("design.html : galerie synchronisée.")


if __name__ == "__main__":
    main()
