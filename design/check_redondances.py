#!/usr/bin/env python3
"""Contrôle des redondances : signale ce qui est écrit deux fois, et le code que rien n'appelle.

Règles : design/DSDS.md §5. L'existant est listé dans design/check_redondances_reference.json ;
seul ce qui n'y figure pas est signalé.

Contrôles :
  fonction   deux fonctions au même nom ou au même corps dans des fichiers différents (JS et Python)
  suite      6 lignes significatives identiques à deux endroits (JS et Python)
  css        deux blocs d'au moins 3 déclarations identiques
  dessin     le même tracé SVG à deux endroits
  morte      fonction Python ou JS définie et jamais citée ailleurs

Hors contrôle : pages générées, design/lab/, tests/, dépendances, et src/brulure.js et
src/cloth.js (effets WebGL autonomes).

Usage :
    python3 design/check_redondances.py        # exit 1 s'il y a du nouveau
    python3 design/check_redondances.py --tout # liste aussi l'existant toléré
    python3 design/check_redondances.py --ref  # réenregistre l'existant, avec l'accord de Fabien
"""
import ast
import hashlib
import json
import re
import sys
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
REFERENCE = ROOT / "design" / "check_redondances_reference.json"
IGNORES = {"src/brulure.js", "src/cloth.js", "src/ui/tokens.css"}
LIGNES = 6
# Méthodes appelées par la bibliothèque standard (HTMLParser), pas par nous.
APPELEES_PAR_PYTHON = {"main", "handle_starttag", "handle_endtag", "handle_data"}


def fichiers(*motifs):
    trouves = sorted({f for m in motifs for f in ROOT.glob(m)})
    return {f.relative_to(ROOT).as_posix(): f.read_text(encoding="utf-8")
            for f in trouves if f.relative_to(ROOT).as_posix() not in IGNORES}


def empreinte(texte):
    return hashlib.sha1(texte.encode()).hexdigest()[:10]


def lignes_utiles(texte):
    for n, ligne in enumerate(texte.split("\n"), 1):
        ligne = " ".join(ligne.split())
        if (ligne and not ligne.startswith(("//", "#", "*", "/*", "import ", "from "))
                and ligne not in ("{", "}", ");", "},", "});", "]", "],", ")")):
            yield n, ligne


def controler():
    """Rend {clé stable: message}. La clé ne dépend pas des numéros de ligne."""
    js = fichiers("src/*.js", "src/app/*.js", "src/ui/*.js")
    py = fichiers("*.py", "scripts/*.py", "design/*.py", "tools/*.py")
    css = fichiers("src/components.css", "src/ui/*.css")
    html = fichiers("src/template.html", "composants.html")
    trouve = {}

    # ── fonctions ──
    noms, corps, definies = defaultdict(set), defaultdict(set), {}
    for f, texte in js.items():
        for m in re.finditer(r"^(?:async )?function (\w+)", texte, re.M):
            noms[("js", m.group(1))].add(f)
            definies[m.group(1)] = f
        # les utilitaires d'une ligne : `const txt = v => …`, souvent recopiés de fichier en fichier
        for m in re.finditer(r"^\s{0,2}const (\w+) = (?:async )?(?:\([^()\n]*\)|\w+) =>", texte, re.M):
            noms[("js", m.group(1))].add(f)
    for f, texte in py.items():
        for noeud in ast.walk(ast.parse(texte)):
            if not isinstance(noeud, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            nom = noeud.name
            if nom.startswith("__") or nom in APPELEES_PAR_PYTHON:
                continue
            noms[("py", nom)].add(f)
            definies[nom] = f
            debut = noeud.body[0]
            suite = noeud.body[1:] if isinstance(debut, ast.Expr) and isinstance(debut.value, ast.Constant) else noeud.body
            forme = ast.dump(ast.Module(body=suite, type_ignores=[]))
            if len(forme) > 200:
                corps[forme].add(f"{f}:{nom}")
    for (langue, nom), ou in noms.items():
        if len(ou) > 1:
            trouve[f"fonction:{langue}:{nom}:{','.join(sorted(ou))}"] = f"fonction « {nom} » définie dans {', '.join(sorted(ou))}"
    for ou in corps.values():
        if len(ou) > 1 and len({o.split(':')[1] for o in ou}) > 1:
            trouve[f"fonction:corps:{','.join(sorted(ou))}"] = f"même corps : {', '.join(sorted(ou))}"

    # ── suites de lignes ──
    for langue in (js, py):
        vues = defaultdict(list)
        for f, texte in langue.items():
            lignes = list(lignes_utiles(texte))
            for i in range(len(lignes) - LIGNES + 1):
                bloc = "\n".join(l for _, l in lignes[i:i + LIGNES])
                vues[bloc].append((f, lignes[i][0]))
        prises = defaultdict(set)
        for bloc, ou in vues.items():
            if len(ou) < 2 or all(any(abs(n - p) < LIGNES + 4 for p in prises[f]) for f, n in ou):
                continue
            for f, n in ou:
                prises[f].add(n)
            trouve[f"suite:{empreinte(bloc)}"] = "lignes répétées : " + ", ".join(f"{f}:{n}" for f, n in ou[:4])

    # ── blocs CSS ──
    blocs = defaultdict(list)
    for f, texte in css.items():
        sans = re.sub(r"/\*.*?\*/", "", texte, flags=re.S)
        for selecteur, interieur in re.findall(r"([^{}]+)\{([^{}]*)\}", sans):
            decl = tuple(sorted(d.strip() for d in interieur.split(";") if d.strip()))
            if len(decl) >= 3:
                blocs[decl].append(f"{f} « {' '.join(selecteur.split())} »")
    for decl, ou in blocs.items():
        if len(ou) > 1:
            trouve[f"css:{empreinte(';'.join(decl))}:{len(ou)}"] = "bloc CSS identique : " + " ; ".join(ou)

    # ── tracés SVG ──
    traces = defaultdict(list)
    for f, texte in {**js, **html}.items():
        if f == "composants.html":
            continue
        for d in re.findall(r'\sd="([^"$\']{20,})"', texte):
            traces[d].append(f)
    for d, ou in traces.items():
        if len(ou) > 1:
            trouve[f"dessin:{empreinte(d)}:{len(ou)}"] = f"même tracé SVG dans {', '.join(ou)}"

    # ── code jamais appelé ──
    tests = fichiers("tests/*.py", "tests/*.mjs", "tests/parcours/*.mjs", "tests/types/*.js")
    tout = "\n".join([*js.values(), *py.values(), *html.values(), *tests.values()])
    for nom, f in definies.items():
        if len(re.findall(rf"\b{re.escape(nom)}\b", tout)) < 2:
            trouve[f"morte:{f}:{nom}"] = f"« {nom} » ({f}) n'est appelée nulle part"
    return trouve


def main():
    trouve = controler()
    if "--ref" in sys.argv:
        REFERENCE.write_text(json.dumps(sorted(trouve), ensure_ascii=False, indent=1) + "\n", encoding="utf-8")
        print(f"Référence enregistrée : {len(trouve)} redondances existantes.")
        return
    connu = set(json.loads(REFERENCE.read_text(encoding="utf-8"))) if REFERENCE.exists() else set()
    if "--tout" in sys.argv:
        for cle, message in sorted(trouve.items()):
            print(("  " if cle in connu else "+ ") + message)
    nouveau = [trouve[c] for c in sorted(set(trouve) - connu)]
    if not nouveau:
        print(f"✓ check_redondances : rien de nouveau ({len(set(trouve) & connu)} connues).")
        return
    print(f"✗ check_redondances : {len(nouveau)} nouvelle(s) redondance(s) (design/DSDS.md §5)")
    for message in nouveau:
        print(f"  {message}")
    sys.exit(1)


if __name__ == "__main__":
    main()
