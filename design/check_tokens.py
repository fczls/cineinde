#!/usr/bin/env python3
"""Lint du design system : refuse les valeurs brutes hors tokens.

src/components.css (le site), contrôles :
  1. Couleur brute (#hex, rgba/rgb) hors allowlist → doit être un var(--…).
  2. font-size / border-radius en px brut → doit être var(--fs-*) / var(--radius-*).
  3. Espacement de rythme (padding / margin / gap) hors grille 2px (valeur impaire > 1).

Ne contrôle PAS : width/height, top/left/right/bottom (positions, dont les positions
précises d'animation), box-shadow, letter-spacing, etc. — le px brut y est légitime.

Tout le reste du site (.css, .html, .js, y compris les fichiers à venir) : voir `lint_site`. Le code
neuf y suit les règles des composants, et les éléments natifs (<button>, <input>, <select>,
<textarea>) y sont refusés. L'existant est toléré : il est compté dans design/check_tokens_reference.json,
et tout ce qui dépasse ce compte fait échouer.

src/ui/ (les composants), plus strict : voir `lint_composant`. Refusés : couleur en dur ;
dimension, position, typographie ou opacité sans token ; var(--…) inconnue ; variable locale
absente de LOCALES_APPROUVEES. Tolérés : mots-clés, 0, 1, 1px, 50 %, 100 %, -1 dans un calc(),
et les propriétés non contrôlées (bordures, ombres, flous, durées, transform).
Aucun commentaire ne désactive une règle : une exception s'écrit ici, avec l'accord de Fabien.

Usage :
    python3 design/check_tokens.py        # exit ≠ 0 s'il y a des violations
    python3 design/check_tokens.py --ref  # réenregistre l'existant toléré — avec l'accord de Fabien

Une valeur légitimement unique (dégradé, teinte rare) s'ajoute à COLOR_ALLOWLIST
ci-dessous et se documente dans docs/design-system/color-mapping.md.
"""
import json
import re
import sys
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
TARGET = ROOT / "src" / "components.css"
UI = ROOT / "src" / "ui"
REFERENCE = ROOT / "design" / "check_tokens_reference.json"

# Hors contrôle : dépendances, essais, tests et pages générées.
DOSSIERS_IGNORES = {".git", ".claude", ".venv", "node_modules", "assets", "data", "tests", "design/lab", "src/ui"}
GENERES = {"index.html", "design.html", "apercu-composants.html"}

# Variables locales des composants. N'en ajouter qu'avec l'accord de Fabien.
LOCALES_APPROUVEES = {
    "showtime.css": {f"--showtime-top-{n}{s}" for n in ("heure", "version", "reserver", "billet")
                     for s in ("", "-mobile")} | {"--showtime-largeur"},
    "menu.css": {"--menu-largeur-min", "--menu-hauteur-max", "--menu-numero"},
    "eventFilm.css": {"--affiche-largeur"},
    "filmVisual.css": {"--visuel-hauteur", "--visuel-hauteur-mobile", "--visuel-hauteur-reduite"},
    "podium.css": {f"--podium-hauteur-{n}" for n in ("recompense", "nomination", "selection")} | {"--podium-dessus", "--podium-fuite"},
}
# Gris des dégradés de Showtime, repris du site, sans token.
UI_COLOR_ALLOWLIST = {"rgba(102,102,102,0.20)"}
UI_BREAKPOINTS = {"820px"}

UI_COLOR_RE = re.compile(r'#[0-9a-fA-F]{3,8}\b|(?:rgba?|hsla?)\([^)]*\)')
COULEURS_NOMMEES_RE = re.compile(r'(?<![-\w])(white|black|red|green|blue|gold|gray|grey|orange|yellow)(?![-\w])', re.I)
CONTROLEES_RE = re.compile(r'^((min-|max-)?(width|height)|(padding|margin)(-\w+)*|(row-|column-)?gap|top|right|bottom|left|inset'
                           r'|flex-basis|font|font-size|font-weight|font-family|line-height|letter-spacing|opacity'
                           r'|border-radius|outline-offset)$')
DECLARATION_RE = re.compile(r'(?<=[{;])\s*([-\w]+)\s*:\s*([^;{}]+)(?=[;}])')

# One-offs couleur assumés (dégradés & teintes rares) — voir color-mapping.md.
COLOR_ALLOWLIST = {
    "#1c1608",
    "rgba(207,207,207,1)",
    "rgba(135,135,135,.77)",
    "rgba(102,102,102,0.20)", "rgba(102,102,102,0.40)",
    "rgba(12,11,11,0)", "rgba(12,11,11,.97)",
    "rgba(17,16,16,0)", "rgba(17,16,16,.32)", "rgba(17,16,16,.4)",
    "rgba(120,105,91,0)", "rgba(120,105,91,.30)",
}

COLOR_RE = re.compile(r'#[0-9a-fA-F]{3,6}\b|rgba?\([^)]*\)')
RHYTHM_RE = re.compile(r'\b(padding|margin|gap)[a-z-]*:\s*([^;{}]+)')


def _strip_comments(css: str) -> str:
    # Vide le contenu des /* */ mais préserve les sauts de ligne (n° de ligne exacts).
    return re.sub(r'/\*.*?\*/', lambda m: re.sub(r'[^\n]', ' ', m.group(0)), css, flags=re.S)


def lint(css: str):
    out = []
    for n, line in enumerate(_strip_comments(css).splitlines(), 1):
        # Piège CSS : `var()` n'est pas évalué dans une media query — la règle
        # entière est ignorée, en silence. Les seuils sont générés en variables
        # pour servir de LARGEUR (colonne de contenu), pas de condition.
        if "@media" in line and "var(--breakpoint" in line:
            out.append((n, "`var(--breakpoint-*)` dans un @media : CSS ne l'évalue pas "
                           "(règle ignorée en silence) → écrire le littéral"))
        for m in COLOR_RE.finditer(line):
            if m.group(0) not in COLOR_ALLOWLIST:
                out.append((n, f"couleur brute `{m.group(0)}` → var(--…) (ou allowlister si one-off)"))
        # « Playfair Display » n'est qu'un REPLI de Riegraf, pas un choix : un
        # titre qui l'écrit en clair rate la police de marque, en silence.
        for m in re.finditer(r"'(Playfair Display|Riegraf)'", line):
            out.append((n, f"famille `{m.group(1)}` écrite en clair → "
                           "var(--font-display) ou var(--font-display-italic)"))
        for prop, tok in (("font-size", "--fs-*"), ("border-radius", "--radius-*")):
            for m in re.finditer(rf'{prop}:\s*\d+px', line):
                out.append((n, f"`{m.group(0)}` en px brut → var({tok})"))
        for m in RHYTHM_RE.finditer(line):
            for px in re.findall(r'\b(\d+)px', m.group(2)):
                v = int(px)
                if v > 1 and v % 2 == 1:
                    out.append((n, f"espacement `{v}px` ({m.group(1)}) hors grille 2px → valeur paire"))
    return out


def _valeur_brute(valeur: str) -> bool:
    """Reste-t-il un choix de design écrit en dur, une fois les var() retirées ?"""
    reste = re.sub(r'var\(--[\w-]+\)', ' ', valeur).replace('!important', ' ')
    reste = re.sub(r'-1\s*\*', ' ', reste)
    return any(n not in {"0", "0px", "1", "1px", "50%", "100%"}
               for n in re.findall(r'(?<![\w.-])-?(?:\d*\.)?\d+(?:%|[a-z]+)?', reste))


def lint_composant(nom: str, css: str, tokens: set):
    css = _strip_comments(css)
    ligne = lambda position: css.count("\n", 0, position) + 1
    locales = LOCALES_APPROUVEES.get(nom, set())
    out = []
    for n, texte in enumerate(css.splitlines(), 1):
        for m in re.finditer(r'@media[^{]*width\s*:\s*([\w.]+)', texte):
            if m.group(1) not in UI_BREAKPOINTS:
                out.append((n, f"seuil `{m.group(1)}` hors des points de rupture ({', '.join(sorted(UI_BREAKPOINTS))})"))
    for m in DECLARATION_RE.finditer(css):
        prop, valeur, n = m.group(1), m.group(2).strip(), ligne(m.start(1))
        for c in UI_COLOR_RE.findall(valeur) + COULEURS_NOMMEES_RE.findall(re.sub(r'var\([^)]*\)', '', valeur)):
            if c not in UI_COLOR_ALLOWLIST:
                out.append((n, f"couleur en dur `{c}` → var(--…)"))
        for v in re.findall(r'var\(\s*(--[\w-]+)', valeur):
            if v not in tokens and v not in locales:
                out.append((n, f"`{v}` n'existe ni dans les tokens ni dans les variables locales approuvées"))
        if prop.startswith("--"):
            if prop not in locales:
                out.append((n, f"variable locale `{prop}` non approuvée → demander l'accord avant de la créer"))
        elif CONTROLEES_RE.match(prop):
            famille = prop == "font-family" and not valeur.startswith(("var(", "inherit"))
            graisse = prop in ("font", "font-weight") and re.search(r'\b(bold|bolder|lighter)\b', valeur)
            if famille or graisse or _valeur_brute(valeur):
                out.append((n, f"`{prop}: {valeur}` sans token → var(--…)"))
    return sorted(out)


def lint_script(source: str):
    """Dans le JavaScript d'un composant : ni couleur, ni px dans un style="…"."""
    out = []
    for n, texte in enumerate(source.splitlines(), 1):
        out += [(n, f"couleur en dur `{c}` → classe CSS et var(--…)") for c in UI_COLOR_RE.findall(texte)]
        out += [(n, f"style en ligne avec px `{s}` → classe CSS") for s in re.findall(r'style="([^"]*\dpx[^"]*)"', texte)]
    return out


NATIF_RE = re.compile(r'<(button|input|select|textarea)\b|createElement\(\s*[\'"](button|input|select|textarea)[\'"]', re.I)
# Une couleur écrite : ni une entité (&#039;) ni une ancre d'URL.
COULEUR_ECRITE_RE = re.compile(r'(?<![&\w/])#(?:[0-9a-fA-F]{8}|[0-9a-fA-F]{6}|[0-9a-fA-F]{3,4})(?![\w-])|(?:rgba?|hsla?)\([^)]*\)')
STYLE_ATTRIBUT_RE = re.compile(r'style=\\?"([^"]*?)\\?"')
STYLE_JS_RE = re.compile(r'\.style\.(\w+)\s*=\s*([\'"`])(.*?)\2')
BLOC_STYLE_RE = re.compile(r'(<style[^>]*>)(.*?)(</style>)', re.S | re.I)


def _declarations_brutes(css: str):
    """Les règles des composants, sans celles sur les variables (le site a les siennes)."""
    return [(n, m) for n, m in lint_composant("", css, set()) if "variable locale" not in m and "n'existe ni" not in m]


def lint_site(nom: str, source: str):
    """Un fichier du site hors bibliothèque : .css, .html ou .js. Liste de (ligne, message)."""
    if nom.endswith(".css"):
        return _declarations_brutes(source)
    out, ligne = [], lambda texte, position: texte.count("\n", 0, position) + 1
    reste = source
    if nom.endswith(".html"):
        for m in BLOC_STYLE_RE.finditer(source):
            decalage = ligne(source, m.start(2)) - 1
            out += [(n + decalage, msg) for n, msg in _declarations_brutes(m.group(2))]
        # le contenu des <style> est déjà jugé : on le vide en gardant les numéros de ligne
        reste = BLOC_STYLE_RE.sub(lambda m: m.group(1) + re.sub(r'[^\n]', ' ', m.group(2)) + m.group(3), source)
    for n, texte in enumerate(reste.splitlines(), 1):
        if texte.lstrip().startswith(("//", "*", "/*")):
            continue
        out += [(n, f"couleur en dur `{c}` → classe CSS et var(--…)") for c in COULEUR_ECRITE_RE.findall(texte)]
        for m in NATIF_RE.finditer(texte):
            balise = (m.group(1) or m.group(2)).lower()
            out.append((n, f"élément <{balise}> écrit à la main → un composant de src/ui/"))
        for m in STYLE_ATTRIBUT_RE.finditer(texte):
            style = re.sub(r'\$\{[^}]*\}', 'var(--x)', m.group(1))
            out += [(n, msg) for _, msg in _declarations_brutes("a{" + style + ";}") if "couleur" not in msg]
        for m in STYLE_JS_RE.finditer(texte):
            prop = re.sub(r'[A-Z]', lambda c: "-" + c.group(0).lower(), m.group(1))
            css = m.group(3) if prop == "css-text" else f"{prop}:{m.group(3)}"
            css = re.sub(r'\$\{[^}]*\}', 'var(--x)', css)
            out += [(n, msg) for _, msg in _declarations_brutes("a{" + css + ";}") if "couleur" not in msg]
    return sorted(out)


def fichiers_du_site(racine: Path = ROOT):
    for f in sorted(racine.rglob("*")):
        relatif = f.relative_to(racine).as_posix()
        if f.suffix not in {".css", ".html", ".js"} or not f.is_file() or relatif in GENERES:
            continue
        if any(relatif.startswith(d + "/") or f"/{d}/" in relatif for d in DOSSIERS_IGNORES):
            continue
        yield relatif, f


def violations_du_site():
    return {relatif: lint_site(relatif, f.read_text(encoding="utf-8")) for relatif, f in fichiers_du_site()}


def depassements(trouvees: dict, tolerees: dict):
    """Ce qui dépasse l'existant enregistré. Les lignes bougent : on compare des comptes, pas des numéros."""
    out = []
    for relatif, liste in trouvees.items():
        comptes = Counter(msg for _, msg in liste)
        for msg, total in comptes.items():
            permis = tolerees.get(relatif, {}).get(msg, 0)
            if total > permis:
                lignes = ", ".join(str(n) for n, m in liste if m == msg)
                precision = f" ({total} au lieu de {permis} tolérés, lignes {lignes})" if permis else ""
                out.append((ROOT / relatif, next(n for n, m in liste if m == msg), msg + precision))
    return out


def lint_tout():
    """Liste de (fichier, ligne, message) pour le site et les composants."""
    out = [(TARGET, n, msg) for n, msg in lint(TARGET.read_text(encoding="utf-8"))]
    tokens = set(re.findall(r'(--[\w-]+)\s*:', (UI / "tokens.css").read_text(encoding="utf-8")))
    for f in sorted(UI.glob("*.css")):
        if f.name != "tokens.css":
            out += [(f, n, msg) for n, msg in lint_composant(f.name, f.read_text(encoding="utf-8"), tokens)]
    for f in sorted(UI.glob("*.js")):
        out += [(f, n, msg) for n, msg in lint_script(f.read_text(encoding="utf-8"))]
    # Sans fichier de référence, rien n'est toléré.
    tolerees = json.loads(REFERENCE.read_text(encoding="utf-8")) if REFERENCE.exists() else {}
    return out + depassements(violations_du_site(), tolerees)


def main() -> None:
    if "--ref" in sys.argv:
        existant = {f: dict(sorted(Counter(m for _, m in v).items())) for f, v in violations_du_site().items() if v}
        REFERENCE.write_text(json.dumps(existant, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")
        print(f"Référence enregistrée : {sum(sum(v.values()) for v in existant.values())} écarts tolérés.")
        return
    violations = lint_tout()
    if violations:
        print(f"✗ check_tokens : {len(violations)} violation(s) :", file=sys.stderr)
        for f, n, msg in violations:
            print(f"  {f.relative_to(ROOT)}:{n} : {msg}", file=sys.stderr)
        print("\nRègles : design/DSDS.md §2. Tokens : src/ui/tokens.json.", file=sys.stderr)
        sys.exit(1)
    print("✓ check_tokens : aucune valeur brute hors tokens.")


if __name__ == "__main__":
    main()
