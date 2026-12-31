#!/usr/bin/env python3
"""Lint du design system : refuse les valeurs brutes hors tokens.

src/components.css (le site), contrôles :
  1. Couleur brute (#hex, rgba/rgb) hors allowlist → doit être un var(--…).
  2. font-size / border-radius en px brut → doit être var(--fs-*) / var(--radius-*).
  3. Espacement de rythme (padding / margin / gap) hors grille 2px (valeur impaire > 1).

Ne contrôle PAS : width/height, top/left/right/bottom (positions, dont les positions
précises d'animation), box-shadow, letter-spacing, etc. — le px brut y est légitime.

src/ui/ (les composants), plus strict : voir `lint_composant`. Refusés : couleur en dur ;
dimension, position, typographie ou opacité sans token ; var(--…) inconnue ; variable locale
absente de LOCALES_APPROUVEES. Tolérés : mots-clés, 0, 1, 1px, 50 %, 100 %, -1 dans un calc(),
et les propriétés non contrôlées (bordures, ombres, flous, durées, transform).
Aucun commentaire ne désactive une règle : une exception s'écrit ici, avec l'accord de Fabien.

Usage :
    python3 design/check_tokens.py        # exit ≠ 0 s'il y a des violations

Une valeur légitimement unique (dégradé, teinte rare) s'ajoute à COLOR_ALLOWLIST
ci-dessous et se documente dans docs/design-system/color-mapping.md.
"""
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
TARGET = ROOT / "src" / "components.css"
UI = ROOT / "src" / "ui"

# Variables locales des composants. N'en ajouter qu'avec l'accord de Fabien.
LOCALES_APPROUVEES = {
    "showtime.css": {f"--showtime-top-{n}{s}" for n in ("heure", "version", "reserver", "billet")
                     for s in ("", "-mobile")} | {"--showtime-largeur"},
    "menu.css": {"--menu-largeur-min", "--menu-hauteur-max", "--menu-numero"},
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


def lint_tout():
    """Liste de (fichier, ligne, message) pour le site et les composants."""
    out = [(TARGET, n, msg) for n, msg in lint(TARGET.read_text(encoding="utf-8"))]
    tokens = set(re.findall(r'(--[\w-]+)\s*:', (UI / "tokens.css").read_text(encoding="utf-8")))
    for f in sorted(UI.glob("*.css")):
        if f.name != "tokens.css":
            out += [(f, n, msg) for n, msg in lint_composant(f.name, f.read_text(encoding="utf-8"), tokens)]
    for f in sorted(UI.glob("*.js")):
        out += [(f, n, msg) for n, msg in lint_script(f.read_text(encoding="utf-8"))]
    return out


def main() -> None:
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
