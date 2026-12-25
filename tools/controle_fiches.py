#!/usr/bin/env python3
"""
Contrôle en lecture seule des fiches à l'affiche : doublons probables, fiches
vides, réalisateur différent de la fiche liée. N'écrit rien, ne supprime rien,
et sort toujours en 0 : il signale, il ne bloque pas.

    python3 tools/controle_fiches.py

Lecture avec la clé publique d'index.html. Le contrôle des réalisateurs demande
OMDB_API_KEY (variable d'environnement ou .env) ; sans elle, il est sauté.
"""
import difflib
import json
import os
import re
import sys
import unicodedata
from datetime import date
from pathlib import Path
from urllib.parse import quote
from urllib.request import Request, urlopen

RACINE = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(RACINE))
from scraper import _realisateur_concorde  # noqa: E402  (même règle qu'au scraping)

SEUIL_TITRES = 0.85


def _cle(titre: str) -> str:
    base = unicodedata.normalize("NFD", (titre or "").lower())
    base = "".join(c for c in base if not unicodedata.combining(c))
    return re.sub(r"[^a-z0-9]+", " ", base).strip()


def doublons(fiches: list) -> list:
    """Paires aux titres très proches. Des numéros différents = deux volets."""
    paires = []
    for i, a in enumerate(fiches):
        for b in fiches[i + 1:]:
            ka, kb = _cle(a["titre"]), _cle(b["titre"])
            if re.findall(r"\d+", ka) != re.findall(r"\d+", kb):
                continue
            if difflib.SequenceMatcher(None, ka, kb).ratio() >= SEUIL_TITRES:
                paires.append((a, b))
    return paires


def vides(fiches: list) -> list:
    return [f for f in fiches if not f.get("poster") or not f.get("synopsis")]


def _lire_supabase() -> list:
    html = (RACINE / "index.html").read_text(encoding="utf-8")
    url = re.search(r"https://[a-z]+\.supabase\.co", html).group(0)
    cle = re.search(r"eyJ[\w-]+\.[\w-]+\.[\w-]+|sb_publishable_[\w-]+", html).group(0)

    def tout(requete: str) -> list:
        lignes: list = []
        while True:
            req = Request(f"{url}/rest/v1/{requete}&limit=1000&offset={len(lignes)}",
                          headers={"apikey": cle, "Authorization": f"Bearer {cle}"})
            with urlopen(req, timeout=30) as r:
                page = json.load(r)
            lignes += page
            if len(page) < 1000:
                return lignes

    actifs = {s["film_id"] for s in tout(
        f"seances?select=film_id&date=gte.{date.today().isoformat()}&order=id")}
    return [f for f in tout(
        "films?select=id,titre,annee,realisateur,imdb_id,poster,synopsis&order=id")
        if f["id"] in actifs]


def _cle_omdb() -> str:
    if os.getenv("OMDB_API_KEY"):
        return os.environ["OMDB_API_KEY"].strip()
    env = RACINE / ".env"
    if env.exists():
        for ligne in env.read_text(encoding="utf-8").splitlines():
            if ligne.startswith("OMDB_API_KEY="):
                return ligne.split("=", 1)[1].strip()
    return ""


def ecarts_realisateur(fiches: list, cle: str) -> tuple:
    """(écarts, nombre de fiches non vérifiées)."""
    ecarts, illisibles = [], 0
    for f in fiches:
        if not f.get("imdb_id") or not f.get("realisateur"):
            continue
        try:
            url = f"https://www.omdbapi.com/?i={quote(f['imdb_id'])}&apikey={cle}"
            with urlopen(url, timeout=10) as r:
                lu = json.load(r)
        except Exception:
            illisibles += 1
            continue
        autre = lu.get("Director")
        if autre and autre != "N/A" and not _realisateur_concorde(f["realisateur"], autre.split(",")):
            ecarts.append((f, autre))
    return ecarts, illisibles


def main() -> None:
    fiches = _lire_supabase()
    print(f"Contrôle des fiches à l'affiche : {len(fiches)}")

    paires = doublons(fiches)
    print(f"\nDoublons probables : {len(paires)}")
    for a, b in paires:
        print(f"  - « {a['titre']} » ({a['annee']}) / « {b['titre']} » ({b['annee']})")

    sans = vides(fiches)
    print(f"\nFiches sans affiche ou sans synopsis : {len(sans)}")
    for f in sans:
        manque = " et ".join(n for n, c in (("affiche", "poster"), ("synopsis", "synopsis")) if not f.get(c))
        print(f"  - {f['titre']} (sans {manque})")

    cle = _cle_omdb()
    if not cle:
        print("\nRéalisateurs : non contrôlés (OMDB_API_KEY absente)")
        return
    ecarts, illisibles = ecarts_realisateur(fiches, cle)
    print(f"\nRéalisateurs discordants : {len(ecarts)}")
    for f, autre in ecarts:
        print(f"  - {f['titre']} : {f['realisateur']} en base, {autre} sur la fiche liée")
    if illisibles:
        print(f"  ({illisibles} fiche(s) non vérifiée(s) : OMDb a refusé ou n'a pas répondu)")


if __name__ == "__main__":
    try:
        main()
    except Exception as e:  # un contrôle en panne ne doit rien bloquer
        print(f"Contrôle des fiches impossible : {e}")
