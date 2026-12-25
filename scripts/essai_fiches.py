#!/usr/bin/env python3
"""
ESSAI — équipe, palmarès et tournage pour les fiches film.

Lit programme.json, interroge Wikidata et TMDB (et Wikipédia avec --wikipedia),
et écrit un JSON et un rapport Markdown À RELIRE. N'écrit RIEN en base, n'importe
ni supabase ni scraper, n'appelle aucun modèle. Bibliothèque standard seulement.

    python3 scripts/essai_fiches.py                  # économe : Wikidata + TMDB
    python3 scripts/essai_fiches.py --wikipedia      # + prix et tournage
    options : --film "Titre"  --limit N  --sortie DOSSIER
              --accepter "Titre"   valide un changement signalé (ou "tout")

Garde-fous : chaque passage est comparé au précédent (fiches.json du dossier de
sortie). Contenu illisible ou disparu → l'ancienne version est gardée, l'alerte
est écrite dans alertes.md et le script sort en code 3.

TMDB_API_KEY est lue dans l'environnement, sinon dans .env. Sans elle, l'équipe
vient de Wikidata seul et les « autres films » restent vides.
"""
import argparse
import json
import os
import re
import sys
import time
import unicodedata
import urllib.error
import urllib.parse
import urllib.request
from datetime import date
from pathlib import Path

RACINE = Path(__file__).resolve().parent.parent
UA = {"User-Agent": "cineinde-essai-fiches/0.1", "Accept": "application/json"}
SPARQL = "https://query.wikidata.org/sparql"
TMDB = "https://api.themoviedb.org/3/"

# rôle affiché → (propriété Wikidata, intitulé TMDB du poste)
ROLES = {
    "Réalisation": ("P57", "Director"),
    "Image": ("P344", "Director of Photography"),
    "Musique": ("P86", "Original Music Composer"),
    "Montage": ("P1040", "Editor"),
}
MAX_PAR_ROLE = 2
MAX_AUTRES_FILMS = 3
MAX_TOP_PRIX = 3
MAX_TOURNAGE = 700  # caractères


# ── Réseau ──────────────────────────────────────────────────────────────────
def lire_json(url, data=None, essais=4):
    """JSON d'une URL, ou None. Sur 429 on attend ce que le serveur demande."""
    corps = urllib.parse.urlencode(data).encode() if data else None
    for i in range(essais):
        try:
            req = urllib.request.Request(url, data=corps, headers=UA)
            with urllib.request.urlopen(req, timeout=60) as r:
                return json.load(r)
        except urllib.error.HTTPError as e:
            if e.code != 429 and e.code < 500:
                return None
            attente = int(e.headers.get("retry-after") or 30 * (i + 1))
        except (urllib.error.URLError, TimeoutError, ValueError):
            attente = 5 * (i + 1)
        if i < essais - 1:
            time.sleep(attente + 1)
    return None


# ── Wikidata ────────────────────────────────────────────────────────────────
LABELS = 'SERVICE wikibase:label { bd:serviceParam wikibase:language "fr,mul,en". }'


def sparql(requete):
    """Lignes d'une requête. Une panne LÈVE : un « 0 résultat » muet mentirait."""
    r = lire_json(SPARQL, {"query": requete, "format": "json"})
    if r is None:
        raise RuntimeError("Wikidata ne répond pas (limite de débit ?). Relancer plus tard.")
    time.sleep(2)
    return [{k: v["value"] for k, v in b.items()} for b in r["results"]["bindings"]]


def qid(uri):
    return uri.rsplit("/", 1)[-1]


def wikidata(imdb_ids):
    """Tout Wikidata en cinq requêtes groupées, quel que soit le nombre de films."""
    vals = " ".join(f'"{i}"' for i in imdb_ids)
    base = f"VALUES ?i {{ {vals} }} ?f wdt:P345 ?i ."
    out = {i: {"qid": None, "tmdb": None, "wikipedia": None, "equipe": {},
               "prix_film": [], "prix_pour_ce_film": []} for i in imdb_ids}

    for r in sparql(f"SELECT ?i ?f ?t ?fr WHERE {{ {base} OPTIONAL {{ ?f wdt:P4947 ?t }} "
                    "OPTIONAL { ?fr schema:about ?f; schema:isPartOf <https://fr.wikipedia.org/> } }"):
        out[r["i"]].update(qid=qid(r["f"]), tmdb=r.get("t"), wikipedia=r.get("fr"))

    roles = " ".join(f'(wdt:{p} "{nom}")' for nom, (p, _) in ROLES.items())
    personnes = {}
    for r in sparql(f"SELECT ?i ?role ?p ?pLabel WHERE {{ {base} VALUES (?prop ?role) {{ {roles} }} "
                    f"?f ?prop ?p . {LABELS} }}"):
        p = personnes.setdefault(qid(r["p"]), {"nom": r["pLabel"], "prix": []})
        liste = out[r["i"]]["equipe"].setdefault(r["role"], [])
        if p not in liste:
            liste.append(p)

    for r in sparql(f"SELECT ?i ?type ?aLabel ?d WHERE {{ {base} "
                    'VALUES (?p ?ps ?type) { (p:P166 ps:P166 "Prix") (p:P1411 ps:P1411 "Nomination") } '
                    f"?f ?p ?s . ?s ?ps ?a . OPTIONAL {{ ?s pq:P585 ?d }} {LABELS} }}"):
        out[r["i"]]["prix_film"].append(
            {"type": r["type"], "nom": r["aLabel"], "annee": r.get("d", "")[:4]})

    for r in sparql(f"SELECT ?i ?type ?aLabel ?qLabel WHERE {{ {base} "
                    'VALUES (?p ?ps ?type) { (p:P166 ps:P166 "Prix") (p:P1411 ps:P1411 "Nomination") } '
                    f"?q ?p ?s . ?s ?ps ?a ; pq:P1686 ?f . FILTER(?q != ?f) {LABELS} }}"):
        out[r["i"]]["prix_pour_ce_film"].append(
            {"type": r["type"], "nom": r["aLabel"], "personne": r["qLabel"]})

    if personnes:
        qs = " ".join(f"wd:{q}" for q in personnes)
        # ?w : l'œuvre primée. On écarte plus bas les prix obtenus pour CE film.
        for r in sparql(f"SELECT ?p ?type ?aLabel ?d ?w ?wLabel WHERE {{ VALUES ?p {{ {qs} }} "
                        'VALUES (?prop ?ps ?type) { (p:P166 ps:P166 "Prix") (p:P1411 ps:P1411 "Nomination") } '
                        "?p ?prop ?s . ?s ?ps ?a . OPTIONAL { ?s pq:P585 ?d } "
                        f"OPTIONAL {{ ?s pq:P1686 ?w }} {LABELS} }}"):
            personnes[qid(r["p"])]["prix"].append(
                {"type": r["type"], "nom": r["aLabel"], "annee": r.get("d", "")[:4],
                 "oeuvre": r.get("wLabel"), "oeuvre_qid": qid(r["w"]) if "w" in r else None})
    return out


# Du plus prestigieux au moins : sert à choisir les prix montrés en tête.
RANGS_PRIX = [re.compile(rx, re.I) for rx in (
    r"^oscar|(?<!british )academy award",
    r"palme d.or|lion d.or|ours d.or|festival de cannes|mostra|berlinale",
    r"c[ée]sar",
    r"british academy|bafta",
    r"golden globe",
    r"cin[ée]ma europ[ée]en|european film",
    r"emmy|grammy",
)]


def rang(nom):
    return next((i for i, rx in enumerate(RANGS_PRIX) if rx.search(nom)), len(RANGS_PRIX))


def prix_passes(prix, film_qid):
    """Ce qu'une personne a obtenu sur d'AUTRES films, œuvre par œuvre.

    [{oeuvre, type, total, top}] : les récompenses de l'œuvre, ou ses nominations
    si elle n'a rien gagné. Sans œuvre citée, P166 mêle décorations, doctorats et
    prix littéraires, et on ne sait pas si le prix va au film affiché : on
    écarte, quitte à perdre quelques distinctions de carrière.
    """
    oeuvres = {}
    for p in prix:
        if not p["oeuvre"] or re.fullmatch(r"Q\d+", p["oeuvre"]) or (film_qid and p["oeuvre_qid"] == film_qid):
            continue
        o = oeuvres.setdefault(p["oeuvre_qid"], {"oeuvre": p["oeuvre"], "Prix": {}, "Nomination": {}})
        o[p.get("type", "Prix")][(p["nom"], p["annee"])] = {"nom": p["nom"], "annee": p["annee"]}
    out = []
    for o in oeuvres.values():
        cle = "recompenses" if o["Prix"] else "nominations"
        liste = sorted(o["Prix" if o["Prix"] else "Nomination"].values(),
                       key=lambda p: (rang(p["nom"]), bool(re.search(r"public|people", p["nom"], re.I)),
                                      p["nom"], p["annee"]))
        out.append({"oeuvre": o["oeuvre"], "type": cle, "total": len(liste), "top": liste[:MAX_TOP_PRIX]})
    # Les films primés d'abord, puis le prix le plus prestigieux, le nombre, la date.
    out.sort(key=lambda o: (o["type"] != "recompenses", rang(o["top"][0]["nom"]), -o["total"],
                            -int(max((p["annee"] for p in o["top"]), default="") or 0), o["oeuvre"]))
    return out   # toutes : la fiche en donne le total, le détail est replié


# ── TMDB ────────────────────────────────────────────────────────────────────
def cle_tmdb():
    if os.getenv("TMDB_API_KEY"):
        return os.environ["TMDB_API_KEY"]
    env = RACINE / ".env"
    if env.exists():
        for ligne in env.read_text(encoding="utf-8").splitlines():
            if ligne.startswith("TMDB_API_KEY="):
                return ligne.split("=", 1)[1].strip().strip("\"'") or None
    return None


def latin(texte):
    return all("LATIN" in unicodedata.name(c, "") for c in texte if c.isalpha())


class Tmdb:
    def __init__(self, cle):
        self.cle, self.cache, self.appels = cle, {}, 0

    def get(self, chemin, **params):
        url = TMDB + chemin + "?" + urllib.parse.urlencode({"api_key": self.cle, **params})
        if url not in self.cache:
            self.appels += 1
            self.cache[url] = lire_json(url)
            time.sleep(0.25)
        return self.cache[url]

    def equipe(self, imdb_id, tmdb_id):
        """{rôle: [{nom, autres_films}]}, ou None si le film est introuvable."""
        if not tmdb_id:
            r = self.get(f"find/{imdb_id}", external_source="imdb_id") or {}
            trouves = r.get("movie_results") or []
            if not trouves:
                return None
            tmdb_id = trouves[0]["id"]
        credits = self.get(f"movie/{tmdb_id}/credits", language="fr-FR")
        if not credits:
            return None
        out = {}
        for role, (_, poste) in ROLES.items():
            gens = [c for c in credits.get("crew", []) if c.get("job") == poste]
            for c in gens[:MAX_PAR_ROLE]:
                out.setdefault(role, []).append(
                    {"nom": self.nom_latin(c), "autres_films": self.autres_films(c["id"], poste, int(tmdb_id))})
        return out

    def nom_latin(self, c):
        """« 近藤龍人 » → son alias en alphabet latin, s'il en existe un."""
        if latin(c["name"]):
            return c["name"]
        alias = (self.get(f"person/{c['id']}") or {}).get("also_known_as", [])
        return next((a for a in alias if latin(a)), c["name"])

    def autres_films(self, personne_id, poste, sauf):
        r = self.get(f"person/{personne_id}/movie_credits", language="fr-FR") or {}
        films = {f["id"]: f for f in r.get("crew", [])
                 if f.get("job") == poste and f["id"] != sauf
                 and f.get("release_date") and f["release_date"] <= date.today().isoformat()}
        if any(not latin(f["title"]) for f in films.values()):
            en = self.get(f"person/{personne_id}/movie_credits", language="en-US") or {}
            titres = {f["id"]: f.get("title", "") for f in en.get("crew", [])}
            for i, f in films.items():
                if not latin(f["title"]):
                    films[i] = {**f, "title": titres.get(i, f["title"])}
        tri = sorted((f for f in films.values() if latin(f["title"])), key=lambda f: -f.get("vote_count", 0))
        return [f"{f['title']} ({f['release_date'][:4]})" for f in tri[:MAX_AUTRES_FILMS]]


# ── Wikipédia ───────────────────────────────────────────────────────────────
RX_PRIX = re.compile(r"distinction|r[ée]compense|nomination|s[ée]lection|palmar|^prix", re.I)
RX_TOURNAGE = re.compile(r"production|tournage|gen[èe]se|d[ée]veloppement|autour du film|anecdote", re.I)


def sections(wikitexte):
    """[(niveau, titre, corps propre à la section)]"""
    morceaux = re.split(r"^(={2,6})[ \t]*(.+?)[ \t]*\1[ \t]*$", wikitexte, flags=re.M)
    return [(len(morceaux[i]), morceaux[i + 1], morceaux[i + 2])
            for i in range(1, len(morceaux), 3)]


def rubrique(wikitexte, rx):
    """Sections dont le titre matche, AVEC leurs sous-sections : [(titre, corps)]."""
    out, niveau_ouvert = [], None
    for niveau, titre, corps in sections(wikitexte):
        if niveau_ouvert is not None and niveau <= niveau_ouvert:
            niveau_ouvert = None
        if niveau_ouvert is None and rx.search(titre):
            niveau_ouvert = niveau
        if niveau_ouvert is not None:
            out.append((nettoyer(titre), corps))
    return out


def _modele(m):
    """Un modèle SANS modèle imbriqué → le texte qu'il affiche (ou rien)."""
    nom, *brut = m.group(1).split("|")
    nom = nom.strip().lower()
    args, nommes = [], {}
    for a in (x.strip() for x in brut):
        cle = re.match(r"([a-zé_ 0-9-]{1,20}?)\s*=\s*(.*)", a, re.S)
        if cle:
            nommes[cle.group(1)] = cle.group(2)
        else:
            args.append(a)
    if re.fullmatch(r"(1er|1re|\d+e)", nom):
        return nom
    if nom.startswith("formatnum:"):
        return nom.split(":", 1)[1]
    if nom in ("...", "…"):
        return "[…]"
    if nom == "'":
        return "’"
    if nom in ("lien", "ill"):
        return nommes.get("texte") or (args[0] if args else nommes.get("fr") or nommes.get("trad", ""))
    if nom in ("citation étrangère", "citation bloc", "citation"):
        return args[-1] if args else nommes.get("1", "")
    if not args:
        return ""
    if nom == "incise":
        return f"— {args[0]} —"
    if nom in ("nobr", "nowrap", "lnobr", "center", "anglais") or nom.startswith("en "):
        return args[0]
    if nom in ("langue", "lang", "en", "es", "de", "it"):
        return args[-1]
    if nom.startswith("date") or nom in ("unité", "nombre", "tmp", "s-"):
        return ("" if nom == "s-" else " ").join(a for a in args if a)
    return ""


def nettoyer(texte):
    """Wikitexte → texte brut. Volontairement partiel : à juger à la relecture."""
    t = re.sub(r"<!--.*?-->|<ref[^>]*/>|<ref[^>]*>.*?</ref>", "", texte, flags=re.S)
    precedent = None
    while precedent != t:  # modèles imbriqués : de l'intérieur vers l'extérieur
        precedent = t
        t = re.sub(r"\{\{([^{}]*)\}\}", _modele, t)
    t = re.sub(r"\[\[(?:Fichier|File|Image):(?:[^\[\]]|\[\[[^\]]*\]\])*\]\]", "", t)
    t = re.sub(r"\[\[(?:[^\]|]*\|)?([^\]]*)\]\]", r"\1", t)
    t = re.sub(r"\[https?://\S+ ([^\]]*)\]|\[https?://\S+\]", r"\1", t)
    t = re.sub(r"'{2,}|<[^>]+>|\[\[|\]\]", "", t)
    t = t.replace("&nbsp;", " ").replace("\u00a0", " ")
    return re.sub(r"[ \t]+", " ", t).strip()


def lignes_prix(wikitexte):
    """Les puces et rangées de tableau des rubriques de prix."""
    out = []
    for titre, corps in rubrique(wikitexte, RX_PRIX):
        propre = nettoyer(corps)
        parents = {}  # profondeur de puce → intitulé (« Lumières 2027 »)
        puces = [l.strip() for l in propre.splitlines()]
        for n, ligne in enumerate(puces):
            if ligne.startswith("*"):
                niveau = len(ligne) - len(ligne.lstrip("*"))
                texte = ligne.lstrip("*: ").strip()
                parents = {k: v for k, v in parents.items() if k < niveau}
                suivante = puces[n + 1] if n + 1 < len(puces) else ""
                if len(suivante) - len(suivante.lstrip("*")) > niveau:
                    parents[niveau] = texte.rstrip(" :")
                    continue  # un parent n'est pas un prix : il préfixe ses enfants
                if texte and parents:
                    texte = " : ".join([*(parents[k] for k in sorted(parents)), texte])
            elif ligne.startswith("|") and not ligne.startswith(("|-", "|}", "|+")):
                cellules = [c.split("|")[-1].strip() for c in ligne.lstrip("|").split("||")]
                texte = " · ".join(c for c in cellules if c)
            else:
                continue
            if texte:
                out.append({"rubrique": titre, "texte": texte})
    return out


def texte_tournage(wikitexte):
    """Premiers paragraphes rédigés de la rubrique production, coupés à la phrase."""
    paragraphes = []
    for _, corps in rubrique(wikitexte, RX_TOURNAGE):
        propre = re.sub(r"^\{\|.*?^\|\}", "", nettoyer(corps), flags=re.S | re.M)
        paragraphes += [p.strip() for p in propre.splitlines()
                        if len(p.strip()) > 60 and p.strip()[0] not in "*#|!{}:;="]
    texte = " ".join(paragraphes)
    if len(texte) <= MAX_TOURNAGE:
        return texte or None
    coupe = texte[:MAX_TOURNAGE]
    fin = coupe.rfind(". ")
    return coupe[:fin + 1] if fin > 200 else coupe.rsplit(" ", 1)[0] + "…"


def contenus(query, titres):
    """{url demandée: wikitexte}, titres normalisés et redirections remontés."""
    pages = {p["title"]: p["revisions"][0]["slots"]["main"]["content"]
             for p in query["pages"] if "revisions" in p}
    vers = {r["from"]: r["to"] for r in query.get("normalized", []) + query.get("redirects", [])}
    out = {}
    for titre, url in titres.items():
        cible = titre
        for _ in range(3):  # normalisation puis redirection
            cible = vers.get(cible, cible)
        if cible in pages:
            out[url] = pages[cible]
    return out


def articles(urls):
    """{url: wikitexte} par paquets de 40 titres."""
    titres = {urllib.parse.unquote(u.rsplit("/wiki/", 1)[1]).replace("_", " "): u for u in urls}
    liste, out = list(titres), {}
    for i in range(0, len(liste), 40):
        r = lire_json("https://fr.wikipedia.org/w/api.php", {
            "action": "query", "prop": "revisions", "rvprop": "content", "rvslots": "main",
            "titles": "|".join(liste[i:i + 40]), "redirects": "1",
            "format": "json", "formatversion": "2"})
        if r is None:
            raise RuntimeError("Wikipédia ne répond pas. Relancer plus tard.")
        out.update(contenus(r["query"], titres))
        time.sleep(1)
    return out


def palmares(lignes, prix_film, prix_personnes):
    """Tout le palmarès, rangé et compté. La fiche en montrera 10, puis tout au clic.

    Une seule source à la fois, pour ne rien compter deux fois : Wikipédia si elle
    a des lignes, sinon Wikidata. « autres » = rubrique qui mêle prix et
    nominations : listée, mais dans aucun des deux totaux.
    """
    out = {"source": None, "recompenses": [], "nominations": [], "selections": [], "autres": []}
    if lignes:
        out["source"] = "Wikipédia"
        for l in lignes:
            r = l["rubrique"].casefold()
            prix, nom, sel = "compense" in r, "nomination" in r, "lection" in r
            cle = ("recompenses" if prix and not nom else "nominations" if nom and not prix and not sel
                   else "selections" if sel and not prix and not nom else "autres")
            out[cle].append(l["texte"])
    elif prix_film or prix_personnes:
        out["source"] = "Wikidata"
        # Un même prix est porté par plusieurs personnes : un seul par intitulé.
        tous = [(x["type"], x["nom"]) for x in prix_film + prix_personnes]
        gagnes = list(dict.fromkeys(n for t, n in tous if t == "Prix"))
        out["recompenses"] = gagnes
        out["nominations"] = [n for n in dict.fromkeys(n for t, n in tous if t != "Prix") if n not in gagnes]
    out["total_recompenses"] = len(out["recompenses"])
    out["total_nominations"] = len(out["nominations"])
    return out


# ── Garde-fous ──────────────────────────────────────────────────────────────
ANOMALIE = 3  # code de sortie (2 est pris par argparse)
RX_RESTE = re.compile(r"\[\[|\]\]|\{\{|\}\}|==|<\w|\b(rowspan|colspan|style|align)\s*=")

# Films témoins : articles vivants dont on sait ce qu'ils contiennent au moins.
# Un seuil non atteint dit que le CODE ne sait plus lire Wikipédia, même si
# aucun film à l'affiche n'a bougé. Seuils volontairement sous l'observé.
TEMOINS = {
    "https://fr.wikipedia.org/wiki/Hugo_Cabret": (5, 10),
    "https://fr.wikipedia.org/wiki/La_Marche_de_l%27Empereur": (15, 8),
    "https://fr.wikipedia.org/wiki/La_Gradiva": (10, 6),
}


def temoins(textes):
    alertes = []
    for url, (min_prix, min_nom) in TEMOINS.items():
        p = palmares(lignes_prix(textes.get(url, "")), [], [])
        if p["total_recompenses"] < min_prix or p["total_nominations"] < min_nom:
            alertes.append(f"Témoin {url} : {p['total_recompenses']} récompenses et "
                           f"{p['total_nominations']} nominations lues (attendu ≥ {min_prix} et ≥ {min_nom}).")
    return alertes


# Un mot avalé laisse une trace : espace avant un point, parenthèses vides…
RX_TROU = re.compile(r"\s[.,](?=\s|$)|\(\s*\)|«\s*»|\bde (est|a été)\b")


def illisible(ligne):
    """Reste de balise, intitulé sans suite, ou prix coupé de sa cérémonie."""
    return bool(RX_RESTE.search(ligne) or ligne.rstrip().endswith(":")
                or ligne.startswith(("|", "!", "*"))
                or re.fullmatch(r"(Meilleure?s?|Révélation) [^:·(\d]{0,40}", ligne))


def nb_prix(f):
    return sum(len(f["palmares"][k]) for k in ("recompenses", "nominations", "selections", "autres"))


def controler(nouvelle, ancienne, accepte=False):
    """(fiche à publier, alertes). Le repli se fait RUBRIQUE par rubrique."""
    f, alertes = dict(nouvelle), []
    pal = dict(f["palmares"])
    mauvaises = []
    for cle in ("recompenses", "nominations", "selections", "autres"):
        mauvaises += [l for l in pal[cle] if illisible(l)]
        pal[cle] = [l for l in pal[cle] if not illisible(l)]
    pal["total_recompenses"], pal["total_nominations"] = len(pal["recompenses"]), len(pal["nominations"])
    f["palmares"] = pal
    if mauvaises:
        alertes.append(f"{f['titre']} : {len(mauvaises)} ligne(s) de prix illisible(s), "
                       f"ex. « {mauvaises[0][:80]} »")
    if f["tournage"] and RX_RESTE.search(f["tournage"]):
        f["tournage"] = None
        alertes.append(f"{f['titre']} : balises restantes dans le texte de tournage.")
    # --accepter laisse passer un trou : la faute peut être dans l'article même.
    if f["tournage"] and not accepte and (trou := RX_TROU.search(f["tournage"])):
        extrait = f["tournage"][max(0, trou.start() - 40):trou.end() + 20]
        alertes.append(f"{f['titre']} : mot manquant dans le texte de tournage, « …{extrait}… »")
        f["tournage"] = None

    if not ancienne or "palmares" not in ancienne:
        return f, alertes  # premier passage : on retire l'illisible, rien à restaurer

    avant, apres = nb_prix(ancienne), nb_prix(f)
    # Passer de Wikipédia à Wikidata est une perte même si le compte tient.
    degrade = ancienne["palmares"]["source"] == "Wikipédia" and pal["source"] != "Wikipédia"
    if mauvaises and avant or avant and (apres < avant / 2 or degrade):
        alertes.append(f"{f['titre']} : palmarès {avant} → {apres} lignes, ancienne version gardée.")
        f["palmares"] = ancienne["palmares"]
    if ancienne.get("tournage") and not f["tournage"]:
        alertes.append(f"{f['titre']} : texte de tournage disparu, ancien gardé.")
        f["tournage"] = ancienne["tournage"]
    postes = lambda x: {p["role"] for p in x["equipe"]}
    autres = lambda x: any(p["autres_films"] for p in x["equipe"])
    perdus = postes(ancienne) - postes(f)
    if perdus or (autres(ancienne) and not autres(f)):
        quoi = ", ".join(sorted(perdus)) or "les autres films"
        alertes.append(f"{f['titre']} : équipe appauvrie ({quoi}), ancienne version gardée.")
        f["equipe"] = ancienne["equipe"]
    if f["tournage"] or f["palmares"]["source"] == "Wikipédia":
        f["wikipedia"] = f["wikipedia"] or ancienne.get("wikipedia")  # la source suit le contenu
    return f, alertes


# ── Assemblage ──────────────────────────────────────────────────────────────
def fiche(titre, imdb_id, wd, equipe_tmdb, wikitexte):
    equipe = []
    for role in ROLES:
        gens_wd = wd["equipe"].get(role, [])
        prix_de = {p["nom"].casefold(): p["prix"] for p in gens_wd}
        gens = (equipe_tmdb or {}).get(role)
        source = "TMDB"
        if not gens:
            gens, source = [{"nom": p["nom"], "autres_films": []} for p in gens_wd[:MAX_PAR_ROLE]], "Wikidata"
        for g in gens:
            equipe.append({"role": role, "nom": g["nom"], "autres_films": g["autres_films"],
                           "prix_passes": prix_passes(prix_de.get(g["nom"].casefold(), []), wd["qid"]),
                           "source": source})
    lignes = lignes_prix(wikitexte) if wikitexte else []
    return {
        "titre": titre, "imdbId": imdb_id, "equipe": equipe,
        "palmares": palmares(lignes, wd["prix_film"], wd["prix_pour_ce_film"]),
        "prix_film": wd["prix_film"], "prix_pour_ce_film": wd["prix_pour_ce_film"],
        "wikipedia_prix": lignes,
        "tournage": texte_tournage(wikitexte) if wikitexte else None,
        "wikipedia": wd["wikipedia"] if wikitexte else None,
    }


def rapport(fiches, avec_wikipedia, note_tmdb):
    n = len(fiches)
    c = lambda test: sum(bool(test(f)) for f in fiches)
    sans = lambda f: f["prix_film"] or f["prix_pour_ce_film"]
    lignes = ["# Essai fiches film", "", note_tmdb, "",
              f"## Couverture sur {n} films", "",
              "| Contenu | Sans Wikipédia | Avec Wikipédia |", "|---|---|---|"]
    avec = lambda v: v if avec_wikipedia else "non lancé"
    for role in ROLES:
        k = c(lambda f: any(p["role"] == role for p in f["equipe"]))
        lignes.append(f"| {role} | {k} | {avec(k)} |")
    lignes += [
        f"| Au moins un « autre film » d'un membre | {c(lambda f: any(p['autres_films'] for p in f['equipe']))} | {avec('idem')} |",
        f"| Prix ou nomination de ce film | {c(sans)} | {avec(c(lambda f: sans(f) or nb_prix(f)))} |",
        f"| Palmarès passé de l'équipe | {c(lambda f: any(p['prix_passes'] for p in f['equipe']))} | {avec('idem')} |",
        f"| Texte sur le tournage | 0 | {avec(c(lambda f: f['tournage']))} |", ""]
    for f in fiches:
        lignes += [f"## {f['titre']}", "", "**Équipe**"]
        for p in f["equipe"]:
            detail = []
            if p["autres_films"]:
                detail.append("aussi : " + ", ".join(p["autres_films"]))
            if p["prix_passes"]:
                detail.append("palmarès : " + " ; ".join(
                    f"{x['total']} {x['type']} sur {x['oeuvre']} ({', '.join(y['nom'] for y in x['top'])})"
                    for x in p["prix_passes"] if "top" in x))
            lignes.append(f"- {p['role']} : {p['nom']} [{p['source']}]" + (" — " + " · ".join(detail) if detail else ""))
        if not f["equipe"]:
            lignes.append("- rien trouvé")
        pal = f["palmares"]
        if pal["source"]:
            lignes += ["", f"**Total ({pal['source']}) : {pal['total_recompenses']} récompenses · "
                           f"{pal['total_nominations']} nominations**"]
        for cle, nom in (("recompenses", "Récompenses"), ("nominations", "Nominations"),
                         ("selections", "Sélections"), ("autres", "Prix et nominations")):
            if pal[cle]:
                lignes += ["", f"*{nom}*"] + [f"- {x}" for x in pal[cle]]
        lignes += ["", "**Palmarès brut (Wikidata)**"]
        lignes += [f"- {x['type']} : {x['nom']} {x['annee']}".rstrip() for x in f["prix_film"]]
        lignes += [f"- {x['type']} : {x['nom']} — {x['personne']}" for x in f["prix_pour_ce_film"]]
        if not sans(f):
            lignes.append("- rien trouvé")
        if f["tournage"]:
            lignes += ["", "**Tournage** (Wikipédia, CC BY-SA)", "", f["tournage"]]
        if f["wikipedia"]:
            lignes += ["", f"Source : {f['wikipedia']}"]
        lignes.append("")
    return "\n".join(lignes)


def main(argv=None):
    a = argparse.ArgumentParser(description="Essai d'enrichissement des fiches (aucune écriture en base).")
    a.add_argument("--wikipedia", action="store_true", help="ajoute prix et tournage depuis Wikipédia FR")
    a.add_argument("--film", help="un seul film (titre ou partie du titre)")
    a.add_argument("--limit", type=int, help="les N premiers films")
    a.add_argument("--accepter", action="append", default=[],
                   help='ne pas restaurer ce film (titre, répétable, ou "tout")')
    a.add_argument("--sortie", default=str(RACINE / "data" / "essai-fiches"))
    args = a.parse_args(argv)

    programme = json.loads((RACINE / "programme.json").read_text(encoding="utf-8"))
    films = {}
    for f in programme["films"]:
        if re.fullmatch(r"tt\d+", f.get("imdbId") or ""):
            films.setdefault(f["imdbId"], f["titre"])
    if args.film:
        films = {i: t for i, t in films.items() if args.film.casefold() in t.casefold()}
    if args.limit:
        films = dict(list(films.items())[:args.limit])
    if not films:
        sys.exit("Aucun film avec identifiant IMDb ne correspond.")

    debut = time.time()
    wd = wikidata(list(films))
    cle = cle_tmdb()
    tmdb = Tmdb(cle) if cle else None
    equipes = {i: tmdb.equipe(i, wd[i]["tmdb"]) for i in films} if tmdb else {}
    if not tmdb:
        note = "**TMDB non interrogé** (TMDB_API_KEY absente) : équipe issue de Wikidata, sans « autres films »."
    elif not any(equipes.values()):
        note = "**TMDB n'a rien renvoyé** (clé refusée ou réseau) : équipe issue de Wikidata."
    else:
        note = f"TMDB interrogé : {tmdb.appels} appels."
    urls = [w["wikipedia"] for w in wd.values() if w["wikipedia"]]
    textes = articles(urls + list(TEMOINS)) if args.wikipedia else {}
    fiches = [fiche(t, i, wd[i], equipes.get(i), textes.get(wd[i]["wikipedia"]))
              for i, t in films.items()]

    sortie = Path(args.sortie)
    sortie.mkdir(parents=True, exist_ok=True)
    chemin = sortie / "fiches.json"
    # Un JSON précédent illisible doit arrêter le passage, pas effacer le repli.
    anciennes = ({f["imdbId"]: f for f in json.loads(chemin.read_text(encoding="utf-8"))}
                 if chemin.exists() else {})
    alertes = temoins(textes) if args.wikipedia else []
    for n, f in enumerate(fiches):
        accepte = any(x == "tout" or x.casefold() in f["titre"].casefold() for x in args.accepter)
        fiches[n], a_dire = controler(f, None if accepte else anciennes.get(f["imdbId"]), accepte)
        alertes += a_dire
    # Les films hors de ce passage (--film, --limit, sortis de l'affiche) sont conservés.
    gardees = {**anciennes, **{f["imdbId"]: f for f in fiches}}
    chemin.write_text(json.dumps(list(gardees.values()), ensure_ascii=False, indent=1), encoding="utf-8")
    (sortie / "alertes.md").write_text(
        "".join(f"- {x}\n" for x in alertes), encoding="utf-8")
    md = rapport(fiches, args.wikipedia, note)
    (sortie / "rapport.md").write_text(md, encoding="utf-8")
    print(md.split("\n## " + fiches[0]["titre"])[0])
    print(f"Écrit dans {sortie} en {time.time() - debut:.0f} s.")
    if alertes:
        print(f"\n{len(alertes)} alerte(s) :\n" + "\n".join(f"- {x}" for x in alertes))
        return ANOMALIE
    return 0


if __name__ == "__main__":
    sys.exit(main())
