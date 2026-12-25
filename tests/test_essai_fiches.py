"""Essai d'enrichissement des fiches : parsing Wikipédia et assemblage (sans réseau)."""
import importlib.util
import unittest
from pathlib import Path
from unittest import mock

RACINE = Path(__file__).resolve().parent.parent
_spec = importlib.util.spec_from_file_location("essai_fiches", RACINE / "scripts" / "essai_fiches.py")
E = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(E)

ARTICLE = """Intro.
== Fiche technique ==
* Musique : [[Untel]]
== Production ==
=== Tournage ===
Le film a été tourné {{date-|12 août 2025}} à [[Legnica|la ville de Legnica]], en trente-huit jours<ref>note</ref>.
[[Fichier:x.jpg|vignette|Une [[légende]] assez longue pour passer le filtre de longueur des paragraphes.]]
== Accueil ==
Un paragraphe de critique qui ne doit surtout pas finir dans la rubrique tournage du film.
== Distinctions ==
=== Récompenses ===
* {{79e}} [[Festival de Cannes 2026|Festival de Cannes]] : ''Prix de la mise en scène''
=== Nominations ===
{| class="wikitable"
|-
| 2027 || [[Golden Globes|Golden Globe]] || {{lien|Meilleur film|en}}
|}
== Notes ==
* ne pas reprendre
"""


class TestWikipedia(unittest.TestCase):
    def test_prix_puces_et_tableaux_par_sous_rubrique(self):
        self.assertEqual(E.lignes_prix(ARTICLE), [
            {"rubrique": "Récompenses", "texte": "79e Festival de Cannes : Prix de la mise en scène"},
            {"rubrique": "Nominations", "texte": "2027 · Golden Globe · Meilleur film"},
        ])

    def test_puces_imbriquees_gardent_leur_ceremonie(self):
        texte = "== Nominations ==\n* Lumières 2027 :\n** Meilleur film\n** Meilleure musique\n* Prix X\n"
        self.assertEqual([l["texte"] for l in E.lignes_prix(texte)], [
            "Lumières 2027 : Meilleur film", "Lumières 2027 : Meilleure musique", "Prix X"])

    def test_tournage_sans_wikitexte_ni_sections_voisines(self):
        self.assertEqual(
            E.texte_tournage(ARTICLE),
            "Le film a été tourné 12 août 2025 à la ville de Legnica, en trente-huit jours.")

    def test_article_sans_rubrique(self):
        self.assertEqual(E.lignes_prix("== Synopsis ==\nRien."), [])
        self.assertIsNone(E.texte_tournage("== Synopsis ==\nRien."))


class TestRedirections(unittest.TestCase):
    def test_contenu_rattache_a_l_url_demandee(self):
        q = {"redirects": [{"from": "Ancien titre", "to": "Titre"}],
             "pages": [{"title": "Titre", "revisions": [{"slots": {"main": {"content": "x"}}}]}]}
        self.assertEqual(E.contenus(q, {"Ancien titre": "url"}), {"url": "x"})


class TestPalmares(unittest.TestCase):
    def test_totaux_sans_compter_selections_ni_rubriques_mixtes(self):
        l = [{"rubrique": r, "texte": r} for r in
             ("Récompenses", "Nominations", "Sélections", "Nominations et sélections", "Distinctions")]
        p = E.palmares(l, [], [])
        self.assertEqual((p["total_recompenses"], p["total_nominations"]), (1, 1))
        self.assertEqual((len(p["selections"]), len(p["autres"])), (1, 2))

    def test_repli_wikidata_un_prix_par_intitule(self):
        w = [{"type": "Prix", "nom": "Oscar son"}, {"type": "Prix", "nom": "Oscar son"},
             {"type": "Nomination", "nom": "Oscar son"}, {"type": "Nomination", "nom": "Oscar film"}]
        p = E.palmares([], [], w)
        self.assertEqual((p["source"], p["total_recompenses"], p["total_nominations"]), ("Wikidata", 1, 1))


def fiche(prix=(), tournage=None, equipe=()):
    lignes = [{"rubrique": "Récompenses", "texte": t} for t in prix]
    return {"titre": "T", "imdbId": "tt1", "tournage": tournage, "wikipedia": None,
            "equipe": list(equipe), "palmares": E.palmares(lignes, [], [])}


class TestGardeFous(unittest.TestCase):
    PRIX = ["César 2027 : Meilleur film", "César 2027 : Meilleur son", "Prix Louis-Delluc"]
    REAL = {"role": "Réalisation", "nom": "A", "autres_films": ["X (2000)"], "prix_passes": []}

    def test_lignes_illisibles(self):
        for l in ("Meilleur acteur", "Lumières 2027 :", "[[Cannes", '| style="x" | Prix'):
            self.assertTrue(E.illisible(l), l)
        for l in ("César 2027 : Meilleur film", "2027 · Golden Globe · Meilleur film", "Prix du jury"):
            self.assertFalse(E.illisible(l), l)

    def test_chute_du_palmares_restaure_et_alerte(self):
        f, a = E.controler(fiche(self.PRIX[:1]), fiche(self.PRIX))
        self.assertEqual(f["palmares"]["total_recompenses"], 3)
        self.assertEqual(len(a), 1)

    def test_bascule_de_wikipedia_vers_wikidata_restauree(self):
        nouvelle = fiche()
        nouvelle["palmares"] = E.palmares([], [{"type": "Prix", "nom": n} for n in self.PRIX], [])
        f, a = E.controler(nouvelle, fiche(self.PRIX))
        self.assertEqual((f["palmares"]["source"], len(a)), ("Wikipédia", 1))

    def test_ajout_de_prix_passe_sans_alerte(self):
        f, a = E.controler(fiche(self.PRIX), fiche(self.PRIX[:1]))
        self.assertEqual((f["palmares"]["total_recompenses"], a), (3, []))

    def test_illisible_au_premier_passage_retire(self):
        f, a = E.controler(fiche(["Meilleur film", self.PRIX[0]]), None)
        self.assertEqual(f["palmares"]["recompenses"], [self.PRIX[0]])
        self.assertEqual(len(a), 1)

    def test_tournage_et_equipe_restaures(self):
        f, a = E.controler(fiche(), fiche(tournage="Tourné à Rome.", equipe=[self.REAL]))
        self.assertEqual((f["tournage"], f["equipe"]), ("Tourné à Rome.", [self.REAL]))
        self.assertEqual(len(a), 2)

    def test_temoin_sous_le_seuil(self):
        self.assertEqual(len(E.temoins({})), len(E.TEMOINS))


class TestEquipe(unittest.TestCase):
    def test_prix_du_film_courant_exclus_des_prix_passes(self):
        prix = [{"nom": "Oscar", "annee": "2012", "oeuvre": "Ce film", "oeuvre_qid": "Q1"},
                {"nom": "Oscar", "annee": "2005", "oeuvre": "Aviator", "oeuvre_qid": "Q2"}]
        self.assertEqual(E.prix_passes(prix, "Q1"), [{"nom": "Oscar", "annee": "2005", "oeuvre": "Aviator"}])

    def test_decorations_exclues(self):
        prix = [{"nom": "officier de la Légion d'honneur", "annee": "2020", "oeuvre": None, "oeuvre_qid": None}]
        self.assertEqual(E.prix_passes(prix, "Q1"), [])

    def test_tmdb_prioritaire_wikidata_en_secours(self):
        wd = {"qid": "Q1", "wikipedia": None, "prix_film": [], "prix_pour_ce_film": [],
              "equipe": {"Réalisation": [{"nom": "A", "prix": []}], "Image": [{"nom": "B", "prix": []}]}}
        f = E.fiche("T", "tt1", wd, {"Réalisation": [{"nom": "A", "autres_films": ["X (2000)"]}]}, None)
        self.assertEqual([(p["role"], p["source"]) for p in f["equipe"]],
                         [("Réalisation", "TMDB"), ("Image", "Wikidata")])

    def test_tmdb_retient_les_autres_films_du_meme_poste(self):
        reponses = {
            "movie/7/credits": {"crew": [{"id": 1, "name": "A", "job": "Editor"}]},
            "person/1/movie_credits": {"crew": [
                {"id": 7, "job": "Editor", "title": "Ce film", "release_date": "2026-01-01", "vote_count": 99},
                {"id": 8, "job": "Editor", "title": "Peu vu", "release_date": "2001-01-01", "vote_count": 1},
                {"id": 9, "job": "Editor", "title": "Connu", "release_date": "2010-01-01", "vote_count": 50},
                {"id": 10, "job": "Producer", "title": "Produit", "release_date": "2011-01-01", "vote_count": 500},
            ]},
        }
        t = E.Tmdb("cle")
        with mock.patch.object(t, "get", side_effect=lambda chemin, **k: reponses[chemin]):
            self.assertEqual(t.equipe("tt1", "7")["Montage"][0]["autres_films"],
                             ["Connu (2010)", "Peu vu (2001)"])


if __name__ == "__main__":
    unittest.main()
