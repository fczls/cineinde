"""Source Comoedia principale (interface du site) et identité d'un film."""
import importlib.util
import json
import sys
import unittest
from unittest import mock
from pathlib import Path

RACINE = Path(__file__).resolve().parent.parent
_spec = importlib.util.spec_from_file_location("scraper_site", RACINE / "scraper.py")
S = importlib.util.module_from_spec(_spec)
sys.modules["scraper_site"] = S
_spec.loader.exec_module(S)

SCHEDULE = {"10": {"2026-12-26": [
    {"startsAt": "2026-12-26T21:00:00", "tags": ["Localization.Version.Original"]},
    {"startsAt": "2026-12-26T15:50:00", "tags": ["Localization.Language.French"]},
]}, "99": {"2026-12-26": [{"startsAt": "2026-12-26T10:00:00", "tags": []}]}}
MOVIES = [{"id": "10", "title": "Je vois des immeubles tomber comme la foudre",
           "runtime": 6540, "directors": {"nodes": [
               {"person": {"firstName": "Clio", "lastName": "Barnard"}}]}}]


class TestSiteComoedia(unittest.TestCase):
    def test_film_dict(self):
        films = S.comoedia_films_from_api(SCHEDULE, MOVIES)
        self.assertEqual(len(films), 1)  # la séance sans fiche est ignorée
        f = films[0]
        self.assertEqual((f["titre"], f["realisateur"], f["duree"], f["annee"]),
                         ("Je vois des immeubles tomber comme la foudre",
                          "Clio Barnard", 109, None))
        self.assertEqual([(s["heure"], s["version"]) for s in f["seances"]],
                         [("15:50", "VF"), ("21:00", "VOSTFR")])


class TestMemeTitreEtRealisateur(unittest.TestCase):
    CAND = {"titre": "Mysterious Skin", "realisateur": "Gregg Araki"}

    def test_reprise_reconnue(self):
        self.assertTrue(S._meme_titre_et_realisateur(
            "MYSTERIOUS SKIN", "Gregg Araki", self.CAND))

    def test_homonyme_ou_realisateur_absent_refuses(self):
        self.assertFalse(S._meme_titre_et_realisateur(
            "Mysterious Skin", "Jean Boyer", self.CAND))
        self.assertFalse(S._meme_titre_et_realisateur("Mysterious Skin", "", self.CAND))


class TestRechercheTmdbParRealisateur(unittest.TestCase):
    REPONSES = {
        "search": {"results": [{"id": 1}, {"id": 2}]},
        "movie/1/": {"crew": [{"job": "Director", "name": "Orson Welles"}]},
        "movie/2/": {"crew": [{"job": "Director", "name": "Kai Stänicke"}]},
    }

    def cherche(self, realisateur):
        def faux(url, timeout=15):
            return json.dumps(next(v for k, v in self.REPONSES.items() if k in url))
        with mock.patch.object(S, "fetch", faux):
            return S._tmdb_search("Le Procès", None, realisateur)

    def test_le_bon_homonyme(self):
        self.assertEqual(self.cherche("Kai Stanicke")["id"], 2)

    def test_aucun_concordant_aucune_fiche(self):
        self.assertIsNone(self.cherche("Jean Boyer"))

    def test_sans_realisateur_premier_resultat(self):
        self.assertEqual(self.cherche(None)["id"], 1)

    def test_translitteration_et_ordre(self):
        self.assertTrue(S._realisateur_concorde("Andreï Zviaguintsev", ["Andrey Zvyagintsev"]))
        self.assertTrue(S._realisateur_concorde("Go Riju", ["Riju Go"]))
        self.assertFalse(S._realisateur_concorde("Jean Boyer", ["Jean Renoir"]))


class TestGroupesParFilm(unittest.TestCase):
    def test_homonymes_separes(self):
        films = [{"titre": "Le Procès", "realisateur": "Kai Stänicke"},
                 {"titre": "Le Procès", "realisateur": "Orson Welles"},
                 {"titre": "Le Procès", "realisateur": None}]
        self.assertEqual([len(g) for g in S.groupes_par_film(films)], [1, 1, 1])

    def test_copie_sans_realisateur_rattachee(self):
        films = [{"titre": "Tiger", "realisateur": None},
                 {"titre": "Tiger", "realisateur": "Anshul Chauhan"}]
        groupes = S.groupes_par_film(films)
        self.assertEqual(len(groupes), 1)
        self.assertEqual(groupes[0][0]["realisateur"], "Anshul Chauhan")


class TestRecoursTmdb(unittest.TestCase):
    def cherche(self, filmographie, annee=2027, durees=None):
        def faux(url, timeout=15):
            if "search/person" in url:
                return json.dumps({"results": [{"id": 7, "name": "Sho Miyake"}]})
            if "/movie/" in url:
                i = int(url.split("/movie/")[1].split("?")[0])
                return json.dumps({"runtime": (durees or {}).get(i, 89)})
            return json.dumps({"crew": filmographie})
        with mock.patch.object(S, "fetch", faux):
            return S._tmdb_par_realisateur("Sho Miyake", annee, 89)

    @staticmethod
    def film(i, date, job="Director"):
        return {"id": i, "release_date": date, "job": job}

    def test_seul_film_de_la_periode(self):
        films = [self.film(1, "2025-11-07"), self.film(2, "2022-12-16"),
                 self.film(3, "2026-01-01", job="Writer")]
        self.assertEqual(self.cherche(films)["id"], 1)

    def test_deux_candidats_on_ne_devine_pas(self):
        self.assertIsNone(self.cherche(
            [self.film(1, "2025-11-07"), self.film(2, "2026-05-01")]))

    def test_autre_duree_autre_film(self):
        self.assertIsNone(self.cherche([self.film(1, "2025-11-07")], durees={1: 78}))

    def test_la_duree_departage_deux_candidats(self):
        films = [self.film(1, "2025-11-07"), self.film(2, "2026-05-01")]
        self.assertEqual(self.cherche(films, durees={2: 25})["id"], 1)

    def test_indices_fournis_par_le_comoedia(self):
        movies = [dict(MOVIES[0], originalTitle="I See Buildings Fall Like Lightning",
                       release="2026-12-16T00:00:00.000Z")]
        f = S.comoedia_films_from_api(SCHEDULE, movies)[0]
        self.assertEqual((f["titreRecherche"], f["anneeSortie"], f["titreOriginal"]),
                         ("I See Buildings Fall Like Lightning", 2026, None))


class TestCorrespondanceManuelle(unittest.TestCase):
    def test_tmdb_id_lu_dans_le_tableur(self):
        films = S.applique_corrections([{"titre": "Un été en hiver", "cinema": "Le Comoedia"}])
        self.assertEqual(films[0]["tmdbId"], 1462735)

    def test_fiche_designee_sans_recherche(self):
        def faux(url, timeout=15):
            self.assertNotIn("search/", url)
            return json.dumps({"id": 5, "imdb_id": "tt1", "release_date": "2025-11-07",
                               "poster_path": "/a.jpg", "overview": "Résumé",
                               "genres": [{"name": "Drame"}], "cast": [], "results": []})
        film = {"titre": "Un été en hiver", "tmdbId": 5}
        with mock.patch.object(S, "fetch", faux):
            S._enrich_tmdb_first(film, "Un été en hiver")
        self.assertEqual((film["imdbId"], film["annee"], film["synopsis"], film["genres"]),
                         ("tt1", 2025, "Résumé", ["Drame"]))


class TestChampsACompleter(unittest.TestCase):
    ENTRY = {"poster": "p", "synopsis": "s", "imdbRating": 7.0, "genres": ["Drame"]}

    def test_seuls_les_vides_sont_remplis(self):
        ligne = {"imdb_id": "tt1", "poster": None, "synopsis": "déjà là",
                 "imdb_rating": None, "cast": None, "genres": []}
        self.assertEqual(S._champs_a_completer(ligne, self.ENTRY, "tt1"),
                         {"poster": "p", "imdb_rating": 7.0, "genres": ["Drame"]})

    def test_autre_film_rien(self):
        self.assertEqual(S._champs_a_completer(
            {"imdb_id": "tt1", "poster": None}, self.ENTRY, "tt2"), {})


if __name__ == "__main__":
    unittest.main()
