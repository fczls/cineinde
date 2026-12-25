"""Source Comoedia principale (interface du site) et identité d'un film."""
import importlib.util
import sys
import unittest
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


if __name__ == "__main__":
    unittest.main()
