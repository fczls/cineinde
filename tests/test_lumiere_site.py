"""
Site des Cinémas Lumière, refonte de décembre 2026 : grille du calendrier
général (thead/tbody, scope=rowgroup|row, span.group/screening) et fiche film
(<li><strong>Libellé :</strong> valeur</li>), pages /evenement et /rendez-vous
(un <section> par événement). HTML réduit à l'essentiel.
"""
import importlib.util
import sys
import unittest
from datetime import date
from pathlib import Path
from unittest import mock

RACINE = Path(__file__).resolve().parent.parent
_spec = importlib.util.spec_from_file_location("scraper_site", RACINE / "scraper.py")
S = importlib.util.module_from_spec(_spec)
sys.modules["scraper_site"] = S
_spec.loader.exec_module(S)

TIP = '<span class="pointer-events-none absolute"><span class="sr-only">(</span>{v}<span class="sr-only">)</span></span>'

CALENDRIER = f"""
<table class="w-full">
  <thead><tr><td></td>
    <th scope="col"><time datetime="2026-12-07">lun. 07/12</time></th>
    <th scope="col"><time datetime="2026-12-08">mar. 08/12</time></th>
  </tr></thead>
  <tbody>
    <tr><th scope="rowgroup"><span>Lumière</span><svg></svg><span class="sr-only">Terreaux</span></th>
        <td class="striped-background"></td><td></td></tr>
    <tr><th scope="row"><a href="https://www.cinemas-lumiere.com/film/la-bola-negra">La bola negra</a></th>
      <td>
        <span class="group/screening relative inline-block">
          <a href="https://cinema-lumiere-terreaux-vad.cotecine.fr/reserver/r/265433/">
            <time datetime="2026-12-07 20:30:00">20h30</time></a>
          {TIP.format(v="VOST")}
        </span>
        <span aria-hidden="true">-</span>
        <span class="group/screening relative inline-block">
          <a href="https://cinema-lumiere-terreaux-vad.cotecine.fr/reserver/r/266317/">
            <time datetime="2026-12-07 20:40:00">20h40</time></a>
          {TIP.format(v="VF")}
        </span>
      </td>
      <td></td>
    </tr>
  </tbody>
  <tbody>
    <tr><th scope="rowgroup"><span>Lumière</span><svg></svg><span class="sr-only">Fourmi</span></th>
        <td></td><td></td></tr>
    <tr><th scope="row"><a href="https://www.cinemas-lumiere.com/film/le-grinch">Le Grinch</a></th>
      <td></td>
      <td>
        <span class="group/screening relative inline-block text-faded">
          <time datetime="2026-12-08 10:15:00" class="">10h15</time>
          {TIP.format(v="VF")}
        </span>
      </td>
    </tr>
  </tbody>
</table>
"""

FICHE = """
<main><article>
  <img src="https://www.cinemas-lumiere.com/storage/la-bola-negra-affiche.jpg" alt="Affiche du film « La bola negra »">
  <ul>
    <li><strong>Date de sortie :</strong> 01/01/2026</li>
    <li><strong>Durée :</strong> 02h35</li>
    <li><strong>De :</strong> Javier Calvo &amp; Javier Ambrossi</li>
    <li><strong>Avec :</strong> P. Cruz, M. Bernardeau</li>
  </ul>
  <div>
    <h1>La bola negra</h1>
    <div><p>de Javier Calvo &amp; Javier Ambrossi</p><p>Espagne, France | VOSTF | 2025 | 2h35</p></div>
    <h2>Résumé</h2>
    <div><div class="rich-text"><p>Espagne 1932, 1937, 2017. Trois hommes.</p></div></div>
  </div>
</article></main>
"""


class TestLumiereCalendrier(unittest.TestCase):

    def setUp(self):
        with mock.patch.object(S, "fetch", return_value=CALENDRIER), \
             mock.patch.object(S, "_lumiere_fetch_film_detail", return_value={}):
            self.films = S.scrape_lumiere(date(2026, 12, 2))

    def test_un_film_par_ligne_avec_sa_salle(self):
        self.assertEqual([(f["titre"], f["cinema"], f["slug"]) for f in self.films], [
            ("La bola negra", "Lumière Terreaux", "la-bola-negra"),
            ("Le Grinch", "Lumière Fourmi", "le-grinch"),
        ])

    def test_chaque_seance_a_son_propre_lien_et_sa_version(self):
        self.assertEqual(self.films[0]["seances"], [
            {"date": "2026-12-07", "heure": "20:30", "version": "VOSTFR",
             "resa_url": "https://cinema-lumiere-terreaux-vad.cotecine.fr/reserver/r/265433/"},
            {"date": "2026-12-07", "heure": "20:40", "version": "VF",
             "resa_url": "https://cinema-lumiere-terreaux-vad.cotecine.fr/reserver/r/266317/"},
        ])

    def test_seance_passee_gardee_sans_lien(self):
        self.assertEqual(self.films[1]["seances"],
                         [{"date": "2026-12-08", "heure": "10:15", "version": "VF"}])

    def test_url_sans_extension_html(self):
        with mock.patch.object(S, "fetch", return_value="") as f:
            S.scrape_lumiere(date(2026, 12, 2))
        f.assert_called_once_with("https://www.cinemas-lumiere.com/calendrier-general?week=2026-12-02")


class TestLumiereFiche(unittest.TestCase):

    def test_champs_d_enrichissement(self):
        self.assertEqual(S.parse_lumiere_film_detail(FICHE), {
            "poster": "https://www.cinemas-lumiere.com/storage/la-bola-negra-affiche.jpg",
            "duree": 155,
            "realisateur": "Javier Calvo & Javier Ambrossi",
            "cast": "P. Cruz, M. Bernardeau",
            "annee": 2025,  # ligne « Pays | … | année », pas la date de sortie 01/01
            "synopsis": "Espagne 1932, 1937, 2017. Trois hommes.",
        })


RDV = """<body><main>
<section class="max-w-content mx-auto">
  <img src="https://www.cinemas-lumiere.com/storage/ccp/posters/ed-wood.jpg" alt="Ed Wood">
  <div class="wysiwyg"><div>
    <div><span><strong>MIDNIGHT MOVIE</strong></span><strong> - Samedi 19 décembre à 20h au Lumière Terreaux</strong><br>
      <span><i>Séance animée par Hiba Ziane avec un quiz et des goodies à gagner.</i></span></div>
    <p><a href="/film/ed-wood"><i><strong>Ed Wood</strong></i></a><strong> de Tim Burton</strong><br>États-Unis | 1995 | 2h06 | VOSTF</p>
    <p><a href="https://cinema-lumiere-terreaux-vad.cotecine.fr/reserver/r/266030/"><strong>Réservez</strong></a></p>
  </div></div>
</section>
</main>"""

EVENEMENTS = """<body><main>
<h2><span><strong>FILMS CLASSIQUES</strong></span></h2>
<section class="max-w-content mx-auto">
  <img src="https://www.cinemas-lumiere.com/storage/babette.jpg" alt="Le Festin de Babette">
  <div class="wysiwyg"><div>
    <div><span><strong>LE MUSÉE FAIT SON CINÉMA</strong></span><strong><br>Un samedi par mois à 10h30 au Lumière Terreaux</strong><br>
      <span><i>En partenariat avec le Musée des Beaux-Arts</i></span></div>
    <p>Le Musée des Beaux-Arts et les Cinémas Lumière vous invitent à découvrir ou redécouvrir des films sur grand écran.</p>
    <ul><li><span><i><strong>Le Festin de Babette</strong></i></span> de Gabriel Axel</li>
        <li><span><i><strong>In the Mood for Love</strong></i></span> de Wong Kar-Wai</li></ul>
    <p><a href="/evenement-le-musee-fait-son-cinema"><strong>&gt; En savoir plus sur l'événement</strong></a></p>
  </div></div>
</section>
</main>"""


class TestLumiereEvenements(unittest.TestCase):

    def _scrape(self, pages):
        def faux_fetch(url, timeout=15):
            if url in pages:
                return pages[url]
            raise RuntimeError(f"HTTP 404 en fetchant {url}")
        with mock.patch.object(S, "fetch", side_effect=faux_fetch), \
             mock.patch.object(S.time, "sleep"):
            return S.scrape_lumiere_events(date(2026, 12, 7))

    def test_un_bloc_section_par_evenement(self):
        (ev,) = self._scrape({S.URL_LUMIERE_RDV: RDV})
        self.assertEqual((ev["titre"], ev["date_debut"], ev["source_url"]),
                         ("Ed Wood", "2026-12-19", "https://www.cinemas-lumiere.com/rendez-vous"))
        self.assertEqual(ev["films"], [{"titre": "Ed Wood", "dates": []}])
        (c,) = ev["creneaux"]
        self.assertEqual((c["cinema"], c["heure"], c["resa_url"]),
                         ("Lumière Terreaux", "20:00",
                          "https://cinema-lumiere-terreaux-vad.cotecine.fr/reserver/r/266030/"))
        self.assertIn("Hiba Ziane", c["invite"])

    def test_rendez_vous_nomme_par_son_prefixe_et_lien_mort_ecarte(self):
        (ev,) = self._scrape({S.URL_LUMIERE_EVENTS: EVENEMENTS})
        self.assertEqual(ev["titre"], "Le musée fait son cinéma")
        self.assertEqual([f["titre"] for f in ev["films"]],
                         ["Le Festin de Babette", "In the Mood for Love"])
        # /evenement-le-musee-fait-son-cinema répond 404 : retour à la page liste.
        self.assertEqual(ev["source_url"], "https://www.cinemas-lumiere.com/evenement")


if __name__ == "__main__":
    unittest.main()
