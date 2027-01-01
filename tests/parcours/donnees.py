"""Données d'essai des tests de parcours. « Aujourd'hui » y est le jeudi 31 décembre 2026.

    python3 tests/parcours/donnees.py   → programme.json et fiches.json, à côté
"""
import json
from pathlib import Path

ICI = Path(__file__).parent
IMAGE = 'assets/visual-fallback.webp'


def film(titre, cinema, seances, imdb=None, genre='Drama'):
    return {'titre': titre, 'annee': 2026, 'realisateur': 'Nom Prénom', 'duree': 100, 'genres': [genre],
            'synopsis': 'Résumé.', 'imdbId': imdb, 'cinema': cinema, 'source': 'essai', 'poster': IMAGE,
            'seances': [{'date': d, 'heure': h, 'version': 'VF'} for d, h in seances]}


def evenement(titre, jour):
    return {'cle': f'rencontre|{titre.lower()}|{jour[:7]}', 'type': 'rencontre', 'forme': None, 'titre': titre,
            'description': 'Description.', 'date_debut': jour, 'date_fin': jour, 'precision': 'exact', 'affiche_url': None,
            'films': [{'titre': titre, 'dates': [], 'affiche': None}],
            'creneaux': [{'cinema': 'Le Comoedia', 'date': jour, 'heure': '18:00', 'titre_film': titre}]}


programme = {
    'generated_at': '2026-12-31T06:00:00',
    'films': [
        film('Film des deux jours', 'Le Comoedia', [('2026-12-31', '18:00'), ('2027-01-01', '20:00')], 'tt0000001'),
        film('Film du jour seulement', 'Lumière Terreaux', [('2026-12-31', '21:00')], genre='Comedy'),
        film('Film de demain seulement', 'Lumière Terreaux', [('2027-01-01', '16:00')]),
    ],
    'evenements': [evenement('Rencontre de décembre', '2026-12-31'), evenement('Rencontre de janvier', '2027-01-15')],
}
fiches = [{'titre': 'Film des deux jours', 'imdbId': 'tt0000001',
           'equipe': [{'role': 'Réalisation', 'nom': 'Nom Prénom', 'autres_films': [], 'prix_passes': [], 'source': 'TMDB'}],
           'palmares': {'source': None, 'recompenses': [], 'nominations': [], 'selections': [], 'autres': [],
                        'total_recompenses': 0, 'total_nominations': 0},
           'prix_film': [], 'prix_pour_ce_film': [], 'wikipedia_prix': [], 'tournage': 'Tourné à Lyon.', 'wikipedia': None}]

for nom, contenu in (('programme.json', programme), ('fiches.json', fiches)):
    (ICI / nom).write_text(json.dumps(contenu, ensure_ascii=False, indent=1) + '\n', encoding='utf-8')
