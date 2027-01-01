// Une fiche bien remplie (évènement, prix, long palmarès), servie à la place des données communes
// pour les seuls parcours de la fiche.
import { readFileSync } from 'node:fs';

const lire = nom => JSON.parse(readFileSync(new URL(nom, import.meta.url), 'utf8'));
const programme = lire('programme.json'), fiches = lire('fiches.json');
const TITRE = 'Film des deux jours';

programme.evenements.push({
  cle: 'rencontre|film des deux jours|2026-12', type: 'rencontre', forme: null, titre: TITRE,
  description: 'Séance en présence de l’équipe.', date_debut: '2026-12-31', date_fin: '2026-12-31', precision: 'exact', affiche_url: null,
  films: [{ titre: TITRE, dates: [], affiche: null }],
  creneaux: [{ cinema: 'Le Comoedia', date: '2026-12-31', heure: '18:00', titre_film: TITRE }],
});

programme.films.find(f => f.titre === TITRE).trailer = 'https://www.youtube.com/watch?v=essai';

const fiche = fiches[0];
fiche.equipe[0].autres_films = ['Ancien film'];
fiche.equipe[0].prix_passes = [{ oeuvre: 'Ancien film', type: 'recompenses', total: 2,
  top: [{ nom: 'meilleur film', annee: 2018 }, { nom: 'meilleur son', annee: 2019 }] }];
fiche.palmares = { ...fiche.palmares, source: 'Wikidata', total_recompenses: 12,
  recompenses: Array.from({ length: 12 }, (_, i) => `Festival : Catégorie ${i + 1}`) };

export const FICHE_PAGES = { 'programme.json': JSON.stringify(programme), 'fiches.json': JSON.stringify(fiches) };
