// Un écran d'évènements bien rempli (plusieurs films, un évènement passé, de quoi former une sélection),
// servi à la place des données communes pour les seuls parcours des évènements.
import { readFileSync } from 'node:fs';

const programme = JSON.parse(readFileSync(new URL('programme.json', import.meta.url), 'utf8'));

/** @param {string} type @param {string} titre @param {string} date @param {string[]} [films] */
const evenement = (type, titre, date, films = [titre]) => ({
  cle: `${type}|${titre.toLowerCase()}|${date.slice(0, 7)}`, type, forme: null, titre,
  description: 'Description.', date_debut: date, date_fin: date, precision: 'exact', affiche_url: 'assets/visual-fallback.webp',
  films: films.map(f => ({ titre: f, dates: [], affiche: null })),
  creneaux: [{ cinema: 'Le Comoedia', date, heure: '18:00', titre_film: films[0] }],
});

programme.evenements.push(
  evenement('festival', 'Festival d’hiver', '2026-12-31', ['Film des deux jours', 'Film jamais daté']),
  evenement('avant_premiere', 'Avant-première d’essai', '2026-12-31'),
  evenement('rencontre', 'Rencontre passée', '2026-12-10'),
  // Au moins quatre évènements à venir avec une image : en dessous, la sélection n'en montre qu'un.
  evenement('rencontre', 'Ciné-débat d’essai', '2026-12-31'),
  evenement('rencontre', 'Leçon de cinéma d’essai', '2026-12-31'),
);

export const EVENEMENTS_PAGES = { 'programme.json': JSON.stringify(programme) };
