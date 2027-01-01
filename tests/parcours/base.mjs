// Une fausse base Supabase, pour les seuls liens de réservation : le fichier de secours les retire.
// Elle remplace `window.supabase` dans le navigateur de test ; rien ne part sur Internet.
export const LIEN_COMOEDIA = 'https://comoedia.cotecine.fr/reserver/F1/';
export const LIEN_LUMIERE = 'https://www.ticketingcine.com/index.php?seance=2';

const film = (id, titre) => ({ id, titre, annee: 2026, realisateur: 'Nom Prénom', duree: 100, genres: ['Drama'], synopsis: 'Résumé.', poster: 'assets/visual-fallback.webp' });
const seance = (f, cinema, heure, resa_url) => ({ date: '2026-12-31', heure, version: 'VF', resa_url, films: f, cinemas: { name: cinema } });

const RESERVABLE = film(1, 'Film réservable'), DOUTEUX = film(2, 'Film aux liens refusés');
const SEANCES = [
  seance(RESERVABLE, 'Le Comoedia', '10:00', LIEN_COMOEDIA),     // passée à midi
  seance(RESERVABLE, 'Le Comoedia', '18:00', LIEN_COMOEDIA),
  seance(RESERVABLE, 'Lumière Terreaux', '19:00', LIEN_LUMIERE),
  seance(DOUTEUX, 'Le Comoedia', '20:00', 'http://comoedia.cotecine.fr/reserver/'),  // pas https
  seance(DOUTEUX, 'Le Comoedia', '21:00', 'https://cotecine.fr.exemple.com/'),       // autre hôte
  seance(DOUTEUX, 'Le Comoedia', '22:00', 'javascript:alert(1)'),
];

/** Le script à poser avant ceux de la page : toute requête répond, seule `seances` a des lignes. */
export const FAUSSE_BASE = `window.supabase = { createClient: () => ({ from: table => {
  const reponse = { data: table === 'seances' ? ${JSON.stringify(SEANCES)} : null, error: null };
  const requete = new Proxy({}, { get: (_, nom) => nom === 'then' ? ok => ok(reponse) : () => requete });
  return requete;
} }) };`;
