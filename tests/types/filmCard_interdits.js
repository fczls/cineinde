// Jamais exécuté : lu par `npm run types`. Voir button_interdits.js.

// Permis
FilmCard({ titre: 't', onclick: 'x', seances: [{ cinema: 'c', horaires: [{ heure: '18:00', onclick: 'x' }] }] });

// Interdits
// @ts-expect-error sans séance
FilmCard({ titre: 't', onclick: 'x', seances: [] });
// @ts-expect-error rangée vide
FilmCard({ titre: 't', onclick: 'x', seances: [{ horaires: [] }] });
// @ts-expect-error fiche impossible à ouvrir
FilmCard({ titre: 't', seances: [{ horaires: [{ heure: '18:00', onclick: 'x' }] }] });
// @ts-expect-error horaire en pastille
FilmCard({ titre: 't', onclick: 'x', seances: [{ horaires: [{ heure: '18:00', variant: 'pastille' }] }] });
