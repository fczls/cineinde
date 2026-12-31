// Jamais exécuté : lu par `npm run types`. Voir button_interdits.js.

// Permis
InfoField({ label: 'a', valeur: 'b' });
InfoField({ variant: 'personne', label: 'a', valeur: 'b', films: ['c'], prix: { resume: 'd', oeuvres: [{ oeuvre: 'e', total: 2, type: 'nomination', lignes: ['f'] }] } });
InfoField({ variant: 'prix', lignes: [{ categorie: 'a', resultat: 'b', gagne: true }] });

// Interdits
// @ts-expect-error valeur oubliée
InfoField({ label: 'a' });
// @ts-expect-error des films sur un champ
InfoField({ label: 'a', valeur: 'b', films: ['c'] });
// @ts-expect-error une valeur sur une liste de prix
InfoField({ variant: 'prix', lignes: [], valeur: 'b' });
// @ts-expect-error liste de prix sans lignes
InfoField({ variant: 'prix', label: 'a' });
// @ts-expect-error variante inconnue
InfoField({ variant: 'ligne', label: 'a', valeur: 'b' });
