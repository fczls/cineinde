// Jamais exécuté : lu par `npm run types`. Voir button_interdits.js.

// Permis
Skeleton();
Skeleton({ cartes: 1, label: 'a' });

// Interdits
// @ts-expect-error nombre écrit en texte
Skeleton({ cartes: '3' });
// @ts-expect-error réglage inconnu
Skeleton({ style: 'x' });
