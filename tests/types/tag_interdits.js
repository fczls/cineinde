// Jamais exécuté : lu par `npm run types`. Voir button_interdits.js.

// Permis
Tag({ label: 'Festival' });
Tag({ label: 'Comoedia', variant: 'plein' });

// Interdits
// @ts-expect-error variante inconnue
Tag({ label: 'a', variant: 'or' });
// @ts-expect-error texte oublié
Tag({ variant: 'gris' });
// @ts-expect-error une étiquette ne se clique pas
Tag({ label: 'a', onclick: 'go()' });
// @ts-expect-error pas d'adresse
Tag({ label: 'a', href: '/x' });
// @ts-expect-error couleur à la main
Tag({ label: 'a', color: 'red' });
// @ts-expect-error class à la main
Tag({ label: 'a', class: 'x' });
