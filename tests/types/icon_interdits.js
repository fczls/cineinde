// Jamais exécuté : lu par `npm run types`. Voir button_interdits.js.

// Permis
Icon({ name: 'close' });
Icon({ name: 'festival', size: 'lg', label: 'Festival' });

// Interdits
// @ts-expect-error nom inconnu
Icon({ name: 'licorne' });
// @ts-expect-error taille inconnue
Icon({ name: 'close', size: 'xl' });
// @ts-expect-error couleur choisie à la main
Icon({ name: 'close', color: 'red' });
// @ts-expect-error trait choisi à la main
Icon({ name: 'close', strokeWidth: 3 });
// @ts-expect-error class à la main
Icon({ name: 'close', class: 'x' });
// @ts-expect-error nom oublié
Icon({ size: 'sm' });
