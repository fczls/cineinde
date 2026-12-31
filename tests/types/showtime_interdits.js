// Jamais exécuté : lu par `npm run types`. Voir button_interdits.js.

// Permis
Showtime({ heure: '18:00', href: '/x' });
Showtime({ heure: '18:00', onclick: 'go()', passee: true });
Showtime({ variant: 'pastille', heure: '18:00', version: 'VF' });
Showtime({ variant: 'pastille', heure: '18:00', passee: true });

// Interdits
// @ts-expect-error horaire oublié
Showtime({ href: '/x' });
// @ts-expect-error variante inconnue
Showtime({ variant: 'liste', heure: '18:00', href: '/x' });
// @ts-expect-error séance passée réservable
Showtime({ heure: '18:00', href: '/x', passee: true });
// @ts-expect-error pastille passée réservable
Showtime({ variant: 'pastille', heure: '18:00', href: '/x', passee: true });
// @ts-expect-error carte sans adresse ni action
Showtime({ heure: '18:00' });
// @ts-expect-error pastille avec action
Showtime({ variant: 'pastille', heure: '18:00', onclick: 'go()' });
// @ts-expect-error class à la main
Showtime({ heure: '18:00', href: '/x', class: 'x' });
