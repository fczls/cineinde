// Jamais exécuté : lu par `npm run types`. Voir button_interdits.js.

// Permis
ListRow({ titre: 't', horaires: ['18:00'], onclick: 'x' });

// Interdits
// @ts-expect-error aucune heure
ListRow({ titre: 't', horaires: [], onclick: 'x' });
// @ts-expect-error ligne sans action
ListRow({ titre: 't', horaires: ['18:00'] });
