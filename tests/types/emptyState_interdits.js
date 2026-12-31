// Jamais exécuté : lu par `npm run types`. Voir button_interdits.js.

// Permis
EmptyState({ titre: 'a' });
EmptyState({ titre: 't', message: 'a', icon: 'calendar', action: { label: 'b', onclick: 'go()' } });

// Interdits
// @ts-expect-error titre oublié
EmptyState({ message: 'a' });
// @ts-expect-error emoji à la place d'une icône
EmptyState({ titre: 't', icon: '🎬' });
// @ts-expect-error bouton écrit à la main
EmptyState({ titre: 't', action: '<button>b</button>' });
// @ts-expect-error variante retirée
EmptyState({ titre: 't', variant: 'ligne' });
