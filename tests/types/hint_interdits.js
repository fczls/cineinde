// Jamais exécuté : lu par `npm run types`. Voir button_interdits.js.

// Permis
Hint({ texte: 'a' });
Hint({ texte: 'a', note: 'b', icon: 'calendar' });

// Interdits
// @ts-expect-error texte oublié
Hint({ note: 'b' });
// @ts-expect-error emoji à la place d'une icône
Hint({ texte: 'a', icon: '🎟️' });
// @ts-expect-error un clic
Hint({ texte: 'a', onclick: 'go()' });
