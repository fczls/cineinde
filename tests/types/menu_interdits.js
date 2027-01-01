// Jamais exécuté : lu par `npm run types`. Voir button_interdits.js.

// Permis
Menu({ id: 'm', bouton: { label: 'a' }, elements: [{ label: 'b', onclick: 'go()' }], choisi: 0 });
Menu({ id: 'm', bouton: { label: 'a', icon: 'menu', iconOnly: true }, elements: [{ label: 'b', onclick: 'go()' }] });
Menu({ id: 'm', bouton: { label: 'a', icon: 'filter', compact: true, suffixIcon: 'chevron-down' }, elements: [{ label: 'b', onclick: 'go()' }] });

// Interdits
// @ts-expect-error compact sans icône
Menu({ id: 'm', bouton: { label: 'a', compact: true }, elements: [{ label: 'b', onclick: 'go()' }] });
// @ts-expect-error compact et icône seule
Menu({ id: 'm', bouton: { label: 'a', icon: 'menu', compact: true, iconOnly: true }, elements: [{ label: 'b', onclick: 'go()' }] });
// @ts-expect-error icône seule avec un second picto
Menu({ id: 'm', bouton: { label: 'a', icon: 'menu', iconOnly: true, suffixIcon: 'chevron-down' }, elements: [{ label: 'b', onclick: 'go()' }] });
// @ts-expect-error sans bouton
Menu({ id: 'm', elements: [{ label: 'b', onclick: 'go()' }] });
// @ts-expect-error aucun élément
Menu({ id: 'm', bouton: { label: 'a' }, elements: [] });
// @ts-expect-error élément sans action
Menu({ id: 'm', bouton: { label: 'a' }, elements: [{ label: 'b' }] });
// @ts-expect-error deux choix
Menu({ id: 'm', bouton: { label: 'a' }, elements: [{ label: 'b', onclick: 'x' }], choisi: [0, 1] });
// @ts-expect-error bouton écrit à la main
Menu({ id: 'm', bouton: '<button>a</button>', elements: [{ label: 'b', onclick: 'x' }] });
