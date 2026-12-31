// Jamais exécuté : lu par `npm run types`. Voir button_interdits.js.
const a = { label: 'a', onclick: 'x' };

// Permis
SegmentedControl({ label: 'g', choisi: 0, segments: [a, a] });
SegmentedControl({ label: 'g', choisi: 1, compact: true, segments: [{ ...a, icon: 'reel' }, { ...a, icon: 'sparkles' }] });

// Interdits
// @ts-expect-error un seul choix
SegmentedControl({ label: 'g', choisi: 0, segments: [{ label: 'a', onclick: 'x' }] });
// @ts-expect-error aucun choix actif
SegmentedControl({ label: 'g', segments: [{ label: 'a', onclick: 'x' }, { label: 'b', onclick: 'x' }] });
// @ts-expect-error sans nom de groupe
SegmentedControl({ choisi: 0, segments: [{ label: 'a', onclick: 'x' }, { label: 'b', onclick: 'x' }] });
// @ts-expect-error choix sans action
SegmentedControl({ label: 'g', choisi: 0, segments: [{ label: 'a' }, { label: 'b' }] });
// @ts-expect-error compact sans icône
SegmentedControl({ label: 'g', choisi: 0, compact: true, segments: [{ label: 'a', onclick: 'x' }, { label: 'b', onclick: 'x' }] });
