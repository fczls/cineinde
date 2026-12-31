// Jamais exécuté : lu par `npm run types`. Voir button_interdits.js.
const f = { label: 'a', onclick: 'x' };
const base = { id: 's', label: 'g', valeur: 'v' };

// Permis
Stepper({ ...base, precedent: { ...f, cache: true }, suivant: f, elements: [f], choisi: 0, attenue: true });

// Interdits
// @ts-expect-error flèche manquante
Stepper({ id: 's', label: 'g', valeur: 'v', precedent: { label: 'a', onclick: 'x' }, elements: [{ label: 'a', onclick: 'x' }] });
// @ts-expect-error liste vide
Stepper({ id: 's', label: 'g', valeur: 'v', precedent: { label: 'a', onclick: 'x' }, suivant: { label: 'b', onclick: 'x' }, elements: [] });
// @ts-expect-error flèche grisée
Stepper({ id: 's', label: 'g', valeur: 'v', precedent: { label: 'a', onclick: 'x', disabled: true }, suivant: { label: 'b', onclick: 'x' }, elements: [{ label: 'a', onclick: 'x' }] });
