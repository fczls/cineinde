# Stepper

Une valeur entre deux flèches : on recule ou on avance d'un pas, ou on choisit dans la liste.

## Quand m'appeler ?

- Pour **parcourir une suite ordonnée** : les jours, les mois.

## Quand ne surtout pas m'appeler ?

- Pour des choix **sans ordre** : cinémas, types d'évènement.
- Pour **faire défiler une rangée** : les flèches des cinémas restent des `Button`.
- Pour **deux ou trois valeurs** toujours visibles.

## Qui appeler à ma place ?

| Besoin | À utiliser | État |
|---|---|---|
| Liste sans flèches | `Menu` | disponible |
| Deux à quatre choix visibles | `SegmentedControl` | disponible |
| Une flèche seule | `Button` | disponible |

## Réglages

| Réglage | Valeurs | Défaut |
|---|---|---|
| `id` | texte unique dans la page, obligatoire | |
| `label` | nom du groupe, lu par les lecteurs d'écran, obligatoire | |
| `valeur` | texte affiché au centre, obligatoire | |
| `precedent`, `suivant` | `{ label, onclick, cache }`, obligatoires | |
| `elements` | la liste : au moins un `{ label, onclick, numero }` | |
| `choisi` | position du choix actuel | aucun |
| `attenue` | oui : valeur sans doré, toujours cliquable (vue 7 jours) | non |

Charger `tokens.css`, `button.css`, `menu.css`, `stepper.css`, puis `icon.js`, `button.js`, `menu.js`, `stepper.js`.

## Changer après l'affichage

`changerStepper(element, { valeur, sens, precedent, suivant, choisi, attenue })`. Seul ce qui est passé change.

## Mouvement

| Ce qui change | Ce qu'on voit |
|---|---|
| La valeur | elle entre du côté de la flèche utilisée (`sens`) |
| Une flèche devient possible | elle apparaît en grandissant |
| Une flèche n'a plus lieu d'être | elle disparaît aussitôt, la valeur glisse à sa place |

Tout passe par `transform` et `opacity`. Aucun mouvement si la personne a demandé moins d'animations.

## Bloqué par les types (`npm run types`)

- Une flèche manquante, sans nom ou sans action.
- Une liste vide.
- Une flèche « désactivée » : elle se cache.

## Exemples

```js
Stepper({ id: 'date', label: 'Jour', valeur: 'AUJ 31',
  precedent: { label: 'Jour précédent', onclick: 'navDay(-1)', cache: true },
  suivant: { label: 'Jour suivant', onclick: 'navDay(1)' },
  elements: [{ label: "Aujourd'hui", numero: 31, onclick: "pickDay('2026-12-31')" }], choisi: 0 })
```
