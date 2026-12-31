# SectionLabel

Le titre qui ouvre une section.

## Quand m'appeler ?

- Pour **annoncer un groupe** : un jour, un cinéma, une partie de la page.

## Quand ne surtout pas m'appeler ?

- Pour le **titre d'un film** ou d'un évènement.
- Pour une **étiquette** collée à un élément.
- Pour quelque chose qui **se clique** : « Passées » est un `Button`.
- Pour les **en-têtes du tableau de la semaine**, qui restent ceux du site.

## Qui appeler à ma place ?

| Besoin | À utiliser | État |
|---|---|---|
| Information sur un élément | `Tag` | disponible |
| Titre cliquable | `Button` | disponible |
| Titre d'un message « rien à afficher » | `EmptyState` | disponible |

## Réglages

| Réglage | Valeurs | Défaut |
|---|---|---|
| `titre` | texte, obligatoire | |
| `variant` | `filet`, `cinema`, `encart` | `filet` |
| `niveau` | 2, 3 ou 4 : niveau du titre pour les lecteurs d'écran | 2 |
| `accent` | oui : en doré, pour aujourd'hui (`filet`) | non |
| `precision` | complément optionnel en italique : la salle (`cinema`), une date (`filet`) | |

Passer les textes bruts. Charger `tokens.css`, `sectionLabel.css`, puis `sectionLabel.js`.

## Écarts avec le site

- Nom de cinéma en 600, le site est en 700 : aucun token ne vaut 700.
- Espacements ramenés à l'échelle : 8 px au lieu de 6 ou 10.
- L'encart fait 40 px de haut.

## Bloqué par les types (`npm run types`)

- Un titre absent.
- `accent` ailleurs que sur `filet`, `precision` sur `encart`.
- Une couleur, un `class` ou un `style`.

## Exemples

```js
SectionLabel({ titre: "Aujourd'hui", precision: '31 décembre', accent: true })
SectionLabel({ variant: 'cinema', titre: 'Lumière', precision: 'Terreaux', niveau: 3 })
SectionLabel({ variant: 'encart', titre: 'Sélection' })
```
