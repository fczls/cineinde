# SegmentedControl

Deux choix ou plus, toujours visibles, dont un seul est actif.

## Quand m'appeler ?

- Pour **basculer d'une vue à l'autre** : Séances ou Évènements, Détaillée ou Liste.
- Pour **choisir entre deux à quatre valeurs courtes** : 1 jour ou 7 jours.

## Quand ne surtout pas m'appeler ?

- Pour **une liste longue** : des dates, des mois.
- Pour **des filtres qui débordent de l'écran** : les types d'évènement gardent la barre à flèches du site.
- Pour **plusieurs choix à la fois**.
- Pour **une action** qui ne garde pas d'état.

## Qui appeler à ma place ?

| Besoin | À utiliser | État |
|---|---|---|
| Longue liste de choix | `Menu` | disponible |
| Une action seule | `Button` | disponible |
| Avancer ou reculer d'un jour | `Stepper` | pas encore dans la bibliothèque |

## Réglages

| Réglage | Valeurs | Défaut |
|---|---|---|
| `label` | nom du groupe, lu par les lecteurs d'écran, obligatoire | |
| `segments` | au moins deux `{ label, onclick, icon, disabled }` | |
| `choisi` | position du choix actif, à partir de 0, obligatoire | |
| `compact` | oui : icône seule sous 820 px (chaque choix a une icône) | non |
| `id` | texte unique dans la page | |

Passer les textes bruts. Charger `tokens.css`, `button.css`, `segmentedControl.css`, puis `icon.js`, `button.js`, `segmentedControl.js`.
Au clic, le composant déplace lui-même l'état actif ; `onclick` change le contenu de la page.

## Mouvement

| Ce qui change | Ce qu'on voit | Comment |
|---|---|---|
| Le choix actif | un fond doré glisse jusqu'au nouveau choix | automatique au clic |
| La place manque (barre réduite) | le texte s'efface, l'icône apparaît | `replierSegments(element, true)` |
| Le contexte ajoute ou retire la bascule | elle apparaît ou disparaît en fondu | `afficherSegments(element, false)` |

Tout passe par `transform` et `opacity`, sans bibliothèque. Aucun mouvement si la personne a demandé moins d'animations.
`replierSegments` demande `compact: true`. Sous 820 px le repli est déjà fait, sans animation.

## Au clavier

Tab passe d'un choix à l'autre, Entrée ou Espace l'active.

## Bloqué par les types (`npm run types`)

- Moins de deux choix, ou aucun choix actif.
- Un choix sans texte ou sans action.
- `compact` avec un choix sans icône.

## Exemples

```js
SegmentedControl({ label: 'Type de vue', choisi: 0, compact: true, segments: [
  { label: 'Détaillée', icon: 'view-cards', onclick: 'setCompactView(false)' },
  { label: 'Liste', icon: 'view-list', onclick: 'setCompactView(true)' },
] })
```
