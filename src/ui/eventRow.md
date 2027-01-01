# EventRow

Un évènement sur une ligne : sa date, son type, son titre et un « + ».

## Quand m'appeler ?

- Dans la **liste des évènements du mois**.

## Quand ne surtout pas m'appeler ?

- Pour un **film et ses heures**.
- Pour le **film au programme d'un évènement**, dans la page de l'évènement.
- Pour un **bandeau d'évènement** dans la fiche d'un film.

## Qui appeler à ma place ?

| Besoin | À utiliser | État |
|---|---|---|
| Film et ses heures sur une ligne | `ListRow` | disponible |
| Évènement rattaché à un film, dans sa fiche | `EventBanner` | disponible |

## Réglages

| Réglage | Valeurs | Défaut |
|---|---|---|
| `date` | texte court, obligatoire | |
| `type` | texte, obligatoire | |
| `titre` | texte, obligatoire | |
| `onclick` | action, obligatoire | |
| `passe` | oui, non : la ligne pâlit | non |
| `affiche` | adresse, montrée au survol par la page | aucune |

Charger `tokens.css`, `eventRow.css`, puis `icon.js`, `eventRow.js`.

## Au clavier

La ligne est un vrai bouton : Tab l'atteint, Entrée ou Espace l'ouvre.

## Écarts avec le site

- Espacements pris dans l'échelle : lignes 4 px plus hautes.
- Un évènement passé est à 0,5 d'opacité au lieu de 0,7.

## Bloqué par les types (`npm run types`)

- Une ligne sans date, sans type, sans titre ou sans action.

## Exemples

```js
EventRow({ date: '6 → 12', type: 'Festival', titre: 'Les Saisons Hanabi', onclick: "openEvent('cle')" })
EventRow({ date: '3', type: 'Rencontre', titre: 'Coeur secret', onclick: "openEvent('cle')", passe: true })
```
