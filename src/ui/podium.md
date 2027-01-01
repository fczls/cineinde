# Podium

Le palmarès d'un film en trois marches : récompenses, nominations, sélections.

## Quand m'appeler ?

- En tête du **palmarès d'un film**, dans l'onglet « Coulisses ».

## Quand ne surtout pas m'appeler ?

- Pour **comparer des quantités** : la hauteur des marches dit le rang, pas le nombre.
- Pour **la liste détaillée des prix**.
- Pour **un seul chiffre** hors d'un palmarès.

## Qui appeler à ma place ?

| Besoin | À utiliser | État |
|---|---|---|
| Liste des prix d'une cérémonie | `InfoField` variante `prix` | disponible |
| Un chiffre avec son intitulé | `InfoField` variante `champ` | disponible |
| Une étiquette | `Tag` | disponible |

## Réglages

| Réglage | Valeurs | Défaut |
|---|---|---|
| `recompenses` | nombre | 0 |
| `nominations` | nombre | 0 |
| `selections` | nombre | 0 |

Charger `tokens.css`, `podium.css`, puis `icon.js`, `podium.js`.
Une rubrique à zéro n'a pas de marche, et les suivantes ne montent pas. Tout à zéro : rien ne s'affiche.

## Mouvement

La couronne se grave en fondu à l'apparition, sauf si la personne a demandé moins d'animations.

## Variables locales

Approuvées pour ce composant et inscrites dans le lint : la hauteur des trois marches, l'épaisseur du dessus et la fuite des côtés (`--podium-…`).

## Écarts avec le site

- La couronne fait 48 px au lieu de 50.
- Les chiffres des marches basses sont à 0,85 d'opacité au lieu de 0,75.
- Interligne des chiffres et des mots pris dans les tokens.

## Bloqué par les types (`npm run types`)

- Un texte à la place d'un nombre.

## Exemples

```js
Podium({ recompenses: 12, nominations: 30, selections: 4 })
Podium({ nominations: 2 })
```
