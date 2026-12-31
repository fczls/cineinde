# Skeleton

Des cartes de film grisées qui tiennent la place pendant le chargement.

## Quand m'appeler ?

- Pendant que **la liste des séances arrive**.

## Quand ne surtout pas m'appeler ?

- Quand il n'y a **rien à afficher** : `EmptyState`.
- Pendant qu'**un bouton travaille** : `Button` avec `loading`.
- Pour une autre forme qu'une carte de film : demander avant de créer une variante.

## Qui appeler à ma place ?

| Besoin | À utiliser | État |
|---|---|---|
| Rien à afficher | `EmptyState` | disponible |
| Action en cours | `Button` (`loading`) | disponible |

## Réglages

| Réglage | Valeurs | Défaut |
|---|---|---|
| `cartes` | nombre de cartes | 3 |
| `label` | annonce lue par les lecteurs d'écran | « Chargement des séances » |

Charger `tokens.css`, `skeleton.css`, puis `skeleton.js`. Retirer le composant quand les films arrivent.

## Mouvement

Un clignotement lent, sur `opacity` seulement. Il s'arrête si la personne a demandé moins d'animations.

## Écarts avec le site

- L'affiche suit la largeur de la carte : environ 211 × 317 dans une carte de 960 px, 143 × 200 sur téléphone. Le site la fixe.
- Le clignotement va de 40 % à 85 % d'opacité (site : 40 % à 75 %).
- Lignes pleine largeur et demi-largeur, identiques d'une carte à l'autre.

## Exemples

```js
Skeleton()
Skeleton({ cartes: 1 })
```
