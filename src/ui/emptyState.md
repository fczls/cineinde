# EmptyState

Ce qu'on affiche quand il n'y a rien à montrer.

## Quand m'appeler ?

- Quand **une liste ou une journée n'a rien à afficher**.

Un seul aspect : un encart avec un pictogramme et un titre. Le reste s'ajoute selon le cas.

| Cas | On donne | Exemple |
|---|---|---|
| Rien à montrer | `titre` | « Aucune séance programmée ce jour » |
| Avec une suite à proposer | `titre`, `message`, `action` | « Plus de séances aujourd'hui » et le bouton vers demain |
| Programme indisponible (aucune source ne répond) | `titre`, `message`, `action` | « Programme indisponible » et le bouton « Réessayer » |

## Quand ne surtout pas m'appeler ?

- Pendant un **chargement**.
- Pour une **erreur**, sauf « Programme indisponible » ci-dessus.
- Comme **séparateur** entre deux listes.

## Qui appeler à ma place ?

| Besoin | À utiliser | État |
|---|---|---|
| Chargement | `Skeleton` | disponible |

## Réglages

| Réglage | Valeurs | Défaut |
|---|---|---|
| `titre` | texte, obligatoire | |
| `message` | texte ; `\n` pour aller à la ligne | aucun |
| `icon` | un nom d'`Icon` | `reel` |
| `action` | `{ label, onclick, icon }` | aucune |

Passer les textes bruts (sans `escHtml`). Charger `tokens.css`, `button.css`, `emptyState.css`, puis `icon.js`, `button.js`, `emptyState.js`.

## Bloqué par les types (`npm run types`)

- Un titre oublié.
- Un emoji ou un nom d'icône qui n'existe pas.
- Un bouton écrit à la main, une variante, une couleur, un `class` ou un `style`.

## Exemples

```js
EmptyState({ titre: 'Aucune séance cette semaine' })
EmptyState({ titre: "Plus de séances aujourd'hui", message: 'Voici le programme de demain.',
  action: { label: 'vendredi 1 janvier', onclick: 'jumpToTomorrow()', icon: 'clock' } })
```
