# Hint

Une consigne courte, avec son pictogramme.

## Quand m'appeler ?

- Pour **expliquer un geste** qui ne se devine pas : « cliquer sur l'horaire pour réserver ».

## Quand ne surtout pas m'appeler ?

- Pour quelque chose qui **se clique**.
- Quand il n'y a **rien à afficher**.
- Pour un **évènement** ou une annonce datée.

## Qui appeler à ma place ?

| Besoin | À utiliser | État |
|---|---|---|
| Rien à afficher | `EmptyState` | disponible |
| Information courte sur un élément | `Tag` | disponible |
| Action | `Button` | disponible |

## Réglages

| Réglage | Valeurs | Défaut |
|---|---|---|
| `texte` | texte, obligatoire | |
| `note` | restriction, en italique à la suite | aucune |
| `icon` | un nom d'`Icon` | `ticket` |

Passer les textes bruts. Charger `tokens.css`, `hint.css`, puis `icon.js`, `hint.js`.

## Écarts avec le site

- Le billet est d'une seule couleur, sans le dégradé métallique.
- La pastille est unie, sans le halo gris du bas.
- Sur téléphone, la pastille fait 48 px au lieu de 56.
- L'espacement des lettres (.02em) n'est pas repris.

## Exemples

```js
Hint({ texte: "Pour réserver une séance, cliquer sur l'horaire", note: 'Ne fonctionne pas sur Comoedia.' })
```
