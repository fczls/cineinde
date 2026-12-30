# Icon

Les pictogrammes de la bibliothèque, demandés par leur nom.

## Quand m'appeler ?

- Pour un **pictogramme à côté d'un texte**, qui l'aide à se repérer.
- **Dans un `Button`** : on donne seulement le nom (`icon: 'plus'`), `Button` s'occupe du reste.

| Taille | Quand |
|---|---|
| `sm` (16 px) | le cas courant, à côté d'un texte |
| `md` (18 px) | les flèches des évènements (`iconSize: 'md'` dans `Button`) |
| `lg` (24 px) | un grand bouton rond |

## Quand ne surtout pas m'appeler ?

- Pour un **logo** ou une **illustration**.
- Pour le **billet en dégradé** de la réservation.
- Pour **porter seule une information** sans libellé (`label`).
- Pour **rendre quelque chose cliquable** : une icône ne se clique pas.

## Qui appeler à ma place ?

| Besoin | À utiliser | État |
|---|---|---|
| Cliquer sur un pictogramme | `Button` avec `iconOnly` | disponible |
| Billet de réservation | `Showtime` | pas encore dans la bibliothèque |
| Illustration d'un écran vide | `EmptyState` | pas encore dans la bibliothèque |

Un pictogramme manque ? **Demander avant de l'ajouter**, et ne pas coller un dessin dans la page.

## Bloqué par les types (`npm run types`)

- Un nom ou une taille qui n'existe pas.
- Une couleur, un trait, un `class` ou un `style` choisis à la main.
- Dans `Button`, un dessin collé à la place d'un nom.

## Exemples

```js
Icon({ name: 'calendar' })
Icon({ name: 'festival', size: 'lg', label: 'Festival' })
Button({ label: 'Fermer', variant: 'discret', icon: 'close', iconOnly: true })
```
