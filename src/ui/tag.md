# Tag

Une étiquette qui informe et ne se clique pas.

## Quand m'appeler ?

- Pour une **information courte à lire** : un cinéma, un type d'évènement, sa forme, une date.

| Variante | Quand | Aujourd'hui sur |
|---|---|---|
| `contour` | le cas courant | type et forme d'un évènement |
| `plein` | ce qu'on doit voir en premier | cinéma d'un évènement |
| `gris` | dans une ligne de liste | date dans la liste du mois |

## Quand ne surtout pas m'appeler ?

- Pour un **filtre ou un choix cliquable**.
- Pour un **horaire de séance**.
- Pour un **titre de section**.
- Pour un **texte simple**, sans forme d'étiquette (VO, VF).

## Qui appeler à ma place ?

| Besoin | À utiliser | État |
|---|---|---|
| Cliquer pour agir ou filtrer | `Button` | disponible |
| Horaire de séance | `Showtime` | pas encore dans la bibliothèque |
| Titre de section | `SectionLabel` | pas encore dans la bibliothèque |
| Texte simple | du texte | disponible |

## Réglages

| Réglage | Valeurs | Défaut |
|---|---|---|
| `label` | texte, obligatoire | |
| `variant` | `contour`, `plein`, `gris` | `contour` |

Charger `tokens.css`, `tag.css` et `tag.js`. Il n'y a pas de taille : chaque variante a la sienne.
Passer le texte brut (sans `escHtml`) : le composant l'échappe lui-même.

## Bloqué par les types (`npm run types`)

- Une variante qui n'existe pas, ou un texte oublié.
- Un clic ou une adresse.
- Une couleur, un `class` ou un `style` choisis à la main.

## Exemples

```js
Tag({ label: 'Comoedia', variant: 'plein' })
Tag({ label: 'Festival' })
Tag({ label: '12 → 18 janv.', variant: 'gris' })
```
