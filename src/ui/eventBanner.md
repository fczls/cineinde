# EventBanner

Le bandeau doré qui annonce l'évènement d'une séance : avant-première, rencontre, festival.

## Quand m'appeler ?

- Dans **la fiche d'un film**, sous le titre, quand une de ses séances est un évènement.

## Quand ne surtout pas m'appeler ?

- Pour **expliquer un geste** (« cliquer sur l'horaire »).
- Pour **une ligne de la liste des évènements**, sur la page Évènements.
- Pour **une étiquette** sur une carte.

## Qui appeler à ma place ?

| Besoin | À utiliser | État |
|---|---|---|
| Consigne | `Hint` | disponible |
| Étiquette | `Tag` | disponible |
| Rien à afficher | `EmptyState` | disponible |

## Réglages

| Réglage | Valeurs | Défaut |
|---|---|---|
| `nom` | type d'évènement ou nom du festival, obligatoire | |
| `quand` | jour, heure et cinéma, obligatoire | |
| `mentions` | liste de textes mis en avant (invités) | aucune |
| `texte` | ce qui distingue la séance | aucun |
| `autres` | les autres dates | aucune |

Passer les textes bruts. Charger `tokens.css`, `eventBanner.css`, puis `icon.js`, `eventBanner.js`.
La forme découle des réglages : un détail (`mentions`, `texte` ou `autres`) le rend dépliable.

## Au clavier

Tab atteint le bandeau dépliable ; Entrée ou Espace l'ouvre et le ferme.

## Écarts avec le site

- Marges latérales de 16 px au lieu de 14.
- 8 px après l'étoile au lieu de 6 ; détail interligné à 1,5 au lieu de 1,6.

## Bloqué par les types (`npm run types`)

- Un bandeau sans `nom` ou sans `quand`.

## Exemples

```js
EventBanner({ nom: 'Rencontre', quand: 'Jeudi 31 déc. · 18:00 · Comoedia', texte: 'Séance en présence de l’équipe.' })
EventBanner({ nom: 'Avant-première', quand: 'Vendredi 1 janv. · 20:00 · Terreaux' })
```
