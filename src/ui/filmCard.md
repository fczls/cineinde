# FilmCard

Un film et ses séances du jour : affiche, titre, équipe, horaires.

## Quand m'appeler ?

- Pour **la liste des films d'une journée**.

## Quand ne surtout pas m'appeler ?

- Pour une **ligne compacte** de la vue liste (`ListRow`).
- Pour un **évènement**.
- Pour un film **sans séance** à montrer.
- Pendant le chargement : `Skeleton`.

## Qui appeler à ma place ?

| Besoin | À utiliser | État |
|---|---|---|
| Un horaire seul | `Showtime` | disponible |
| Chargement | `Skeleton` | disponible |
| Rien à afficher | `EmptyState` | disponible |
| Ligne compacte | `ListRow` | disponible |

## Réglages

| Réglage | Valeurs | Défaut |
|---|---|---|
| `titre` | texte, obligatoire | |
| `onclick` | ouvre la fiche, obligatoire | |
| `seances` | rangées `{ cinema, horaires }`, au moins une | |
| `affiche` | adresse de l'image | image de secours |
| `infos` | genre, année, durée | aucune |
| `realisateur`, `acteurs` | textes | aucun |

`horaires` reprend les réglages de `Showtime` en variante `carte` ; le titre et le cinéma sont ajoutés seuls. Sans `cinema`, la rangée n'a pas d'étiquette.
Passer les textes bruts. Charger `tokens.css`, `showtime.css`, `filmCard.css`, puis `showtime.js`, `filmCard.js`.

## Au survol

Sur ordinateur, le contour s'éclaire autour du curseur, comme sur le site. La carte ne bouge pas.

## Au clavier

Le titre est un bouton : sa zone de clic couvre la carte. Les horaires restent cliquables séparément.

## Écarts avec le site

- L'affiche suit la largeur de la carte ; le site la fixe.
- Titre en taille fixe (38 px, 24 px sur téléphone) au lieu de suivre l'écran.
- L'étiquette du cinéma prend la largeur de son nom.

## Bloqué par les types (`npm run types`)

- Titre, `onclick` ou séances manquants ; rangée vide.
- Un horaire en variante `pastille`.
- Une couleur, un `class` ou un `style`.

## Exemples

```js
FilmCard({ titre: 'Titre', onclick: "openFilm('Titre')", infos: ['Drame', '2026', '110min'],
  seances: [{ cinema: 'Comoedia', horaires: [{ heure: '18:00', version: 'VOSTFR', href: url }] }] })
```
