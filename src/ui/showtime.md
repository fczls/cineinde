# Showtime

L'horaire d'une séance d'un film.

## Quand m'appeler ?

- Pour **l'horaire d'une séance** : sur la carte d'un film, dans sa fiche, dans la liste d'un évènement.

| Variante | Aspect | Aujourd'hui sur |
|---|---|---|
| `carte` | grand bloc, heure puis version | cartes des films |
| `pastille` | heure et version côte à côte | fiche d'un film, liste d'un évènement |

## Quand ne surtout pas m'appeler ?

- Pour une **date** ou une **durée**.
- Pour les **horaires d'ouverture** d'un cinéma.
- Dans la **vue semaine**, où les heures sont de simples lignes de texte.

## Qui appeler à ma place ?

| Besoin | À utiliser | État |
|---|---|---|
| Une date | `Tag` | disponible |
| Une action sans horaire | `Button` | disponible |
| Autre chose | du texte | disponible |

## Ce qui se passe selon les informations données

| On donne | `carte` | `pastille` |
|---|---|---|
| `href` | lien « Réserver », billet au survol | lien, billet au survol |
| pas de `href` | bouton qui ouvre la fiche (`onclick`) | simple texte |
| `passee` | grisée, mais ouvre encore la fiche | grisée |

## Réglages

| Réglage | Valeurs | Défaut |
|---|---|---|
| `heure` | texte, obligatoire | |
| `version` | VF, VOSTFR… | aucune |
| `variant` | `carte`, `pastille` | `carte` |
| `href` | adresse de réservation, déjà vérifiée | |
| `onclick` | `carte` sans `href` seulement | |
| `passee` | oui ou non | non |
| `film`, `cinema` | lus par les lecteurs d'écran | |

Charger `tokens.css`, `showtime.css` et `showtime.js` (placé dans `<body>`). Les versions mobiles s'appliquent seules sous 820 px.
Passer les textes bruts (sans `escHtml`) ; dans `onclick`, garder `esc()` autour d'un titre.
Sur les petites cartes, « Réserver » et le billet sont replacés pour tenir en entier.
Le survol est animé par le script existant du site quand il est chargé ; sinon en CSS.

## Bloqué par les types (`npm run types`)

- Un horaire oublié ou une variante inconnue.
- `passee` avec `href`.
- Une `carte` sans `href` ni `onclick`.
- Une `pastille` avec `onclick`.
- Une couleur, un `class` ou un `style` choisis à la main.

## Exemples

```js
Showtime({ heure: '18:00', version: 'VOSTFR', href: url, film: 'Titre', cinema: 'Comoedia' })
Showtime({ heure: '14:00', version: 'VF', onclick: "openFilm('Titre')", passee: true })
Showtime({ variant: 'pastille', heure: '20:30', version: 'VF' })
```
