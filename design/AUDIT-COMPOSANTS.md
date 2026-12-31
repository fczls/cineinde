# Audit : passer le site aux composants et aux tokens

31 décembre 2026. Base : commit `22a4817`, simulé sur une copie (`apercu-composants.html`). Le site n'est pas modifié.

```bash
python3 design/lab/build_apercu.py
```

Puis `http://localhost:4191/apercu-composants.html`.

**En une phrase :** l'affichage tient, le comportement cassait. Le code du site retrouve ses éléments par leurs noms de classe et leurs identifiants, que les composants ne reprennent pas.

## A. Bloquant (constaté, puis réparé dans la copie)

Réparations dans `design/lab/build_apercu.py` : la copie passe les 8 parcours. Elles devront être reportées dans `src/app/app.js` lors du vrai remplacement.

- A1 : l'écouteur reconnaît `.ui-film` et `.ui-row`.
- A2 : le titre `SectionLabel` est enveloppé dans un repère `.d-week-lbl`, sans changer le composant.

| # | Problème | Cause | Piste |
|---|---|---|---|
| A1 | Cliquer une carte ou une ligne ouvre la fiche puis la referme aussitôt (ordinateur et téléphone) | Un clic hors de `.film-card` ou `.compact-row` ferme la fiche (`app.js`, écouteur sur `.main`) | Reconnaître aussi `.ui-film` et `.ui-row` |
| A2 | Sur les films qui ont des « Coulisses » (62 lors du test), les onglets ne s'affichent pas et une erreur JavaScript est levée | `ajouterCoulisses` cherche `.d-week-lbl`, remplacé par `SectionLabel` | Donner à ce titre un repère stable |

La cause de A1 est confirmée : en ajoutant `.ui-film` et `.ui-row` à cet écouteur sur la copie, les trois tests qui échouaient pour cette raison passent, et A2 reste seul.

## B. Fonctions perdues sans erreur (constaté, puis réparé dans la copie)

| # | Perte | Cause |
|---|---|---|
| B1 | L'affiche ne « vole » plus de la carte vers la fiche | `_visualMorphSource` cherche `.film-card .card-poster` |
| B2 | La carte du film ouvert n'est plus marquée (sans effet visible, voir plus bas) | classe `.active` posée sur `.film-card` et `.compact-row` |
| B3 | En vue 7 jours, la date reste dorée au lieu de s'éteindre | le site pose `.inactive` ; `Stepper` attend `attenue` |
| B4 | La vue liste charge toutes les affiches d'un coup (42 lors du test) ; le site n'en charge aucune avant le survol | chaque `ListRow` porte son image |

Réparations dans `design/lab/`, vérifiées à l’écran ; seul `ListRow` a été modifié (B4) :

- B1 : la carte ou la ligne est retrouvée par son titre.
- B2 : rien à réparer, ce n'était pas une perte visible. La liste est masquée (ordinateur) ou couverte par la fiche (tablette, téléphone), et la marque est retirée à la fermeture. Les composants n'ont pas d'état « film ouvert » ; `.film-card.active` et `.compact-row.active` pourront disparaître du site.
- B3 : le site appelle `changerStepper` avec `attenue`. Le jour est mis à jour sans redessiner, les flèches sont de nouveau animées.
- B4 : corrigé dans `ListRow` lui-même, qui ne demande l'affiche qu'au premier survol (0 image à l'ouverture de la liste).

Les parcours automatiques ne vérifient pas ces quatre points.

## C. Ce que les composants ne savent pas faire

Chacun a demandé un « collage » dans `design/lab/` :

- `SegmentedControl` et `Stepper` n'acceptent pas d'identifiant sur leurs boutons ; le site en a besoin (`btnViewJour`, `dayBtn`…).
- `SectionLabel` n'accepte pas d'identifiant ; le site réécrit « Toute la programmation du mois » par `evListLabel`.
- `FilmCard` et `ListRow` n'ont pas de repère de titre (`data-t`) : la copie les retrouve par leur texte.
- Le site met à jour le jour et le mois en écrivant dans la page ; il faut appeler `changerStepper`. Pour le mois, la copie redessine encore tout.

Ce sont des réglages ou des variantes à ajouter : **chacun demande votre accord**.

## D. Pas encore couvert par la bibliothèque

- Grille « liste sur 7 jours ».
- Fiche d'un film, page d'un évènement, « Coulisses », fenêtre « À propos ».
- Éventail de la sélection et lignes d'évènements.
- Menus « Les cinés » et burger sur téléphone.
- Les autres boutons de la page sont **habillés** comme des `Button` par un script d'essai, pas réécrits.

## E. Écarts visuels

- Sur ordinateur, les cartes font 960 × 358 px contre 960 × 359, et l'en-tête 169 px contre 173.
- Sur téléphone, les cartes font 351 × 360 px contre 351 × 362, sans débordement horizontal.
- L'affiche suit désormais la largeur de la carte : entre 820 et 960 px de fenêtre elle sera plus petite que l'actuelle (**non mesuré**).
- Étiquettes de cinéma de largeurs différentes : horaires moins bien alignés.
- Titres en taille fixe ; graisse 700 remplacée par 600.

## F. Remplacer les valeurs en dur restantes (`src/components.css`)

Comptage automatique, hors `:root` et commentaires.

| Famille | Valeurs écrites en dur | Sans token équivalent |
|---|---|---|
| Dimensions en px (au-delà de 1 px) | 409 | 119 hors échelle jusqu'à 72, et 40 plus grandes que 72 |
| `opacity` | 70 | 15 |
| `font-weight` | 37 | 5 en 700 (`normal` vaut 400) |
| `line-height` | 29 | 25 |
| `letter-spacing` | 27 | 18 |
| Couleurs (`#…`, `rgba`) | 11 | |

- Les 119 valeurs hors échelle (surtout 10, 6, 14, 28 et 44 px) **changeront le rendu** une fois arrondies.
- Les 40 grandes dimensions sont des mesures de mise en page : un token n'est pas la bonne réponse.
- `line-height` est le plus risqué : passer de 1,4 ou 1,7 à 1,5 déplace du texte partout.
- Des valeurs sont aussi écrites dans le HTML et le JavaScript (21 `style="…px"`), que le contrôle de `src/components.css` ne couvre pas.

## G. Risques de méthode

- `index.html` ne charge pas `src/ui/` : `build_ui.py` devra assembler les composants. Tant que ce n'est pas fait, les publier ajoute 12 feuilles et 12 scripts à télécharger.
- Deux feuilles de style coexisteraient pendant la transition, avec des conflits selon l'ordre.
- La simulation retire 96 règles CSS anciennes d'un coup ; en vrai, il faut les retirer écran par écran.
- Les contrôles existants (types, lint, tests) restaient au vert avec A1 et A2. `npm run parcours` les attrape désormais, mais ne voit pas B1 à B4 et ne tourne ni au commit ni sur GitHub.

## Ordre conseillé

1. ~~Écrire des tests de parcours.~~ Fait : `npm run parcours` (8 tests), et `PAGE=apercu-composants.html npm run parcours` pour la copie.
2. Faire assembler `src/ui/` par `build_ui.py`.
3. Remplacer un écran à la fois, du moins couplé au plus couplé : chargement et titres, puis étiquettes et messages vides, puis liste, puis cartes, puis barre d'outils.
4. Remplacer les valeurs en dur en dernier, famille par famille, avec captures avant et après.

## Non vérifié

Clavier et lecteurs d'écran, Safari et Firefox, vrai téléphone, temps de chargement, filtre sur un seul cinéma, détail d'un évènement, fenêtre « À propos ».
