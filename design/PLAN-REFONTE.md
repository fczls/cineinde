# Plan de refonte : tout le site sur le design system

**Arrivée :** zéro écart toléré. `design/check_tokens_reference.json` est vide puis supprimé, plus aucune
valeur brute ni élément natif hors de `src/ui/`, sauf les exceptions que vous aurez acceptées, écrites dans le lint.

**Départ :** 647 écarts, dont 38 éléments écrits à la main.

## Bilan (2027-01-01)

La refonte est close **sans atteindre zéro**. Il reste **189 écarts tolérés**, contre 647 au départ. La référence
du lint est conservée comme inventaire : le contrôle refuse tout nouvel écart, le compte ne peut que baisser.

| Fichier | Restent | Nature principale |
|---|---|---|
| `src/components.css` | 151 | évènements (dont l’éventail), intro, mise en page hors échelle |
| `src/app/app.js` | 10 | couleurs en dur, un `<button>` |
| `composants.html` | 11 | grandes dimensions des aperçus |
| `src/intro.js` | 6 | couleurs de l’animation |
| `src/template.html` | 6 | polices et couleurs |
| `src/brulure.js` | 5 | couleurs de l’effet |

Reprendre un écran plus tard : corriger, valider à l'écran, puis réenregistrer la référence (`--ref`, avec accord).

## La règle à chaque étape

1. Une étape = une branche et une pull request. Le site fonctionne à la fin de chacune.
2. Avant de toucher un écran : ses parcours sont écrits, et ses captures « avant » sont prises.
3. Les composants manquants sont proposés un par un (nom, variantes), puis créés avec votre accord.
4. Après : parcours au vert, comparaison visuelle, **votre validation des différences à l'écran**.
5. La référence du lint est réenregistrée, avec votre accord : le compte ne peut que baisser.
6. L'ancien CSS de l'écran est supprimé dans la même pull request.

## Étapes

Les nombres sont ceux de `components.css`, rangés d'après le nom des classes (ordre de grandeur).

| # | Étape | Écarts CSS | Composants existants | À créer (proposition) | Parcours à ajouter d'abord |
|---|---|---|---|---|---|
| 0 | **Socle** (fait) : `build_ui.py` inclut `src/ui/` depuis une liste unique ; comparaison visuelle automatique | 0 | tous | aucun | les 8 actuels suffisent |
| 1 | **Messages et chargement** (fait ; les intitulés d'évènements passent à l'étape 6) | 7 | `Skeleton`, `EmptyState`, `SectionLabel`, `Tag` | aucun | jour sans séance, chargement en échec |
| 2 | **Liste** (fait ; l'affiche glissante du site est gardée) | 27 | `ListRow`, `SectionLabel` | aucun | survol de l'affiche, filtre par cinéma |
| 3 | **Cartes** (fait) | 70 | `FilmCard`, `Showtime`, `Tag` | aucun | **lien de réservation**, séance passée |
| 4 | **Barre et navigation** (fait) | 88 | `Button`, `SegmentedControl`, `Stepper`, `Menu`, `Icon` | barre des cinémas et menus mobiles (à définir) | cinémas, menus sur téléphone, clavier |
| 5 | **Fiche d'un film** (fait ; créés : `Tabs`, `EventBanner`, `Podium`, `FilmVisual`) | 153 | `Button`, `Tag`, `SectionLabel`, `Showtime`, `Hint`, `InfoField` | `Tabs`, `EventBanner`, `Podium`, visuel de fiche | onglets, prix, évènement déplié, lien direct |
| 6 | **Évènements** (fait ; créés : `EventRow`, `EventFilm` ; l'éventail reste en dur) | 68 | `Button`, `Tag`, `SectionLabel`, `Showtime` | ligne d'évènement, sélection en éventail, film d'évènement | ouvrir un évènement, sélection, type |
| 7 | **Grille 7 jours** (fait sans composant, par décision : tokens dans le code) | 19 | `Showtime`, `SectionLabel` | `WeekGrid` | clic sur un titre et sur une heure |
| 8 | **À propos** (fait sans `Modal` : tokens dans le code, croix sur `Button`) | 15 | `Button` | `Modal` | ouvrir, fermer, clavier |
| 9 | **Intro** (fait : bouton sur `Button` ; l’animation reste en dur, tolérée) | 35 | `Button` | aucun (voir choix 4) | passer l'intro |
| 10 | **Fermeture** (faite, référence conservée) : règles communes, `composants.html`, `DSDS.md` §3, `frontend.md`, suppression de la référence | 32 | | aucun | |

**Décision (étape 6) :** l'éventail d'affiches de la sélection ne devient pas un composant. Ses valeurs restent en dur,
tolérées par le lint : l'étape 10 ne pourra donc pas supprimer la référence en entier.

Hors `components.css` : `template.html` (66), `composants.html` (28), `app.js` (27), `intro.js` (7),
`brulure.js` (5). Ils se résorbent avec l'écran auquel ils appartiennent ; `composants.html` à l'étape 10.

**Pourquoi cet ordre :** le socle conditionne tout ; les écrans dont les composants existent viennent d'abord ;
la fiche et les évènements, qui demandent le plus de création, viennent quand la méthode est rodée.
L'étape 2 doit reporter dans `src/app/` les réparations faites dans la copie d'essai (`AUDIT-COMPOSANTS.md`).

## Vos choix

Une recommandation par défaut est donnée ; rien n'est appliqué sans votre accord.

| # | Choix | Ce qui est en jeu | Recommandation | Avant l'étape |
|---|---|---|---|---|
| 1 | **Valeurs hors échelle** : 10 px (33 fois), 6 (20), 14 (16), 28 (10), 44 (8), 18 (7) ; 119 en tout | aligner change un peu l'affichage ; garder ajoute des tokens | aligner, et valider écran par écran | 1 |
| 2 | **Typographie et opacité** : graisse (29), espacement des lettres (27), opacité (26), interligne (25), police (16) | même arbitrage | aligner sur les tokens existants | 1 |
| 3 | **Grandes dimensions** (41 valeurs au-delà de 72 px), ombres, dégradés, positions d'animation | tout ne mérite pas un token | variables locales ou exceptions, listées une à une | 3 |
| 4 | **Intro et effet de brûlure** | ce sont des animations dessinées, pas de l'interface | les exempter, sauf le bouton « Passer l'intro » | 9 |
| 5 | **Écarts des composants avec le site** (billet sans dégradé, intitulés à 12 px…), listés dans chaque fiche `.md` | rendu exact ou version simplifiée | valider à l'écran à l'étape concernée | chacune |
| 6 | **`main` protégée** sur GitHub | sans cela un contrôle en échec peut se fusionner ; mais exiger les contrôles bloquerait aussi le robot de mise à jour (`scraper.yml`), qui écrit directement sur `main` | **ne pas protéger telle quelle** : ne fusionner qu'avec la coche verte. Protéger demanderait d'abord une dérogation pour le robot | 0 |

## Ce que ce plan ne couvre pas

- Aucune durée n'est estimée.
- La réorganisation d'`app.js` (découpage, clics écrits en texte) n'est pas une condition du design system.
  Elle peut se faire ensuite, une fois le site couvert par les parcours.
- Safari, Firefox, lecteurs d'écran et vrai téléphone ne sont pas couverts par les parcours : à vérifier à la main.
