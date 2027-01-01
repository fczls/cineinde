# Changelog

Toutes les modifications notables du **code** de CinéInde sont consignées ici.
Les commits automatiques de données (`chore: mise à jour programme …`) ne sont
pas listés — ils sont quotidiens et n'affectent pas le comportement du projet.

**Organisation du fichier : chronologie → tag → détails.**
- **Chronologie** : une section par date (`## AAAA-MM-JJ`), la plus récente en haut.
- **Tag** : sous chaque date, regrouper les changements par type — `Ajouté`,
  `Modifié`, `Corrigé`, `Supprimé` (sections omises si vides).
- **Détails** : sous chaque tag, une puce par changement, avec le fichier ou le
  commit concerné entre parenthèses.

Convention de commits : `feat:` / `fix:` = code (listé ici), `chore:` = données (ignoré).
Format inspiré de [Keep a Changelog](https://keepachangelog.com/fr/1.1.0/).

> ⚠️ **Doc d'architecture** ([`docs/architecture/`](docs/architecture/) — voir [`ARCHITECTURE.md`](ARCHITECTURE.md)) :
> ne la mettre à jour **que si** un changement touche l'un des **invariants (I1–I8)** ou
> **contrats (C1–C6)** listés dans le hub. Dans ce cas, mettre à jour la note concernée dans
> la même PR. Un `fix:` de parsing/sélecteur/casse qui ne touche aucun de ces points ne
> demande rien. Le CHANGELOG garde la *chronologie* ; l'architecture garde l'*état stable*.

## 2027-01-01

### Modifié
- Composants, sans changement à l'écran : une seule règle de repli en icône (`.is-replie`) et une piste partagée (`.ui-piste`) dans `button.css` ; le chevron du menu devient le réglage `suffixIcon` de `Button` (fin de la retouche du HTML).
- Nouveau token `--duration-base` (180 ms) à la place des durées de 150 et 180 ms écrites en dur, et des deux de 200 ms de `EventBanner` et `Showtime`. Les transitions de 350 ms passent à 380 ms, sur un second token `--duration-slow`.
- Règles contre les redondances (`design/DSDS.md` §5) et contrôle `design/check_redondances.py`, en alerte au commit.
- Parcours automatique du filtre de genre ; démo et cas de types du bouton `compact`.

### Ajouté
- Sur ordinateur, la barre qui ne tient plus en largeur défile sous des flèches, comme le filtre par type des évènements, au lieu de dépasser sur « À propos ».
- **Filtre de genre** dans la barre des séances, entre la date et le type de vue : un genre à la fois, nombre de films par genre, `?genre=drame` dans l'adresse. Composants existants (`Menu`, `Button`), aucun nouveau token. `Menu` accepte désormais un bouton `compact` ; icônes `filter` et `view-grid` (`src/ui/`).

### Modifié
- Les deux vues des séances changent de nom : « Détaillée » devient **« Liste »**, « Liste » devient **« Grille »** (nouvelle icône). L'adresse écrit `vue=grille` ; les anciens liens `vue=liste` restent lus.
- Genres affichés en français sur les cartes et les fiches (`GENRES_FR`, `src/app/app.js`) ; la base n'est pas modifiée.
- Page des composants : les vignettes tiennent dans leur carte et sont simplifiées.
- Fermeture de la refonte : page des composants sur les tokens, documentation à jour, 189 écarts gardés en référence.
- Fiche, barre et mise en page : 30 espacements passés aux tokens, sans changement à l’écran.
- Intro : « Passer l’intro » sur `Button` (majuscules). L’animation reste en dur.
- Fenêtre « À propos » : tokens dans le code et croix sur `Button` (40 px au lieu de 36).
- La grille 7 jours utilise les tokens pour ses marges, graisses et interlignes (sans nouveau composant) ; elle est un peu plus dense. Parcours ajouté : un titre ou une heure ouvre la fiche.
- **Fiche d'un film sur la bibliothèque** : `Button`, `InfoField`, `Tag`, `SectionLabel`, `Hint` et `Showtime` remplacent le code et le CSS écrits à la main (croix, bande-annonce, informations, genres, consigne, horaires, équipe, palmarès). La fiche d'un évènement partage la croix et les horaires.
- **Barre et navigation sur la bibliothèque** : `Button`, `SegmentedControl`, `Stepper` et `Menu` remplacent les boutons, sélecteurs, listes de dates et menus du téléphone écrits à la main. Boutons de 40 px, listes utilisables au clavier (Échap ferme).
- **Cartes de film sur la bibliothèque** (vues jour et 7 jours) : `FilmCard` et `Showtime` remplacent le code et le CSS des anciennes cartes. Titre un peu plus haut et en taille fixe, affiche proportionnelle, étiquettes de cinéma toutes de même largeur (88 px), nom centré. Sur téléphone, le billet du survol n'est plus coupé.

### Corrigé
- `SegmentedControl` : un repli puis dépli rapide pendant le fondu laissait la bascule repliée (`src/ui/segmentedControl.js`).
- **Plus de séances inventées** : quand ni Supabase ni `programme.json` ne répondent, le site affiche « Programme indisponible » et « Réessayer » au lieu de films et d'horaires de démonstration, y compris dans l'onglet Évènements (`src/app/app.js`).

### Ajouté
- Écran des évènements : flèches, « + », « Voir les passés » et « Mois suivant » sur `Button`, les deux titres sur `SectionLabel`.
- **`EventFilm`**, le film au programme d'un évènement (`src/ui/eventFilm.js`), avec une variable locale approuvée.
- **`EventRow`**, la ligne de la liste des évènements (`src/ui/eventRow.js`). Les lignes s'ouvrent désormais au clavier. Parcours des évènements ajoutés.
- **`FilmVisual`**, l'affiche et l'en-tête de la fiche (`src/ui/filmVisual.js`), avec trois variables locales approuvées. Un parcours couvre la réduction en barre sur téléphone.
- **`Podium`**, le palmarès en trois marches (`src/ui/podium.js`), avec cinq variables locales approuvées.
- **`EventBanner`**, le bandeau d'évènement de la fiche (`src/ui/eventBanner.js`). Galerie des composants rangée par ordre alphabétique.
- **`Tabs`**, les onglets de la fiche : flèches du clavier en plus, et la couronne de lauriers dans `Icon` (`src/ui/tabs.js`).
- **Parcours de la fiche** (onglets, prix, évènement déplié, bande-annonce, lien direct), écrans de la fiche dans `npm run visuel`, et `SEUL=…` pour n'en comparer qu'une partie.
- **Parcours de la barre** (cinémas, menus du téléphone, clavier, barre réduite, types d'évènement) et écrans de la barre dans `npm run visuel`.
- **Parcours des liens de réservation** (`tests/parcours/base.mjs`, fausse base dans le navigateur de test) et cinq écrans de réservation dans `npm run visuel`.

### Supprimé
- Les données de démonstration `FILMS_DATA` et leur repli `ensureFilms` (`src/app/app.js`).

## 2026-12-30

### Ajouté
- **Vue liste** : au clic sur un film, l'affiche du survol disparaît immédiatement (environ 0,4 s auparavant).
- **Vue liste sur la bibliothèque** : les lignes utilisent `ListRow` et les titres de cinéma `SectionLabel` (titres en 600, lignes un peu plus hautes, heures plus grandes sur téléphone). L'affiche glissante du survol est conservée ; `ListRow` ne porte plus sa propre image. L'ancien CSS est supprimé.
- **Messages et chargement sur la bibliothèque** : les messages « rien à afficher » utilisent `EmptyState` (la bobine remplace l'emoji ; « Aucune séance programmée ce jour » passe dans un encart) et le chargement utilise `Skeleton`. L'ancien CSS est supprimé.
- **Le site charge la bibliothèque** : `build_ui.py` inclut les composants listés dans `src/ui/composants.json` (affichage inchangé, page plus lourde d'environ 18 Ko compressés). `npm run visuel` compare 12 écrans à `origin/main`, pixel par pixel.
- **Hint** (`src/ui/hint.*`) : la consigne de réservation de la fiche, avec un pictogramme `ticket` ajouté à `Icon`.
- **InfoField** (`src/ui/infoField.*`) : champ, personne de l'équipe et liste de prix, en un composant à trois variantes.
- **Règles verrouillées** : le lint couvre tout le site et les nouveaux fichiers, refuse les éléments natifs hors de `src/ui/` et tolère l'existant (`design/check_tokens_reference.json`). Sur GitHub, chaque pull request lance aussi les types, les tests et les parcours.
- **Tests de parcours** (`npm run parcours`, `tests/parcours.test.mjs`) : 8 parcours de visiteur (fiche, jour, vue, mois) dans un Chrome sans fenêtre, avec des données et une date fixes, sans accès à Internet. Aucun paquet ajouté.
- **ListRow** (`src/ui/listRow.js`, `.css`, `.md`) : la ligne de la vue liste, affiche au survol. Pas encore utilisée par la page.
- **FilmCard** (`src/ui/filmCard.js`, `.css`, `.md`) : la carte d'un film et ses horaires (`Showtime`). Pas encore utilisée par la page.
- **Skeleton** (`src/ui/skeleton.js`, `.css`, `.md`) : les cartes grisées du chargement. Pas encore utilisé par la page.
- **SectionLabel** (`src/ui/sectionLabel.js`, `.css`, `.md`) : titres de section en trois formes (`filet`, `cinema`, `encart`). Pas encore utilisé par la page.
- **Stepper** (`src/ui/stepper.js`, `.css`, `.md`) : les sélecteurs de date et de mois du site (flèches `Button`, valeur `Menu`), avec leurs mouvements. Pas encore utilisé par la page.
- **SegmentedControl** (`src/ui/segmentedControl.js`, `.css`, `.md`) : les bascules du site (Séances/Évènements, Détaillée/Liste, 1J/7J), construites avec `Button`, avec fond qui glisse, repli texte/icône et apparition selon le contexte. Pas encore utilisé par la page.
- **Garde-fous** : le lint tourne avant chaque commit (`.githooks/pre-commit`, sur le contenu commité) et sur chaque pull request (`.github/workflows/controles.yml`).
- **Lint** : `design/check_tokens.py` contrôle aussi `src/ui/` (couleurs et valeurs en dur, variables inconnues, variables locales non approuvées) ; tests dans `tests/test_check_tokens_ui.py`.
- **Tokens** : échelles réduites. Opacité : 0,45 fondu dans 0,5. Interlettrage : trois valeurs (0,05, 0,08, 0,12 em). Interligne : 1,7 supprimé au profit de 1,5 (`src/ui/tokens.json`).
- **Tokens** : `--sp-*` et `--size-*` fusionnés en une seule échelle `--size-*` (2 à 72 px) ; tailles 36 et 38 px supprimées, et avec elles la taille `sm` de `Button`. Les noms `--size-xs` à `--size-2xl` changent de valeur (`src/ui/tokens.json`, `design/DSDS.md`).
- `Button` : taille `md` à 40 px (44 avant) ; options `compact` (icône seule sur téléphone), `opaque` (fond) et `pressedStyle: 'plein'` (fond doré) ; bouton doré au même texte que les onglets ; texte de `gris` en `--text-2` (`src/ui/button.*`, `src/ui/tokens.json`). Le site n'utilise pas encore le composant.
- **Button**, premier composant de la bibliothèque (`src/ui/button.js`, `button.css`) et sa page d'états (`composants.html`). Pas encore utilisé par la page. 7 variantes (dont `or`, `gris`, `verre`, pour reproduire les boutons du site), 5 tailles (`xs` 32 à `xl` 72 px) ; combinaisons interdites refusées par les types (`tests/types/button_interdits.js`) ; consignes d'usage dans `src/ui/button.md`.
- **Icon** (`src/ui/icon.js`, `icon.md`) : 23 pictogrammes du site demandés par leur nom ; `Button` prend désormais un nom d'icône. Pas encore utilisé par la page.
- **Tag** (`src/ui/tag.js`, `tag.css`, `tag.md`) : étiquette non cliquable, 3 variantes reprises du site. Pas encore utilisé par la page.
- **Showtime** (`src/ui/showtime.js`, `showtime.css`, `showtime.md`) : horaire de séance, variantes `carte` et `pastille`, reprises du site. Pas encore utilisé par la page.
- **EmptyState** (`src/ui/emptyState.js`, `.css`, `.md`) : message quand il n'y a rien à afficher, un seul encart (pictogramme d'`Icon`, bouton facultatif). Pas encore utilisé par la page.
- **Menu** (`src/ui/menu.js`, `.css`, `.md`) : liste de choix sous un bouton, un seul style (choix en doré), utilisable au clavier grâce au `popover` natif. Pas encore utilisé par la page.
- **Pages des composants** : anatomie, mesures et tokens pour Icon, Tag, Showtime, EmptyState et Menu, comme pour Button.
- Règles du design system regroupées dans `design/DSDS.md` (dont la bibliothèque `src/ui/` : tokens d'espacement obligatoires) ; `CLAUDE.md` n'en garde qu'un rappel.
- Page d'essai `design/lab/essai-espacements.html` pour choisir les valeurs d'espacement.
- Espacements de `Tag`, `Showtime`, `Menu`, `EmptyState` et `Button` `xs` passés aux tokens `--sp-*`, avec les valeurs validées sur la page d'essai (écarts de 2 à 4 px avec le site actuel). Restent à décider : `Button` `image` et `or`.
- Nouveaux tokens `--font-body` (police de `Menu`) et `--sp-2xs`, 2 px (décalage du contour de focus de `Menu` et `Button`).
- `Button` et `Showtime` n'ont plus de valeur de design en dur : nouveaux groupes de tokens (tailles, graisses, opacités, interlettrage, interlignes, positions de `Showtime`) et `--font-mono`, aux valeurs actuelles. `Button` sur image passe à 16 px de marge et `Button` doré à 8 px d'écart.
- Même passage aux tokens pour `Menu`, `EmptyState` et les largeurs de `Showtime`, sans changement visuel. Les valeurs propres à `Showtime` et `Menu` sont des variables locales dans leur CSS, pas des tokens.
- Style « billet » de `Showtime` : les quatre teintes de ses dégradés sont des tokens `--billet-*`.
- Copie d'essai (`design/lab/build_apercu.py`) : les boutons du site y prennent l'apparence de `Button`, pour relever les écarts avant migration.
- Vérification des types avec TypeScript 7.1.2, dépendance de développement (`npm run types`, `tools/check_types.mjs`).
- Variables `--sp-*` générées depuis les tokens, pour le code neuf.

### Modifié
- JavaScript sorti de `src/template.html` vers `src/app/`, réinséré au build.
- Tokens déplacés de `design/tokens.json` et `src/tokens.css` vers `src/ui/`.
- `design.html` : la vue « Tokens » devient « Styles » ; une nouvelle vue « Tokens » liste les tokens à plat, et une vue « Composants » affiche la bibliothèque, qui s'ouvre sur un accueil. Les sous-menus « Styles » et « Composants » sont des barres latérales collantes.

## 2026-12-25

### Ajouté

- **Essais de palmarès en halos** (`design/lab/palmares-halos.html`) : la variante retenue pour test (cercles alignés : halo complet pour les récompenses, deux cercles pour les nominations, un pour les sélections) et un essai en podium, sur les données de `fiches.json`. Le podium a ensuite été porté sur le site, avec des réglages propres.
- **Lauriers sur l'onglet « Coulisses »** (`CO_LAURIERS`, SVG maison ; `.co-lauriers`) quand le film lui-même a au moins une récompense ; les nominations, les sélections et les prix passés de l'équipe ne comptent pas.
- **Bouton « Passer l'intro »** (`src/intro.js`, `src/components.css` : `.fn-passer`) : discret, à 64 px du bas et du bord droit de la moitié gauche ; sur mobile, centré à 32 px du bas, le filet de progression remontant à 88 px pour lui laisser la place. Le clic ailleurs, la molette et les touches passent toujours l'intro. L'écran d'arrivée n'est plus masqué aux lecteurs d'écran, puisqu'il porte une commande.
- **Bandeau évènement dans la fiche film** (`src/template.html` : `evEncarts`, `evTexteSeance`, `evEncartHtml` ; `src/components.css` : `.d-ev*`) : avant-première, rencontre, séance spéciale, ou nom du festival, sous le titre, avec date, heure et salle. Replié par défaut ; déplié, il donne l'invité, le texte de la séance et les autres dates. Flèche vers le bas fermé, vers le haut ouvert. Il suit le filtre cinéma et vaut pour toute fiche, qu'on vienne des séances ou des évènements. Les horaires, eux, n'ont pas de style propre : un contour les distinguant a été essayé puis retiré, il passait pour un style par défaut quand toutes les séances relevaient du même évènement.
  - Une description qui n'est que le synopsis recopié par la salle est écartée, par mots-clés (`evTexteSeance`) : un texte de séance tourné autrement pourrait l'être aussi.
  - Le bandeau peut annoncer une séance absente de « Prochaines séances », quand le programme ne la porte pas encore.
- **Liste noire des mentions vides** (`data/mentions-vides.txt` ; `evLireMentions`, `evMentionUtile`) : « Séance présentée » et équivalents ne s'affichent plus ; sans autre détail, le bandeau n'est pas dépliable. Un terme par ligne, lu au chargement : en ajouter un ne demande aucun build. Seule la mention entière est écartée.
- **Bouton « Voir les passés (n) »** à côté du titre de la liste des évènements : il les rappelle, grisés, et redevient masquant au changement de mois ou d'onglet.
- **Affiche au survol de la liste des évènements** : même effet qu'en vue Liste des séances. Désactivé sur écran tactile ; transitions coupées en mouvement réduit (aux deux endroits).
- **Maquette des trois versions de l'encart évènement** (`design/lab/encart-evenement.html`) : la version « bandeau » a été retenue.
- **Onglet « Coulisses » des fiches film** (`src/template.html` : `ajouterCoulisses` ; `src/components.css` : `.co-*`) : à côté de « Séances », l'équipe (autres films, prix passés), le palmarès (totaux, 10 lignes puis tout) et « Genèse et tournage » en un bloc de texte. Un film sans contenu garde sa fiche d'avant.
- **`fiches.json`**, régénéré à chaque run du scraper (`.github/workflows/scraper.yml`) par `scripts/essai_fiches.py --wikipedia`. Aucune écriture en base ; la version committée sert de repli, et une anomalie ouvre l'issue « [fiches] Contrôle en échec ».
- **Essai fiches, qualité** : prix passés rattachés à un film, mots conservés dans les textes Wikipédia, noms en alphabet latin, films non sortis exclus.
- **Essai « équipe, palmarès, tournage »** (`scripts/essai_fiches.py`, `.github/workflows/essai-fiches.yml`) : Wikidata, TMDB et Wikipédia FR, sans appel à un modèle et sans écriture en base. Contrôles de lisibilité, repli sur la version précédente, films témoins, issue GitHub en cas d'échec. Lancement manuel seulement ; le site ne change pas.
- **Prototype de fiche « en savoir plus »** (`design/lab/fiche-film.html`) : trois variantes du sélecteur, contenu de démonstration.
- **Contrôle des fiches** (`tools/controle_fiches.py`) : doublons probables, fiches sans affiche ou synopsis, réalisateurs discordants. Lecture seule, lancé à la fin de chaque run du scraper (`.github/workflows/scraper.yml`) sans le faire échouer.
- **Routine de fin d'échange** (`CLAUDE.md`).

### Modifié

- **Fiche film : les pastilles de genre passent sous le synopsis** (`src/template.html`, `.d-genres`, `.d-synopsis`).
- **Coulisses : transition douce entre les films et les récompenses d'une personne** (`coBascule`) : fondu à l'aller comme au retour, et la suite de la liste glisse vers sa place. `transform` et `opacity` seulement, API native ; instantané si le mouvement est réduit.
- **Fiche film : horaires sans contour au repos, 2 px de plus en haut et en bas** (`.d-chip`) ; la note IMDb n'est plus affichée ; le type d'évènement passe de 10 à 12 px.
- **Podium du palmarès : le dessus de la marche « sélection » est plus fuyant** (10 px → 24 px de retrait, `.co-marche.sel .co-dessus`), et celui de la marche « nomination » aussi (16 px).
- **Coulisses, palmarès de l'équipe** (`scripts/essai_fiches.py` : `prix_passes` ; `coOeuvre`) : deux colonnes par personne (nom et total des récompenses à gauche, ses films à droite) ; le total ouvre, à la place des films, une liste titrée par film, « 4 récompenses sur Ida, parmi : », avec les 3 prix les plus prestigieux. Les nominations sont désormais collectées et ne s'affichent que pour un film sans récompense. Contrat C6 modifié ; `fiches.json` recalculé.
- **Coulisses, palmarès du film** (`coGroupes`, `.co-podium`, `.co-ceremonie`) : les totaux deviennent un podium dans le même ordre, avec une couronne de lauriers gravée sur la marche des récompenses (`coPodium`) ; les lignes sont groupées par cérémonie, chaque catégorie portant son type (lauréat, nomination, sélection).
- **Fiche film, or clair** (`--gold-light`) : les dates des séances, la consigne de réservation et les titres de l'onglet Coulisses (ces derniers passent en Riegraf, de 12 à 20 px, sans capitales, avec le nouveau token `--fs-title`). Les chiffres du palmarès passent de 24 à 32 px (`--fs-figure`). Les dates commencent par une majuscule, y compris dans le bandeau évènement.
- **« Genèse et tournage » en un seul bloc** (`coTournage`) : le découpage en cartes de 230 signes coupait anecdotes et citations au milieu. Les flèches et le défilement horizontal disparaissent.
- **Évènements passés masqués** (`evPasse`, `evTogglePasses`) : la liste et la sélection du mois ne montrent plus que l'à-venir. Passé = dernière date connue (dans la salle filtrée) antérieure à aujourd'hui, heure locale.
- **Évènement réduit à un film** (`evFilmSeul`, `evFicheSansSeance`, `evSeancesHtml`) : le clic ouvre directement la fiche du film au lieu du détail de l'évènement. Un film absent du programme a aussi sa fiche, construite depuis la base (les évènements chargent désormais la fiche complète du film lié) ou, à défaut, depuis l'affiche et le texte de l'évènement, avec les horaires annoncés, « Séance à venir » ou « Séance passée ».
- **Nouvelle façon de lier un film à TMDB : le réalisateur fait foi** (`scraper.py` : `_tmdb_search`, `_realisateur_concorde`, `_enrich_omdb_fallback`, `groupes_par_film`).
  - **Pourquoi** : la recherche se faisait sur le titre (et l'année quand la source la donne) et prenait le premier résultat, donc l'homonyme le plus en vue. Au 25 déc., 10 des 113 fiches à l'affiche étaient liées à un autre film (affiche, synopsis, note) : « Le Procès » de Kai Stänicke affiché comme celui de Welles, « L'Aurore » de Murnau liée à un film de 2015, « Tiger », « Okinawa »… Une fiche fausse n'est jamais réécrite par le scraper : il a fallu les supprimer.
  - **Comment** : quand le cinéma donne un réalisateur, les premiers résultats du titre (avec puis sans année) sont passés en revue, et seul un film de ce réalisateur est retenu. La comparaison ignore la casse et les accents, admet l'ordre nom/prénom inversé et les translittérations ; un prénom commun ne suffit pas. La recherche OMDb de secours applique la même règle.
  - **Deux recours quand le titre français ne donne rien** : le titre original publié par le Comoedia (« Der Heimatlose »), puis la filmographie du réalisateur, retenue seulement si un unique film tombe entre deux ans avant et un an après l'année de sortie, avec la même durée à 4 minutes près (`_tmdb_par_realisateur`).
  - **Correspondance manuelle** : colonne `tmdb_id` dans `data/corrections-films.csv` (le nombre de l'URL TMDB). Elle complète aussi une fiche restée vide. Première entrée : « Un été en hiver ».
  - **Sans concordance** : la fiche reste sans métadonnées, une fiche vide valant mieux qu'une fausse. Sans réalisateur à la source, le comportement est inchangé (premier résultat).
  - **Entre salles** : deux homonymes ne partagent plus leur enrichissement.
- **Source Comoedia : le site du cinéma, le PDF en secours** (`scraper.py` : `scrape_comoedia_site`, `comoedia_films_from_api`) : titres canoniques, réalisateur, durée et séances sur 10 semaines. La grille PDF écrivait « tomber comme de la foudre » : TMDB ne trouvait rien et le film avait deux fiches. Correction ajoutée aussi pour le repli (`data/corrections-films.csv`).
- **Films à années divergentes** (`scraper.py` : `upsert_all_to_supabase`) : même titre et même réalisateur → une seule fiche (« Mysterious Skin » 2004 / 2026).

### Corrigé

- **Fiche film : horaires réservables et non réservables alignés** : « VF » avait une case de 42 px sur les seules pastilles réservables (`a.d-chip.resa .dc-swap`), ce qui décalait Lumière par rapport au Comoedia.
- **Coulisses, largeur inégale des paragraphes** : le `text-wrap` hérité du body coupait certaines lignes bien avant le bord (`.co-bloc`). Le détail d'une ligne de palmarès passe aussi sous l'étiquette, sur toute la largeur.
- **Pastilles d'horaire sur grand écran** : le texte est centré dans la pastille de 140 px de la grille, au lieu de laisser un vide à droite.
- **Affiche répétée trois fois** dans le détail d'un évènement réduit à un film.
- **Fiche film sous filtre cinéma** : elle montre la salle filtrée, et non la première salle trouvée (`openFilm`).
- **Fiches restées vides** (`scraper.py` : `_champs_a_completer`) : une fiche existante reçoit désormais affiche, synopsis, note, casting et genres manquants (« Le Dîner de cons », « Hugo Cabret »). Rien n'est écrasé, et rien n'est copié si les `imdb_id` diffèrent.
- **PDF Comoedia : colonne vide entre les titres et les jours** (`scraper.py` : `clean_pdf_table`) : la colonne des titres était supposée juste avant le premier jour, d'où 0 film extrait et un run en échec (sortie 4) le 23 déc. C'est désormais la colonne la plus remplie avant les jours. PDF du 23 déc. : 18 films, 293 séances.
- **Versions VF/VOST d'un même film** (`scraper.py` : `clean_pdf_table`) : les libellés écrits dans les cases horaires sont lus, au lieu de tout classer VF.
- **Test des dates dépendant du jour d'exécution** (`tests/test_comoedia_pdf.py`) : la date du jour est figée.
- **Faux refus du hook `pre-push`** (`.githooks/pre-push`) : sous un git Intel, le `python3` système plante et le hook annonçait à tort un changelog des tokens en retard. Il choisit un Python qui démarre et affiche l'erreur réelle.

## 2026-12-07

### Corrigé

- **Scraper Lumière adapté à la refonte de cinemas-lumiere.com** (`scraper.py` : `scrape_lumiere`, `_lumiere_parse_schedule_td`, `parse_lumiere_film_detail`) : le site est sorti de maintenance avec un nouveau HTML (Tailwind) et des URLs sans `.html`. L'ancienne URL du calendrier redirige en 301 **en perdant `?week=`** (chaque semaine rendait la même page) et les classes `days` / `cinema` / `movie` / `session` / `version` ont disparu : 0 film extrait, le run vivait sur le repli PDF (sans version ni lien de réservation). La grille se lit désormais via `scope="rowgroup|row"`, `<span class="group/screening">` et `<time datetime>` ; la fiche film via les `<li><strong>Libellé :</strong>`. Semaine du 2 déc. : 33 films, 311 séances, liens cotecine par séance. Certaines fiches de reprises (classiques, jeune public) répondent 404 côté site : leurs séances sont gardées, sans enrichissement.
- **Événements Lumière adaptés à la même refonte** (`scraper.py` : `scrape_lumiere_events`, `lumiere_event_from_row`, `_lumiere_row_films`) : `/evenement` et `/rendez-vous` (sans `.html`) ; un bloc `<section>` par événement au lieu d'une ligne `<tr>` ; liens films `/film/<slug>`, liens événement `/evenement-<slug>`, italique en `<i>`. L'ancien format reste lu (fixtures de `tests/test_events.py`). Le nom d'un rendez-vous récurrent se lit désormais dans son préfixe en gras (« Le musée fait son cinéma »), le lien ne disant plus que « En savoir plus ». Ces pages détail répondent 404 côté site : `source_url` retombe alors sur la page liste plutôt que sur un lien mort. 7 déc. : 20 événements (0 avant).
- **Tests** (`tests/test_lumiere_site.py`) : grille (salle, lien et version par séance, séance passée sans lien, URL sans `.html`), fiche film, et événements (bloc `<section>`, rendez-vous nommé par son préfixe, lien détail mort).

## 2026-11-02

### Ajouté

- **Repli PDF pour les Cinémas Lumière** (`scraper.py` : `scrape_lumiere_pdf`, `parse_lumiere_pdf`) : quand le site ne rend aucun film, le run lit le programme hebdo publié par l'Institut Lumière (`programme-cinemas-lumiere.pdf`). La grille de la page 2 est lue sans position codée en dur : la colonne du titre est celle qui précède « Mercredi », la salle se lit sur les lignes « LUMIÈRE terreaux / bellecour / fourmi », mois et année se déduisent du numéro du mercredi. Numéro du 28 oct. : 34 films, 316 séances. Limites : ni version (VF par défaut, comme côté front) ni lien de réservation, ni fiche détaillée — l'enrichissement TMDB complète. Ignoré avec `--lumiere-week`.
- **Reconduction des films Lumière du run précédent** (`scraper.py` : `lumiere_depuis_repli`) : si ni le site ni le PDF ne donnent rien, les films Lumière de `programme.json` sont reconduits au lieu d'être effacés du site de secours. Supabase n'était pas exposé (upsert sans purge).
- **Tests** (`tests/test_lumiere_repli.py`) : grille PDF (salle, titre sur deux lignes, même titre dans deux salles, mercredi du mois précédent) et repli JSON.

### Corrigé

- **Séances Lumière absentes depuis la maintenance de cinemas-lumiere.com** : le calendrier général répond 404 et toutes les pages affichent « Site temporairement indisponible ». Le scraper HTML lui-même n'est pas en cause et reprendra la main dès la fin de la maintenance.

## 2026-09-20

### Ajouté

- **Inspecteur de PDF Comoedia** (`tools/inspect_pdf_comoedia.py`) : montre la structure d'un numéro — rubriques, renvois de notes, géométrie des colonnes de la page éditoriale — là où le scraper ne dit que « 0 film ». L'éditeur du cinéma refait sa maquette sans préavis ; le diagnostic coûtait jusqu'ici une session d'inspection à la main. Lecture seule, aucun effet de bord.
- **Exploration du gabarit de septembre 2026** (`docs/explorations/comoedia-gabarit-septembre-2026.md`) : inventaire mesuré de ce que la nouvelle maquette expose et que le parsing jette — rubrique du film (`LES SORTIES` / `EN SALLE` / `ÉVÈNEMENTS`), renvois de notes par séance (12 sur 271), qualificatifs tronqués par `detect_version()`, fiche éditoriale de la page 1. Constat le plus net : l'accessibilité (`ST-SME` au Comoedia, `ST,OCAP,VI` au Zola — 11 séances sur 14 dans l'échantillon) arrive déjà par deux sources et se perd au même étranglement. Cinq pistes chiffrées, une recommandation d'ordre, et une règle préalable : tout champ tiré du PDF reste facultatif et ne doit jamais faire échouer un run, sous peine de convertir un bonus en panne. Document d'exploration — n'engage aucun développement.

### Modifié

- **Doc d'architecture — la nature du PDF Comoedia** (`docs/architecture/pipeline.md`) : nouvelle section « tout est trouvé, rien n'est indexé ». Deux refontes en quatre mois, mesurées sur les numéros du 26 août et du 16 septembre : le tableau passe de la page 1 à la page 2, l'entête s'abrège, le séparateur d'heure change, une colonne de garde décale le titre. D'où la règle de conception du parser, jusque-là implicite dans le code : **aucune position n'est codée en dur, chacune est déduite d'un repère du document** — la page est celle qui porte des jours, la colonne du titre celle qui précède le premier jour, les jours se lisent en toutes lettres ou abrégés. La mention « du … au … » de couverture est absente des deux numéros : le numéro du jour dans l'entête est aujourd'hui le chemin normal, plus un repli. Précisé aussi que la **page éditoriale n'est pas parsée** — seule la grille horaire l'est.

### Corrigé

- **PDF Comoedia : le nouveau gabarit de septembre 2026 n'était plus lu** (`scraper.py`) — le workflow sortait en **code 4**, le garde-fou asymétrique constatant que Lumière avait publié la semaine alors que Comoedia y était absent. Le PDF était bien trouvé et téléchargé : c'est le parsing qui rendait 0 film. Trois changements de gabarit simultanés, chacun suffisant à lui seul pour tout perdre :
  - **Entête abrégée** : `MER 16` au lieu de `MERCREDI. 26`. `_is_day_header_row()` n'acceptait que les noms complets, donc le vrai tableau (page 2, 23 lignes) était rejeté et le repli `extract_text()` prenait la main — or ce repli agrège l'entête en **une seule cellule**, et la détection d'entête de `clean_pdf_table()` compte les *cellules* portant un jour : elle n'en trouvait qu'une, d'où « Aucun entête de jours trouvé ». Les abréviations valident désormais l'entête, cherchées sur un **mot entier** (sinon « mars » passerait pour un mardi).
  - **Heures en `:`** : `20:30` au lieu de `20h00`. Les deux séparateurs sont acceptés, y compris pour décoller les chiffres de note de bas de page (`20:301` → `20:30`, et non 20:30 plus une séance à 1 h).
  - **Une colonne de garde en tête de ligne**, portant la rubrique écrite à la verticale (`LES SORTIES`, extraite `SEITROS SEL`) : le titre est en col 1, plus en col 0. La colonne du titre est maintenant **déduite** — celle qui précède la première colonne de jour — ce qui vaut avec ou sans colonne de garde plutôt que de coder en dur le nouvel index.
  - L'inférence de semaine lit aussi le numéro du jour dans une **abréviation** (`MER 16`) : le nouveau PDF ne porte plus de plage « du … au … » lisible en couverture, et sans ce numéro les dates retombaient sur la semaine courante.
  - Vérifié sur les deux gabarits : 22 films sur le PDF du 16 septembre (0 avant), et sortie **identique au bit** sur celui du 26 août.
- **Tests du tableau PDF** (`tests/test_comoedia_pdf.py`) : les deux gabarits sont verrouillés, entête, heures, colonne de garde et refus d'une ligne de prose. Le parsing du PDF est le seul maillon que le garde-fou puisse casser en silence — l'éditeur du cinéma refait sa maquette sans préavis.

## 2026-08-28

### Ajouté

- **Combustion « film brûlé » d'une affiche** (`src/brulure.js`, `design/lab/brulure.html`) : le pendant de `cloth.js` — celui-ci fait apparaître, celui-là fait **disparaître**. L'affiche n'est pas escamotée, elle est consumée : un front de flamme la traverse en laissant un liseré carbonisé, un ourlet incandescent et une image roussie, et les bords se contractent sous la chaleur. Shader WebGL2 écrit à la main, aucune dépendance.
  - **Un champ d'ordre de combustion**, pas un masque animé. `ordre(p)` dit *quand* chaque point brûle ; il est FIXE, c'est un seuil qui monte et le traverse. Un point brûlé ne repousse donc jamais, et un scrub en arrière est exactement réversible.
  - **Les bords se contractent** parce que la matière chaude recule le long du gradient du champ, qui pointe à l'opposé du feu. Le recul se règle en *fraction* de la zone chaude et non en absolu : en absolu il comprime la matière d'un facteur `recul/largeur`, et un réglage anodin (0,10 contre 0,12) l'écrase à 17 % de sa longueur — le liseré se réduit alors à un cheveu et le film part en fils.
  - **Largeurs de bandes en unités de CARTE**, pas en unités de champ, converties par la pente du champ (`fwidth` au fragment, différences finies au sommet). Sans cette conversion la pente varie du simple au triple selon que le bruit domine ou non, et le liseré se réduit à un trait là où le front est raide. C'est ce qui sépare une brûlure d'un masque animé — et c'est aussi ce qui fait qu'un même réglage tient de la vignette d'éventail à l'écran entier.
  - **Le champ est ramené à [0,1] par des bornes mesurées** (`bornesChamp()`, 41×41 évaluations à chaque `regler()`) : la source est un minimum doux entre deux distances dont les maxima ne sont pas au même endroit, son maximum réel n'a pas de forme close. Sans cette mesure, déplacer le foyer re-chronométrait toute l'animation en douce.
  - **Aucun temps mort aux deux bouts**, vérifié en mesurant l'aire survivante : elle décroît de 100 % à 0 sur toute la course. Les bandes s'allument sur les premiers pour-cent (plutôt que de faire partir le seuil bien plus bas), la borne haute est serrée au maximum réel du champ (18 % de vide en fin de course, sinon), et un rideau sur le dernier dixième garantit qu'il ne reste pas un confetti.
  - **Le rendu photographique tient à quatre choses**, et aucune n'est un réglage de couleur. Sans elles l'effet vire au pixel art :
    - **L'émulsion cuite BLANCHIT** avant de partir (bande `cloque`). C'est ce qui sépare le film du papier : le papier fonce en roussissant, la gélatine se décolore et vire au laiteux, plus claire que l'image. C'est la zone la plus large des références, et c'est elle qui fait que la brûlure se détache en faible contraste au lieu de trancher sur une image restée saturée.
    - **Le sommet travaille sur le champ LISSE, jamais sur le champ bruité.** Le bruit y entrait par deux portes : `normalize(gradient)` bascule de sens d'un sommet à l'autre près des extrema locaux du Worley — deux voisins reculaient dans des directions opposées et le maillage se déchirait en éclats de verre à arêtes droites — et la chaleur, donc les normales, variaient plus vite que la maille. Bénéfice annexe : plus un seul Worley au sommet.
    - **Worley assemblé au minimum DOUX.** Le F1 classique porte une arête sur chaque frontière de cellule ; ce pli de gradient se lisait comme un réseau de polygones dès qu'on éclairait la surface. Même coût.
    - **Aucun créneau, aucun `step`.** L'ourlet est une gaussienne, la cendre une rampe, les mouchetures des disques doux — le `step` sur grille donnait littéralement des pixels carrés. L'ourlet *remplace* la matière avant d'ajouter sa lueur : purement additif sur une émulsion blanchie, il saturait à blanc et cernait la brûlure d'un néon.
  - **La matière brûlée est une MATIÈRE, pas un trou.** Derrière le front il y a un dépôt de résine figée, boursouflé et vitrifié ; le trou ne vient qu'après, quand ce charbon a fini de se consumer. Le modèle vient de la littérature (voir `docs/` de la PR) :
    - **Le chemin colorimétrique** est celui mesuré sur la cellulose chauffée : L\* décroît de façon monotone pendant que a\* et b\* montent — clair → jaune → ambre → brun rouge → noir, dans cet ordre et sans raccourci. Une rampe à quatre arrêts, pas un dégradé à deux teintes : c'est pour ça qu'un simple mix rouge/jaune ne ressemble jamais à une brûlure, il saute la moitié du trajet.
    - **Les bulles suivent la dévolatilisation des polymères fondus** : elles nucléent, grossissent et *coalescent* tant qu'elles restent au chaud, donc leur taille suit l'ancienneté de la brûlure — le front n'a que des piqûres. Et une macro-bulle grossit en avalant les micro-bulles nées autour d'elle (« blister-promoted bubble growth »), d'où deux échelles et des grappes plutôt qu'un semis. Chaque bulle tire son propre rayon : sans ça, on obtient du papier bulle. Une part d'entre elles a **crevé** et laisse un cratère.
    - **Chaque bulle a sa chronologie** : elle nucléé à sa propre dose, se déforme en grossissant (le plan est distordu avant échantillonnage, d'une amplitude qui croît avec la dose), sa paroi s'amincit, puis elle **rompt** — dôme, cratère, trou traversant. La matière finit en dentelle percée avant de céder. Sans ce dernier passage les bulles restent des grumeaux dans une pâte : elles grossissent sans jamais devenir autre chose. Le seuil de rupture est propre à chaque bulle, sinon tout le champ respire d'un bloc.
    - **Les bulles sont des VIDES**, sombres, sans couleur propre. Une bulle claire se lit comme une perle *posée* sur la matière — un objet éclairé, pas un creux — et c'était le premier responsable de l'air « rendu 3D ».
    - **Grain de la matière**, à deux échelles : des taches (le feu ne mord pas uniformément, la fibre est inégale) et une granulation fine (la suie se dépose par paquets). Il module la **dose en amont**, donc la couleur, la taille des bulles et le percement en héritent tous — teinter après coup ne suffit pas, il faut que l'irrégularité entre dans le modèle. Il hache aussi le spéculaire, dont l'exposant a été abaissé : un reflet analytique sur une normale lisse produit une tache parfaite et continue, signature même d'une surface calculée ; toute vraie surface éclate ses reflets en pointillé. **Bruit interpolé et non hash sur grille** — le hash pose des carrés, et à la taille réelle d'une carte d'éventail (170 px) sa cellule tombe sous le pixel : il crépiterait au lieu de granuler.
    - **Intumescence** : les gaz de pyrolyse restent pris dans un charbon visqueux et le soulèvent. La matière brûlée gonfle en bourrelet au lieu de rester plate — c'est le mécanisme des peintures intumescentes.
    - **Craquelures** sur les parois minces entre les vides, là où un charbon se fend réellement. F2 − F1 du Worley s'y annule exactement.
    - **Vernis** : la résine figée est brillante là où l'affiche est mate, et ce seul contraste la fait lire comme un dépôt en relief plutôt qu'une zone repeinte.
  - **Le relief des bulles est calculé au FRAGMENT**, avec le gradient analytique du Worley (F1 est une distance, son gradient est le vecteur unitaire qui s'éloigne du germe — donc gratuit). Une bulle fait deux à huit pixels contre trente pour une maille : la mettre dans la géométrie demanderait une grille cent fois plus fine, pour un relief qu'on ne perçoit que par sa brillance.
  - **L'épaisseur du dépôt varie** : à épaisseur constante la brûlure se lit comme un beignet, un anneau régulier au contour bien rond. C'est aussi cette variation qui déchiquette le bord du trou, gratuitement.
  - **La métrique du champ vient du sommet, plus de `fwidth`.** C'est la pente du champ qui convertit un écart au seuil en distance de carte. Mesurée au fragment par `fwidth`, elle héritait de la déformation du maillage : le retrait comprime la maille, donc la dérivée d'écran de `vUv` **saute d'un triangle au suivant**, et le moindre seuil net — la perforation des bulles au premier chef — redessinait la tessellation en marches d'escalier. Calculée au sommet sur le champ lisse et interpolée, elle varie continûment. Corriger la cause a rendu 64, 96 et 160 subdivisions indiscernables jusqu'à 1400 px de canvas, là où monter la finesse du maillage n'avait fait que réduire la taille des marches pour 2,5 fois le coût.
  - **Repli de la feuille.** On saisit le bord bas de l'affiche et on le rabat sur le bord haut, d'un mouvement ample. Modélisé comme une pliure de **rayon fini** et non comme une charnière : la feuille roule sur un arc de cercle puis la partie libre repart droite, tangente à cet arc. Deux propriétés en découlent, et ce sont les deux qui comptent — c'est **développable** (chaque point garde son abscisse curviligne, le papier ne s'étire nulle part, là où une charnière nue le ferait paraître élastique), et le rayon *est* l'ampleur du geste. À 180° le bord bas s'arrête à πR du bord haut : le rouleau consomme du papier, c'est juste.
    - Passé 90°, c'est le **revers** du papier qui fait face, sans image — sans quoi le rabat montre l'affiche à l'endroit et le pli se lit comme un simple glissement.
    - Un **basculement de la scène** accompagne le repli. Vu de face, un pli à 90° se projette sur une ligne : géométriquement juste et parfaitement illisible, le geste ne se lit plus que comme un recadrage par le bas. C'est le basculement qui donne au rabat une surface visible, donc son amplitude perçue.
    - Vérifié qu'au débordement par défaut (1,20) la silhouette ne touche jamais le bord du canvas pendant le mouvement : le rabat n'est pas rogné.
  - **`combustion`, maître de la brûlure.** À 0 le seuil ne quitte jamais son plancher : rien ne brûle, la carte ne fait que se replier. C'est le seul moyen d'éteindre le feu — utile en production pour une sortie qui ne serait qu'un repli, et indispensable au labo, où l'on ne peut juger un geste qu'en isolant l'autre.
  - **Palette désaturée** et irisation ramenée au minimum : la palette cosinus parcourt toutes les teintes, verts et magentas compris, qui ne sont dans aucune des références.
  - **Le collage d'un preset tolère la ponctuation typographique.** macOS substitue les guillemets droits par des « français » dès que la locale l'est, et y colle des espaces insécables : il suffit qu'un preset ait transité par un éditeur, un mail ou une note pour qu'il ne soit plus du JSON, et le message brut (`Unexpected token «`) n'aide personne. La réparation n'intervient qu'**après l'échec d'une lecture stricte** — un preset valide dont une valeur contiendrait des guillemets, comme les clés `_` de commentaire, ne doit surtout pas être réécrit. Le labo signale aussi les réglages **absents** du preset (laissés inchangés), ce qui explique les « ça ne fait pas ce que j'avais enregistré » quand on rejoue un preset antérieur à un paramètre.
  - **Le format suit le preset.** `ratioCadre` était silencieusement écrasé par le format actif : un preset réglé en 16:9 se rejouait en portrait sans rien dire, et toutes les largeurs de bandes — mesurées en hauteur de carte — changeaient de sens sous les pieds de l'utilisateur.
  - **Labo de réglage** (`design/lab/brulure.html`) : mêmes commandes que le labo de pli, plus quatre nuanciers (cendre, braise, halo, cloque), trois formats d'épreuve (affiche, écran 9:16, bandeau 16:9), trois fonds (sombre, clair, damier — un trou ne se juge que sur ce qu'il laisse voir) et une **planche de six poses**, une transition qui détruit se jugeant à l'arrêt. Mesuré : 1,4 ms par image au format affiche, 1,7 ms sur un écran entier — trois Worley par pixel dans la matière brûlée, c'est le poste à surveiller si l'effet passe un jour sur les cinq cartes de l'éventail.
  - `cloth.js` n'est pas touché : il reste l'apparition de l'éventail, en production. Les deux modules partagent la machinerie de courbes, importée et non recopiée.

- **L'écran d'arrivée se consume** (`src/intro.js`, `src/components.css`) : le parti « vibration 2 », retenu au banc (`design/lab/arrivee.html`), passe en production. Il remplace les deux moitiés de l'écran d'arrivée livré le 12 août — l'entraînement des affiches et la sortie.
  - **Les photogrammes ne défilent plus** : ils sont EMPILÉS au même endroit, tremblent ensemble le temps de la transition, et l'opacité bascule d'un coup à mi-parcours. Le tremblement seul ne dirait pas laquelle prend la main — c'est la bascule qui tranche, et elle tombe au milieu du tremblement pour que l'œil ne puisse pas la situer.
  - **La sortie passe du pli à la combustion** (`brulure.js` au lieu de `cloth.js`). ⚠️ Le sens s'inverse : le feu va DANS le sens de la disparition (0 = intact, 1 = plus rien) et se joue par `jouer()`, là où le pli, qui ne sait qu'apparaître, demandait un `figer()` piloté à l'envers de 1 vers 0. Reprendre la boucle du pli donnerait un écran qui se reconstitue.
  - **`ratioCadre` reste hors du préréglage** : réglé en 16:9 au banc, il se calcule au montage depuis la taille réelle du rideau — figé, il déformerait le front de flamme.
  - Les minuteurs de bascule sont purgés à la sortie : la capture est déjà prise, mais leur écran ne sera plus dans le DOM.
  - Le repli de la feuille est désarmé (`repli: 0`) : réglé et disponible dans le module, il ne fait pas partie du parti retenu.
  - Contrat de repli inchangé : sans WebGL ou si la capture échoue, la sortie retombe sur le fondu CSS. `cloth.js` reste en service pour l'éventail des évènements.

## 2026-08-12

### Ajouté

- **L'écran d'arrivée en production** (`src/intro.js`, `src/components.css`, `src/template.html`) : le prototype « la fenêtre » (`design/lab/arrivee.html`, PR #17) devient l'intro du site. Il annonce la semaine programmée, fait défiler trois nouveautés dans une fenêtre fixe (1,2 s de pose, 0,4 s de transition — 4,4 s en tout), puis **s'efface par le pli WebGL** de `cloth.js` en découvrant le site réel.
  - **L'écran occupe le chargement au lieu de s'y ajouter.** Le module tourne en parallèle de `boot()` : quand le pli part, la liste des films est rendue depuis longtemps derrière. C'est le seul intérêt défendable d'un écran qui retient.
  - **Le voile est écrit dans le HTML, pas créé en JS**, et la décision de jouer se prend en synchrone juste en dessous : le créer plus tard laisserait voir un éclair de squelettes.
  - **Quatre raisons de se taire** : écran déjà vu dans la session, arrivée par lien profond *ciblé* (`#/seances` nu ne compte pas — c'est l'état que le site s'écrit à lui-même au boot), `prefers-reduced-motion`, `?intro=0`. `?intro=1` le force. Semaine sans nouveauté → l'écran se saute.
  - **La durée est DÉRIVÉE de la séquence**, jamais réglée à part : sinon un changement de tempo laisse l'écran immobile sur la fin ou coupe une affiche. Moins de trois nouveautés → on en montre autant qu'il y en a, plutôt que de répéter une affiche (une transition entre deux images identiques n'est qu'un scintillement).
  - **Filet à 2,6 s** : passé ce délai sans données, l'écran s'efface sans rien avoir montré. Une intro qui attend le réseau n'est plus une intro.
  - **Le pli de sortie rasterise l'écran à la main** sur un contexte 2D (ni html2canvas ni `<foreignObject>`, qui ne sérialise pas les images distantes). Deux pièges tenus : le dégradé de la ligne de dates est **relu** sur `background-image` (un texte peint par `background-clip:text` a une couleur de remplissage transparente — recopiée telle quelle, la ligne s'effacerait au moment du pli), et chaque affiche est rechargée en mode anonyme (une image affichée sans `crossOrigin` teinte le canvas *même si* le serveur envoie les en-têtes).
  - **Nouveautés de la semaine** : `src/intro.js` pagine `seances` sur deux colonnes pour dater la *première* séance de chaque film — le chargeur du site, filtré `date >= today`, ne peut pas le dire. Exception à I8 documentée dans [Frontend](docs/architecture/frontend.md).
  - **Le flottement de la bande passe de `margin-left` à `translate`** : `transform` est déjà écrit par le JS, les deux longhands se composent, et on ne relance plus la mise en page à chacun des 7 crans.

### Modifié

- **`assets/texture-abstraite-claire-1` : PNG → WebP** — 2 130 Ko → 43 Ko (×50), RMSE 1,1/255 sur une texture lisse où le PNG n'avait rien à défendre. L'écart maximal est de 10/255. Le visuel était sur le chemin critique de la page d'accueil.

## 2026-07-31

### Ajouté

- **Apparition « tissu » des affiches de l'éventail** (`src/cloth.js`, `src/template.html`, `src/components.css`) : à l'arrivée de la sélection Évènements, chaque affiche se déplie comme une étoffe qui se dépose, avec une iridescence qui naît du mouvement et s'éteint quand le tissu se pose. Shader WebGL2 écrit à la main (~500 lignes, aucune dépendance : la scène est un quad texturé, une lib 3D coûterait 150 à 200 Ko pour de la plomberie).
  - Le module se charge en **import dynamique** depuis `index.html` — GitHub Pages publie tout le dépôt, donc pas de marqueur de build à ajouter et un seul fichier source partagé avec le labo.
  - **Repli systématique** : sans WebGL2, sans en-tête CORS sur l'affiche, sous `prefers-reduced-motion` ou si l'import échoue, aucun canvas n'est créé et l'affiche s'affiche normalement. L'effet est un bonus, jamais une condition d'affichage.
  - Le pli respecte le **gabarit** de l'éventail : le quad en prend la forme et c'est la texture qu'on recadre (`cover`, calé en haut), jamais l'inverse.
  - **Déclenché au scroll** : deux conditions cumulées — un premier défilement de l'utilisateur, puis l'éventail dans la bande centrale de la fenêtre (`IntersectionObserver`). La condition de scroll n'est levée d'office que si la page **ne peut pas** défiler, seul cas où l'exiger rendrait les cartes invisibles à jamais.
  - **Un canvas par carte** (≤ 5 contextes WebGL, sous le plafond des navigateurs), placé DANS la carte pour hériter de sa translation et de sa rotation. `profondeurZ` s'étage par rang : les cartes du fond arrivent de plus loin. Cadence des latérales : 1,4 s après le déclenchement, toutes ensemble.
  - **Repli par carte** : une affiche non texturable (ou un contexte refusé) arrive en fondu + montée, au même tempo — l'éventail reste cohérent.
  - **Mois voisins préchargés** : à chaque changement de mois, les affiches des mois adjacents sont résolues en temps mort (`requestIdleCallback`). La passe utilise la même sonde que la substitution, donc elle met les images en cache **et** tranche déjà quelle variante est texturable — arriver sur le mois ne demande plus ni téléchargement ni décision (0 ms mesuré). Mémorisé par mois + périmètre de filtres, la sélection en dépendant.
  - **Variante texturable substituée** : une même affiche existe souvent sous deux URLs — celle du CDN de la salle et la copie rapatriée. La première est privilégiée à l'affichage mais n'a pas toujours d'en-tête CORS ; on bascule alors sur la variante utilisable **pendant l'escamotage**, avant que l'éventail ne se dévoile. Le choix est mémorisé sur l'évènement (`_afficheOk`), sans quoi le moindre re-rendu réécrivait le `src` et perdait la substitution.
  - **Deux réglages selon le geste** (`design/cloth-preset.json`, `design/cloth-preset-mois.json`) : arriver sur le site et changer de mois ne sont pas la même chose. L'ACCUEIL prend son temps et de la profondeur, ne se joue qu'une fois et attend un premier scroll. La NAVIGATION est plus plate (`profondeurZ` nul, `debordement` 1,28 contre 1,8), plus sobre, ses latérales suivent à 120 ms au lieu de 1400, et elle se rejoue à chaque changement de mois sans redemander de scroll — l'utilisateur regarde déjà l'éventail.
  - **Une affiche exploitable au centre** : filet de sécurité si une affiche échappe au rapatriement — la sélection se décale vers la plus proche que le shader sait texturer. Ne s'applique que tant que l'éventail est escamoté (elle appelle `evFanApply`, qui le fait tourner) et se désarme dès que l'utilisateur navigue.
  - **Textures chargées en parallèle et préchauffées** pendant l'escamotage : le montage passe de ~441 ms (chargements en série) à ~165 ms, cartes masquées d'autant moins longtemps.
  - **Jouée une seule fois, au mois d'arrivée** : changer de mois montre les affiches déjà posées, y revenir ne les rejoue pas. Calée sur le mois d'arrivée et non sur la date du jour — `evMois` retombe sur le premier mois disponible quand le mois en cours est vide.

### Ajouté

- **Corrections manuelles de titres** (`data/corrections-films.csv`, `scraper.py`) : un tableur éditable à la main pour les cas qu'aucune règle générique ne peut trancher — un numéro de salle collé au titre par le PDF du Comoedia (« Memento 2 »), un nom de cycle capté comme un film (« Tati au Cinéma ! 2 »).
  - Colonnes : `cinema` (vide = toutes), `titre_source` (tel que scrapé), `titre` (corrigé, vide = inchangé), `imdb_id` (vide = l'association se refait), `ignorer`, `note`.
  - Appliquées **avant l'enrichissement** : corriger le titre suffit donc à relancer la recherche TMDB/OMDb. `titreOriginal` est neutralisé au passage, sans quoi la requête repartirait sur le libellé fautif.
  - Appariement replié sur la casse **et les accents** : le fichier est saisi à la main, exiger « Cinéma » plutôt que « Cinema » ferait échouer la règle en silence.
  - Une règle qui ne correspond plus à rien est **signalée en warning** — sinon le tableur accumule des lignes mortes que personne n'ose retirer.
  - Fichier absent ou illisible ⇒ sans effet : une correction manquante ne doit jamais faire tomber le pipeline. 10 tests (`tests/test_corrections.py`).

### Corrigé

- **Doublons de films dans la liste des séances** (`src/template.html`) : la clé d'upsert des films est `(titre, annee, realisateur)` — quand l'enrichissement résout un candidat différent d'un run à l'autre, une ligne de plus est créée et les séances se rattachent à chacune. D'où « Noise » en triple, « L'Odyssée » de Nolan doublée d'une comédie de 2002, « Eruption » 2026 doublée d'un film de 1977…
  - **Le critère de fusion est le partage de SÉANCES**, plus le réalisateur : ce dernier est précisément le champ que l'enrichissement fait varier, il ne pouvait pas servir de juge. Deux vrais homonymes ne passent jamais dans la même salle au même horaire — ils restent donc distincts, ce que la règle précédente cherchait déjà à préserver, par un moyen moins sûr.
  - **La ligne la plus récente mène la fusion** : quand l'enrichissement hésite entre homonymes, la salle programme la sortie de l'année, pas celle de 1977. Un vrai classique n'a qu'une ligne, la règle ne le concerne jamais. Vérifié : la ligne retenue est la bonne dans les six cas signalés.
  - **Titre canonique** (`titreCanon`) neutralisant ponctuation et chiffres romains : « La Bataille de Gaulle - partie 1 » et « Partie I » faisaient deux items dans la liste tous cinémas. Les parties restent distinctes (I→1, II→2).
  - **Numéro de salle collé au titre** par le PDF du Comoedia (« Lawrence d'Arabie 2 ») : rapproché de la ligne sans le chiffre — mais seulement si elle existe dans la même salle **et** partage une séance, « Evil Dead 2 » étant un vrai titre.
  - **Réconciliation des imdb_id** : une salle qui l'a et une autre qui ne l'a pas produisaient deux clés pour le même film. Propagé quand le titre canonique ne porte qu'un seul identifiant — deux identifiants concurrents signalent un appariement douteux, on ne décide alors rien.
  - Résultat : 79 → 70 films, 56 items dans la liste, **aucun doublon résiduel**.

- **Scroll horizontal pendant l'apparition** (`src/components.css`) : le canvas d'une carte déborde son gabarit et `.main` lève son clip horizontal sur l'onglet Évènements — les cartes d'extrémité sortaient donc de la fenêtre et y ouvraient une barre de défilement. `overflow-x:clip` sur `body` (et non `hidden`, qui ferait de `body` un conteneur de défilement et casserait `position:sticky`). Vérifié à 880 et 1000px : aucun débordement, au repos comme en plein vol.
- **Rectangle blanc en fin d'animation** (`src/template.html`) : `_tissuLacher()` détruisait le contexte WebGL **avant** de retirer le canvas du DOM. Un canvas au contexte perdu se peint vide — d'où une image blanche à la place de l'affiche, le temps d'une frame. L'affiche est désormais rendue d'abord, le canvas détaché ensuite, le contexte libéré en dernier, quand plus rien ne peut le peindre.

- **Doublons d'évènements** (`src/template.html`, `tests/chip_dates.test.mjs`) : Supabase porte plusieurs lignes pour un même évènement — deux cycles à la Fourmi en août, la Biennale en septembre. Deux causes, toutes deux dans `event_dedup_key()` du scraper : la clé s'ancre sur le **mois de début**, qui glisse dès qu'un évènement long traverse un changement de mois (la source rogne le début à aujourd'hui) ; et l'identité vaut le titre du *film* quand il y en a exactement un, sinon celui de l'évènement — deux lignes divergent donc si l'une porte un film et l'autre non.
  - Corrigé **à la lecture** (`dedupeEvents`) : réécrire la clé du scraper orphelinerait chaque ligne déjà en base (upsert `on_conflict="cle"`, aucun nettoyage d'évènements) et dupliquerait la table une fois. Le front fusionne donc les lignes de même type et même titre dont les périodes se chevauchent.
  - **Fusion, pas rejet** : chaque ligne peut détenir des films ou des créneaux que l'autre n'a pas. Période élargie, films et créneaux réunis sans doublon. Vérifié : 31 → 28 évènements, aucun créneau perdu.
  - 5 tests de régression, dont la non-fusion de deux éditions annuelles et de deux types homonymes.
- **Clé d'idempotence des évènements ancrée sur le mois de FIN** (`scraper.py`) : `event_dedup_key()` s'ancrait sur le mois de *début*, que `filter_events_current` rogne à aujourd'hui — un évènement long franchissant un 1er du mois changeait de clé et l'upsert créait une 2e ligne, tous les mois. La date de fin ne bouge pas avec le calendrier. 2 tests de régression.
  - **Migration de l'existant** : `scripts/remigre_cles_evenements.py` recalcule les clés en base, fusionne les lignes qui retombent sur la même (films et créneaux déplacés en respectant les contraintes d'unicité, période élargie, champs comblés) puis supprime les doublons. Simulation par défaut, `--apply` pour écrire. Sans elle, la nouvelle clé ne toucherait que les lignes réécrites au prochain run et laisserait toutes les anciennes en place.
- **Identité de la clé fondée sur le titre, plus sur le film** (`scraper.py`) : `event_dedup_key()` prenait le titre du *film* quand l'évènement en portait exactement un. Or la liste des films grossit d'un run à l'autre — une source finit par rattacher un film à un évènement qui n'en avait aucun, l'identité basculait du titre de l'évènement à celui du film, et une 2e ligne naissait (cas « Résonance — Biennale de Lyon »). `merge_events` ne pouvait rien y faire : il ne déduplique qu'au sein d'un run, jamais contre ce qui est déjà en base. Rapprocher deux sources qui nomment différemment un même film reste son rôle, en amont. 2 tests de régression.
  - La migration `remigre_cles_evenements.py` couvre ce cas sans changement : elle recalcule les clés avec la fonction courante.

### Modifié

- **Affiches de films rapatriées dans Supabase Storage** (`scraper.py`) : `rapatrie_affiches_films()` recopie les affiches dans le bucket `affiches` et réécrit `film["poster"]`, comme le faisait déjà le flux Évènements. Motif devenu bloquant : `cinemas-lumiere.com` ne sert **aucun** en-tête `Access-Control-Allow-Origin`, et une image cross-origin sans cet en-tête ne peut pas devenir une texture WebGL — l'apparition « tissu » était donc désactivée sur la majorité des évènements. L'affiche d'un film **lié à un évènement** est rapatriée elle aussi (dernier chemin de `evAffiche()`).
  - Mutation faite **avant** l'upsert, sur `all_films` : Supabase et le repli `programme.json` reçoivent la même URL, sinon le site marcherait sur une source et pas sur l'autre.
  - Idempotent (nom de fichier = hash de l'URL source), dédupliqué par URL, et **sans perte** : une copie qui échoue laisse l'affiche d'origine. Sans identifiants Supabase, la fonction ne fait rien.
  - **Rattrapage de l'existant** : `scripts/rapatrie_affiches.py` traite les lignes déjà en base (`films.poster`, `evenements.affiche_url`, `evenement_films.affiche_url`) sans re-scraper. Simulation par défaut, `--apply` pour écrire.
- **Format paysage supprimé de l'éventail** (`src/components.css`, `src/template.html`, `src/cloth.js`) : un seul gabarit, le portrait 2:3. Une affiche paysage y est recadrée (`cover`, calée en haut) au lieu d'imposer un cadre horizontal, qui abaissait la carte centrale et déséquilibrait la composition. Règles `.is-paysage`, tokens `--gab-h*` et gabarit `horizontal` retirés.
- **Rayon des cartes de l'éventail** (`src/components.css`, `src/template.html`) : `--radius-lg` → `--radius-md`, et le shader **lit** désormais le rayon calculé de la carte au lieu de le porter en dur. Les deux divergeaient (12px en CSS contre l'équivalent de 16px dans le pli) et le coin sautait en fin de vol.
- **Pastille « Sélection » descendue, recouverte par l'éventail** (`src/components.css`) : elle n'est plus un titre posé au-dessus d'un bloc mais le repère que l'animation vient effacer en arrivant. Le retrait de l'éventail laisse la carte centrale couvrir la pastille sans jamais atteindre le résumé.
- **Labo de réglage** (`design/lab/cloth.html`) : banc de réglage à 38 potards autour du module de production lui-même — le transfert vers la prod se fait par un objet de paramètres, jamais par report de code. Scrub image par image, éditeur de courbe de Bézier (anticipation et rebond), comparaison A/B, bascule « affiche centrale seule / les cinq ». Servi par `tools/serve.py` → `/design/lab/cloth.html`.
- **Preset retenu** (`design/cloth-preset.json`) : trace des 38 valeurs réglées.

## 2026-07-29

> **Onglet Évènements — de la maquette figée à la vraie feature.** Les 4 évènements de
> mars codés en dur laissent place à un calendrier prospectif (~5 à 9 semaines) alimenté
> par deux sources, navigable par mois, filtrable par cinéma et par type, avec un niveau
> de détail qui emmène vers la fiche film. Feature **transverse** : nouveau contrat **C5**
> (dict événement), **C4 étendu** (clé `evenements` du repli), 4 tables + un bucket.
> Genèse : *Brief - Onglet Événements* (vault Obsidian, 2026-07-27).

### Ajouté
- **Modèle de données** (`supabase/migrations/005_evenements.sql`) : `evenements`,
  `evenement_films`, `evenement_seances`, `evenement_mois` + bucket `affiches`.
  `evenement_seances` est **dénormalisée** — les scrapers ne ramènent qu'une semaine de
  séances quand les pages événement annoncent jusqu'à ~9 semaines : une FK vers `seances`
  serait insatisfiable pour la majorité des dates affichées. L'événement est autoportant,
  `seance_id`/`film_id` se remplissent au fil des runs. ⚠️ **À appliquer sur Supabase**
  (`python3 scripts/apply_schema.py 005_evenements.sql`).
- **Deux parsers d'événements** (`scraper.py`) : Comoedia via le JSON Gatsby de chaque
  fiche (type étiqueté à la source, liens films `?date=` en clair) et Lumière via
  `evenement.html` + `rendez-vous.html` (préfixe en gras × section `<h2>` ;
  `avant-premieres.html` **jamais** ingérée, périmée). Filtrage du passé à l'ingestion.
- **Dédup inter-sources** `film + type + fenêtre ±14 j` ; titre canonique par priorité de
  source (Lumière > Comoedia > Zola). **Jointure** avec les séances scrapées pour dater
  les événements sans date — jamais d'inférence, et pas de fantôme si rien n'est connu.
- **Résumé du mois** par l'API Claude (Haiku) en segments typés, validés strictement.
  Secret **`ANTHROPIC_API_KEY` optionnel** ajouté à `scraper.yml` : sans lui, le bloc est
  simplement absent (pas de phrase de secours).
- **Onglet niveau 1** (`src/template.html`, `src/components.css`) : résumé multicolore,
  sélection en éventail (3 profondeurs, CSS pur), liste du mois, sélecteur de mois,
  filtre par type (desktop), bouton « Mois suivant ».
- **Niveau 2** : détail d'un évènement dans le panneau existant — pastilles cinéma
  héritant du filtre, liste des films avec leurs dates et **trois états d'affordance**
  (« Détails et séances » / « Séance passée » / « Séances non encore annoncées »).
- **Routing par URL** : `#/seances?…` et `#/evenements?…`, `popstate`, lecture du hash au
  boot. Le retour navigateur ramène de la fiche film au détail d'évènement puis au niveau 1.
- **Tests** — première infrastructure de tests du repo, **sans dépendance** :
  `python3 -m unittest discover -s tests` (34 tests : catégorisation, périodes, dédup,
  jointure, filtrage, résumé) et `node tests/chip_dates.test.mjs` (22 tests sur les
  fonctions pures du front, extraites du bloc `@test-block` de `src/template.html`).

### Modifié
- **`swTab` ne masque plus la barre cinémas** : le filtre cinéma est commun aux deux
  onglets et persiste au basculement (le filtre type et le mois, eux, se réinitialisent).
- **`openFilm` ré-affiche `#sidePanel`** — sans ça, une fiche ouverte depuis l'onglet
  Évènements se rendait dans un conteneur masqué par `swTab('events')`.
- **« Séances de la semaine » → « Prochaines séances »** (`renderDetail`) : la requête est
  `.gte('date', todayISO)` sans borne haute, le libellé devenait faux dès le niveau 2.
- `closeDetail` capture le titre du film fermé avant de remettre l'état à zéro (sinon le
  FLIP de fermeture perd sa cible), et le FLIP est court-circuité pendant une
  restauration depuis l'URL (il mesure une carte qui n'existe pas encore).
- `scripts/apply_schema.py` accepte le nom d'une migration en argument (il ne lisait que
  `001_initial.sql`).
- Doc : `docs/architecture/` (C5, C4 étendu, schéma événements, parsers, routing) et
  `design/DSDS.md` (contrat de composant `ev-` réécrit pour les deux niveaux).

## 2026-07-26

> Passe visuelle sur la **fiche détail** : la vue mobile adopte la grammaire deux blocs
> du desktop et son bloc visuel se réduit en barre au scroll, l'indice de réservation
> devient un vrai composant. Aucun invariant (I1–I8) ni contrat (C1–C4) touché.

### Ajouté
- **Hook `pre-push`** (`.githooks/pre-push`) : refuse le push si `design/tokens-changelog.json` est en
  retard sur l'historique git — la CI ne peut pas le vérifier (checkout superficiel). Neutre sur clone
  superficiel, sans `python3`, ou sur un push de pure suppression. Activation par clone :
  `git config core.hooksPath .githooks`. Procédure documentée dans `CLAUDE.md` § « Avant de pousser ».
- **Galerie : vue « Changelog des tokens »** — bascule Tokens / Changelog en haut de `design.html`
  (vue partageable via `#changelog`). Une entrée par commit ayant touché les tokens : ajouts,
  valeurs modifiées (avant → après), notes d'usage modifiées, suppressions — chaque ligne porte
  la note d'usage du token, comme dans la vue Tokens (pour un token supprimé, la dernière connue ;
  absente sur les deux entrées de bootstrap, où `tokens.json` n'avait pas encore de
  `$description`). Historique **rétroactif complet** depuis la mise en place du design system
  (2026-07-22). Données dans
  `design/tokens-changelog.json`, dérivées de l'historique git par
  `design/build_tokens_changelog.py` et inlinées par `build_gallery.py`.
- **Fiche mobile : le bloc visuel se réduit en barre au scroll** (`.hero-min`). Passé ~48px de
  scroll dans le bloc contenu, le visuel passe de 200px à 56px et devient une barre pleinement
  arrondie : la croix se range à gauche, la bande-annonce à droite, toutes deux à 48px de haut.
  Bascule animée par Motion (ressort), repli CSS si la lib n'est pas chargée ou en
  `prefers-reduced-motion`. Pas de flou sur l'image en V1. (`src/components.css`,
  `src/template.html`)
- **Composant « info réservation » — `.d-resa-info`** : pastille pleine largeur sous le label
  « Séances de la semaine ». Billet **dégradé** (le même SVG que la vue liste, à la place de
  l'aplat) dans une pastille de 40px (desktop) / 56px (mobile), billet inchangé à 24×20 ;
  consigne en `--text-2` suivie de la mention « Ne fonctionne pas sur Comoedia. » en `--text-3`
  italique, à la suite ou en dessous selon la largeur. Texte à `--fs-md` (14px), padding 4px,
  `--radius-pill`, liseré `--border2`. (`src/components.css`, `src/template.html`)
- **Tokens** : `--radius-2xl` = 24px (nouveau pas, blocs de la fiche mobile) et `--overlay-xs`
  = `rgba(255,255,255,.03)` (liseré interne des pastilles sombres). (`design/tokens.json`)

### Modifié
- **Fiche détail mobile alignée sur le desktop** : 8px de padding autour du panneau, blocs
  visuel et contenu en `--radius-2xl` + liseré `--border`, 16px de padding pour le contenu,
  dégradé noir du visuel supprimé. Le bas du bloc contenu ne sort plus de la vue : le panneau
  ne scrolle pas, seul le bloc contenu scrolle en interne. (`src/components.css`)
- **Bouton bande-annonce mobile** : hauteur alignée sur la croix (48px) et 24px de padding
  latéral. Son centrage passe de `transform` à la propriété `translate`, pour que Motion puisse
  écrire dans `transform` sans écraser le centrage. (`src/components.css`)
- **Bloc contenu de la fiche mobile** : `overscroll-behavior:contain` — en butée de scroll, la
  liste derrière la fiche ne défile plus. (`src/components.css`)
- **`--radius-2xl` (40px) renommé en `--radius-3xl`** pour libérer le pas 24px ; les deux blocs
  de la fiche desktop et la transition FLIP suivent. (`design/tokens.json`,
  `src/components.css`, `design/DSDS.md`)
- **Galerie — section Rayons pilotée par les données** : elle listait une échelle codée en dur
  (`sm md lg xl pill`) et manquait déjà `2xl`. Elle suit maintenant `tokens.json`. (`design.html`)

## 2026-07-25

> Refonte de la **fiche détail desktop** (overlay deux blocs, backdrop + bande-annonce,
> images HD, transition FLIP) et assainissement du **parsing des titres Comœdia**.
> Ajout des colonnes `films.backdrop` / `films.trailer` (migration 004) : purement
> additif, ne touche aucun invariant (I1–I8) ni contrat (C1–C4).

### Ajouté
- **Fiche détail desktop en overlay plein écran, deux blocs** : visuel (affiche/backdrop) à
  gauche, détail à droite encadrant le bouton fermer ; coins 40px, liseré `--border`,
  marges/gaps 16px, responsive 3 phases (510px fixe → fill → 820px centré). Mobile inchangé.
  (`src/components.css`, `src/template.html`)
- **Bloc visuel** : backdrop TMDB sinon affiche ; fallback local `assets/visual-fallback.webp`
  (WebP ~17 Ko) + voile 60% ; `onerror` de secours.
- **Bouton bande-annonce** (trailer YouTube via TMDB `/videos`).
- **Transition FLIP liste ⇄ fiche** : l'affiche voyage carte ⇄ bloc visuel (Web Animations
  API, clone unique, rayon 8→40) ; dégradation propre (mobile / `prefers-reduced-motion`).
  (commit `6b4212e`)
- **Tokens** `--radius-2xl` (40px) et `--scrim-lg` (noir 60%). (`design/tokens.json`)
- **Enrichissement backdrop + bande-annonce côté serveur** : `backdrop_path` (w1280) et
  trailer YouTube dans `scraper.py` ; colonnes `films.backdrop` / `films.trailer`
  (`supabase/migrations/004_backdrop_trailer.sql`) + mapping front (`_backdrop` / `_trailer`).
- **Contrats de composants** rédigés dans `design/DSDS.md` (anatomie, états, variantes, a11y,
  do/don't par famille `card-` / `d-` / `compact-` / `ev-`).
- **En-têtes no-cache** sur le serveur de dev (`tools/serve.py`).
- **Groupe de tokens `fontFamily`** (généré en `--font-{clé}`) et premier token
  `--font-display-italic` (Riegraf italique). Fonte `assets/fonts/Riegraf-Italic.otf` +
  `@font-face` italique. (`design/tokens.json`, `design/build_tokens.py`, `src/template.html`)

### Modifié
- **Séparateur « plus de séance aujourd'hui »** : les deux filets et le label capitales
  laissent place à une illustration (`assets/noMoreMovie.png`, 390px de haut, opacité 70%)
  surmontée d'une pilule en Riegraf italique `--fs-2xl`, centrée horizontalement et calée à
  40px du bas du bloc. Libellé « Les films suivants n'ont plus de séance aujourd'hui ».
  Le bloc est collé aux cartes qui l'encadrent (marges négatives annulant le gap de la
  liste). Sous 820px : illustration 220px, label `--fs-lg`.
  (`src/components.css`, `src/template.html`)
- **Séances de la fiche** : nom du cinéma en colonne fixe à gauche + horaires en grille de
  chips à largeur fixe (au lieu de passer sous le nom du cinéma). (`src/components.css`)
- **Images de la fiche en pleine résolution** (`/t/p/original/`) → fin du flou retina/2K ;
  vignettes de liste inchangées (w500). (commit `3ded7ac`, `src/template.html`)
- **Scroll de la liste préservé** à l'ouverture / fermeture d'une fiche. (commit `7931134`)

### Corrigé
- **Titres Comœdia mal parsés** bloquant l'enrichissement TMDB (`scraper.py`, commit `c304955`) :
  marqueur « JP » (Jeune Public) retiré (préfixe / suffixe / ligne isolée), numéros romains
  préservés dans `_titlecase_fr` (« II » ne devient plus « Ii »), note « * » finale retirée,
  aller-retour TMDB pour une note « chiffre isolé » (ex. « Memento 1 » → « Memento »).
- **Backfill `backdrop` / `trailer`** sur les films déjà en base (l'upsert ne remplissait ces
  champs qu'à la création). (commit `8028e76`, `scraper.py`)

## 2026-07-22

> Réintégration d'une **logique de design system** (code-first) + hygiène du dépôt.
> Le retrait de l'enrichissement TMDB **côté client** ne touche aucun invariant (I1–I8)
> ni contrat (C1–C4) : l'enrichissement canonique reste **côté serveur** (`scraper.py`,
> cf. [pipeline](docs/architecture/pipeline.md)). `docs/architecture/` inchangée sur le
> fond — seules les ancres de ligne ont été fiabilisées.

### Ajouté
- **Socle documentaire du design system** : `docs/design-system/STRATEGY.md` (stratégie
  code-first, pont Figma via Tokens Studio sur plan Pro, garde-fous CI/hook) et
  `AUDIT.md` (refacto priorisé). `design/DSDS.md` : convention de nommage des classes
  (3 natures — composant / état / variante ; vocabulaire des préfixes ; dette
  `d-`/`dc-`/`detail-` documentée mais **non renommée**).
- **Règle d'hygiène des dossiers** (`ARCHITECTURE.md` + README du vault Obsidian) :
  lisibilité d'un coup d'œil, *règle de trois* avant de créer un sous-dossier.
- **Regroupement des outils dev** dans `tools/` (`inspect_html.py`, `serve.py`,
  `setup_cron.ai.sh`), racine allégée de 12 → 8 fichiers (commit `52cddcf`).
- **Pipeline de tokens code-first** : `design/tokens.json` (source de vérité DTCG :
  couleurs, échelles typo/rayons, overlays/scrims/neutres, + grille spacing & breakpoints
  en doc-only), `design/build_tokens.py` (→ `src/tokens.css`), `build_ui.py` (assemble
  `src/` → `index.html`, mode `--check` pour la CI).
- **Découpage du frontend en `src/`** : `template.html` + `components.css` + `tokens.css`.
  `index.html` devient un **fichier généré** — garde-fous : bandeau « généré »,
  `.gitattributes` (`linguist-generated`), `build_ui.py --check` branché sur le déploiement Pages.
- **Système d'overlays t-shirt** : `--overlay-*`, `--scrim-*`, `--overlay-gold-*`, mini-ramp
  neutre `--neutral-*`. `docs/design-system/color-mapping.md` (table de mapping) ;
  docs de revue rangées dans `review tech/`.
- **Galerie du design system** (`design.html`) : référence vivante des tokens (couleurs par
  familles, typo, polices, rayons, spacing, breakpoints), valeurs live + notes d'usage.
  Générée par `design/build_gallery.py` (données inlinées, sans `fetch`), relancée par
  `build_ui.py`, `--check` en CI.
- **Règles d'usage des tokens** : une note (`$description`) par token dans `tokens.json`
  (affichée sur la galerie) + `DSDS.md` §2 « Règles d'usage » (familles couleur, a11y,
  anti-patterns) et §3 « Contrats de composants » (à venir).
- **Verrouillage du design system (P3)** : lint `design/check_tokens.py` (refuse couleur brute
  hors allowlist, px de police/rayon non-`var`, spacing hors grille 2px) — branché en **CI**
  (déploiement Pages) et en **hook Claude Code `PostToolUse`** (`.claude/settings.json`,
  `exit 2` → les violations reviennent à l'agent). `CLAUDE.md` : manuel de l'agent (build, règles
  DS, fichiers générés à ne pas éditer). `.claude/settings.json` désormais versionné
  (`.gitignore` : `settings.local.json` reste ignoré).

### Modifié
- **Tokenisation & échelles (`index.html`)** :
  - `:root` consolidé en un seul bloc ; littéraux CSS égaux à un token existant
    remplacés par `var(--…)` ; remplissage des tickets SVG piloté par `--resa-tkt`
    (règle CSS, plus d'attribut `fill`). *(iso-visuel)*
  - **Échelle typo : 19 → 7 tailles** — `10 · 12 · 14 · 16 · 18 · 24 · 38`. *(change le rendu)*
  - **Rayons : ~10 → 4 valeurs** — `4 · 8 · 12 · 16`, + `999px` unique pour pill **et**
    cercle (`50%`, `100px`, `40px` unifiés). `--r` = 8px. *(quasi iso ; `2/3→4`, `6/10→8` volontaires)*
  - **Breakpoints : 5 → 2** — `480` + `820/821` (`400→480`, `600→820`). *(change le rendu tablette)*
- **Ancres de doc fiabilisées** (`docs/architecture/README.md`, `frontend.md`) :
  `index.html:NNN` → ancres de symbole (`loadFromSupabase()`…), stables face au futur build.
- **Couverture des tokens** : valeurs d'échelle (font-size, border-radius) passées en
  `var(--…)` ; couleurs brutes **58 → 11 one-offs** (snapping imperceptible, ≤ .05 alpha) ;
  spacing de rythme calé sur la grille 2px (impairs `3/5/7/9` → pair) — positions
  d'animation et hairlines `1px` préservées. *(changements visuels délibérés mais imperceptibles)*
- **`index.html` désormais généré** (ne plus l'éditer à la main) ; `README.md` gagne une
  section « Build du frontend » ; `docs/architecture/frontend.md` corrigé (n'est plus « sans build »).
- **Clarification des tokens couleur** : `--text-mid`→`--text-2`, `--text-dim`→`--text-3`
  (rampe de prominence) ; `--resa-tkt`→`--gold-light` (famille Marque) ; `--compact-times`
  fondu dans `--neutral-hi`. Familles de la galerie réorganisées (Surfaces / Texte / Bordures /
  Marque / Scrims) ; scrims réduits à `sm/md/xl`.
- **`tools/serve.py` corrigé** : sert la **racine** du dépôt (servait `tools/` après le déplacement).

### Supprimé
- **Enrichissement TMDB côté client** (`index.html`) : `TMDB_KEY` (ancienne clé
  **révoquée**), les 2 `fetch` navigateur et la branche TMDB d'`enrichFilm`. Les
  métadonnées sont déjà produites côté serveur → **aucun changement de rendu** ;
  supprime une cascade de requêtes 401 à chaque chargement **et** la clé du fichier
  public. OMDb (clé démo publique) conservé comme filet d'enrichissement.
- **6 classes CSS mortes** : `.card-actors`, `.card-lang-chip`, `.compact-day-column`,
  `.ctx`, `.ctx-date`, `.m-back`.
- **Tokens couleur retirés** (avec migration) : `--accent`→`--gold`, `--white`→`--text`,
  `--scrim-lg`→`--scrim-md`, `--scrim-2xl`→`--scrim-xl`. *(changements visuels délibérés, imperceptibles)*

## 2026-07-21

> Livraison purement présentationnelle : aucun invariant (I1–I8) ni contrat
> (C1–C4) touché — `docs/architecture/` n'a pas à être répercutée.

### Ajouté
- **Logo SVG + police d'affichage des titres** (`index.html`, `assets/`). Le logo
  texte `CinéIndé Lyon` cède la place à `assets/logo.svg` (rendu en `<img>`,
  hauteur 28 px). Il est agrandi à `scale(1.38)` en haut de page et ramené à
  `scale(1)` à l'état `.scrolled` — animé en **`transform`** et non en `height`,
  pour rester sur le compositeur ; neutralisé sous `prefers-reduced-motion`.
  L'échelle étant relative, le mobile hérite du même ratio sans règle dédiée.
  Les titres de films (`.card-title` en liste, `.d-title` en fiche) passent sur
  **Riegraf** (`@font-face`, `assets/fonts/Riegraf-Bold.otf`), `'Playfair
  Display'` conservé en repli dans la pile `font-family`.
  > ⚠️ **Police en version d'essai (TRIAL)** commitée dans un dépôt **public**
  > servi par GitHub Pages — licence à acquérir. Sans le fichier, le repli
  > Playfair Display s'applique sans rien casser.

### Modifié
- **Header transparent au repos** (`index.html`). Le fond et la bordure basse du
  `.nav-shell` passent de l'aplat permanent à une opacité nulle par défaut, et
  n'apparaissent qu'à l'état `.scrolled`, sur la même courbe que le compactage de
  la toolbar (`.35s cubic-bezier(.33,0,.2,1)`) — fondu et glissement synchronisés.
- **Cartes films — affiche et rythme vertical** (`index.html`). Affiche agrandie
  de 10 % (192×288 → 211×317 px ; colonne de grille et skeleton alignés).
  Espacements du bloc texte repris à **16/8/16/8/16 px** (au-dessus du titre,
  puis entre titre, métadonnées, réalisateur, acteurs et séances) : `.card-header`
  passe en `gap:0` et chaque élément porte sa propre marge. La grille de la carte
  passe en `grid-template-rows:auto 1fr` pour que le surplus de hauteur de
  l'affiche soit absorbé **sous** les séances — sinon les rangées s'étiraient et
  gonflaient l'écart acteurs→séances à 19 px.
- **Tailles de titres** (`index.html`) : −4 px en liste
  (`clamp(24px,calc(4vw - 4px),36px)` — le `calc` garantit le −4 px sur toute la
  plage responsive, pas seulement aux bornes) ; +4 px en fiche détail
  (34→38 px desktop, 32→36 px mobile).
- **Fiche détail — bloc du jour** (`index.html`) : toutes les polices de `.d-day`
  +2 px (libellé du jour, tag cinéma, pastilles horaire et langue).
- **Pastille cinéma active** (`index.html`) : l'effet « verre » (dégradé
  spéculaire, `backdrop-filter`, triple `box-shadow`, liseré clair) est remplacé
  par un **aplat uni `#D0A636`**.
- **Bandeau des cinémas** (`index.html`) : zone réduite de 32 px (`margin:0 16px`).
- **Indice de réservation** (`index.html`) : l'emoji 🎫 cède la place à l'icône
  billet vectorielle du design system (`TICKET_SVG_HINT`, 14 px de haut), alignée
  à gauche du texte.

### Corrigé
- **Séances tronquées sur mobile** (`index.html`). Les deux lignes du bouton
  réservable (`.card-time-btn.resa`) sont positionnées en **absolu** avec des
  `top` calibrés pour la hauteur desktop (64 px) ; sur les 48 px du mobile, la
  mention de version (`VOSTFR`) débordait et se faisait couper par
  l'`overflow:hidden`, sans être centrée. Les `top` sont recalés (11 px / 29 px).
  Sans effet de bord sur l'animation Motion, qui n'anime que `y`/`opacity`.

### Supprimé
- **Repli `prefers-reduced-transparency`** de la pastille active (`index.html`),
  sans objet une fois l'effet verre retiré. Le garder aurait servi `var(--gold)`
  (#c9a84c) — donc une couleur **différente** de `#D0A636` — aux utilisateurs
  ayant réduit la transparence.

## 2026-07-20

> ⚠️ Cette livraison touche **I1**, **I5** et **C3** — la doc `docs/architecture/`
> (frontend, pipeline) reste à répercuter (voir *Exploration — Accès billetterie*
> dans le vault, section « Suite donnée »).

### Ajouté
- **Réservation deep-link billetterie** (`index.html`, `scraper.py`). Le front
  rend le lien `resa_url` de chaque séance (option A « câbler l'existant », cf.
  *Exploration — Accès billetterie*, vault). Deux composants « Réserver » révélés
  au survol : bouton créneau des cartes (l'horaire se réduit et remonte à la
  place de la langue, « Réserver » + billet montent du bas — animé avec **Motion**,
  paquet `motion` chargé en ESM) et pastille de la fiche « Séances de la semaine »
  (bascule langue → billet). Derrière le flag `ENABLE_RESA_LINKS`. **Sécurité**
  (seule défense, aucune CSP posable sur GitHub Pages) : allowlist `https` + hôte
  (`safeResaUrl` au front, `is_valid_resa_url` au scrape — rejette
  `javascript:`/`data:`/hôtes tiers), `rel="noopener noreferrer"`,
  `<meta name="referrer" content="no-referrer">`. Touche **I5**, **C3**.
- **Tri de la liste par proximité de la prochaine séance** + séparateur « Ces
  films n'ont plus de séance aujourd'hui » (`index.html`, `getRowsForDate`,
  `renderFilmsStandard`). Le film dont la prochaine séance est la plus proche de
  l'heure courante remonte en haut ; les films dont toutes les séances du jour
  sont passées sont relégués sous le séparateur.

### Modifié
- **Dédoublonnage des films à la frontière du chargement** (`index.html`,
  `dedupeFilms`). Deux passes : fusion par `(filmGroupKey, cinéma)`, puis
  rattrapage des mauvais appariements imdb_id par `(cinéma, titre normalisé,
  réalisateur compatible)`. Corrige les séances dédoublées (vue « tous ») et les
  films en double (vue filtrée) sans fusionner les homonymes réels (réalisateurs
  différents : *La Chaleur* 1938/2026, *Le Tombeau des lucioles* 1988/2005…).
- **Durcissement du matching film à l'upsert** (`scraper.py`,
  `upsert_all_to_supabase`). Index des films existants par titre normalisé :
  quand l'imdb_id manque (enrichissement intermittent) ou que la clé de repli
  brute dérive (année/réalisateur), on se rattache à la ligne existante au lieu
  d'en créer une nouvelle. Garde-fous anti-homonyme (`_years_close` +
  `_reals_compatible`) + backfill imdb_id. Empêche la ré-apparition des doublons
  et des liens de réservation périmés. Touche **I1**.
- **Repli JSON : strip de `resa_url`** (`index.html`, `loadFromJson`). Le fallback
  ne sert plus de deep-links figés (dont le `D{epoch}` pourrit avec le temps) —
  les séances dégradent en bouton informatif. Touche **I5**.

### Corrigé
- **Parser Lumière : lien de réservation lu au périmètre du `<time>`** et non du
  `<td>` (`scraper.py`, `_lumiere_parse_schedule_td`). Avant, toutes les séances
  d'un jour héritaient du lien de la 1re séance → « séance passée » sur les
  séances suivantes. Spike SP1 : chaque `<a>` cotecine est imbriqué dans son
  `<time>` (275/275) — le fix retire du code.
- **Langue restant en blanc après survol** d'une pastille réservable
  (`index.html`, animation Motion `leave`) : l'opacité de la langue n'était pas
  restaurée à sa valeur de repos (0.5).

### Supprimé
- **État « soon » (rouge/orangé)** retiré du design system (`index.html` :
  `.card-time-btn.soon`, `.d-chip.soon`, `.cw-times .t-soon`). Les séances
  imminentes s'affichent comme les autres.

_Note données (hors code) : nettoyage one-shot des doublons `films` en base
Supabase, 112 → 87 lignes (fusion imdb via `scripts/merge_duplicate_films.py`
puis fusion par titre ; 3 homonymes préservés)._

## 2026-07-10

### Modifié
- **Dédup films par `imdb_id` (identifiant canonique TMDB/OMDb), repli sur la
  clé brute** (`scraper.py`, `upsert_all_to_supabase`). Réécrit l'invariant
  **I1** : deux sources décrivant le même film avec une casse/orthographe/année
  différente créaient jusqu'ici des lignes `films` en double (mesuré : 18 titres
  dédoublés sur ~46, 100 % Comoedia+Lumière). L'`imdb_id` devient la clé de
  dédup primaire ; repli sur `(titre normalisé, annee, realisateur)` quand
  l'id manque. Garde-fou `_years_close` : on ne fusionne sur un imdb_id partagé
  que si les années restent proches (un mauvais match TMDB ne doit pas fusionner
  deux films distincts). Genèse : *Exploration — Dédup inter-sources* (vault
  Obsidian). Touche I1, C2, C3 (`docs/architecture/` mis à jour).
- **Front : regroupement « Tous les cinémas » par `imdbId`** (`index.html`,
  nouveau `filmGroupKey`, utilisé par `getRowsForDate` et `openFilm`). Aligne
  l'affichage sur la dédup back : fusionne les variantes de casse mais **sépare
  les vrais homonymes** (2 imdbId ≠ → 2 cartes, ex. *La Chaleur* 1938 vs 2026).
  Avant, `normalizeTitle` groupait par titre seul et fusionnait à tort les
  homonymes (bug d'affichage latent).

### Ajouté
- **Migration `003_dedup_imdb_id.sql`** : index unique **partiel**
  `films_imdb_id_key` sur `imdb_id` (où non nul) — filet de sécurité DB de la
  dédup I1. ⚠️ À appliquer **après** le script de fusion (l'index échoue tant
  que des doublons subsistent en base).
- **Script `scripts/merge_duplicate_films.py`** : fusion one-shot des films déjà
  dédoublés en base par `imdb_id` (réassigne les séances vers la ligne
  canonique — la plus complète —, supprime les surnuméraires). **Dry-run par
  défaut**, `--apply` pour exécuter, garde-fou `--year-tol`. À lancer sur la
  prod **avant** la migration 003.
- **Le Zola (Villeurbanne) — 5e cinéma de la plateforme** (`scraper.py`,
  `index.html`). Nouveau module `scrape_zola()` : index `/films-a-laffiche/` →
  fiches `/movies/{slug}/` (WordPress rendu serveur, sélecteurs documentés en
  tête du module). ~12 films, horaires en carrousel ~15 jours, liens de
  réservation TicketingCiné par séance (URL stable, pas de token volatil).
  `annee`/`realisateur` volontairement laissés à `None` pour la convergence de
  la clé de dédup (invariant I2) — vérifié sur 4 films partagés Zola↔Lumière
  cette semaine (In Waves, Jim Queen, Disclosure Day, Entroncamento : 1 seule
  ligne `films` chacun après propagation). Flag `--no-zola`. Frontend : pill,
  libellés, section « LE ZOLA », texte à-propos.
- **Garde-fou Comoedia : Zola exclu de la preuve « semaine publiée »**
  (`count_week_seances` : `exclude_slug` → `exclude_slugs` liste). Le Zola
  publie ~15 jours en avance : le compter comme « quelqu'un a publié » aurait
  déclenché des `exit 4` accusant Comoedia à tort (piège B du challenge Zola).
- **Doc d'architecture fonctionnelle** (`docs/architecture/` + `ARCHITECTURE.md`).
  Référence de l'*état stable* du système, organisée en invariants (I1–I8),
  contrats/liants (C1–C4) et variants : hub `docs/architecture/README.md` + 3
  spokes (`pipeline.md`, `frontend.md`, `data-infra.md`). Comble le manque d'une
  vue « comment ça marche maintenant » distincte de la chronologie du CHANGELOG.
  `ARCHITECTURE.md` (racine) sert de point d'entrée. Rédigée d'abord dans le vault
  Obsidian puis rapatriée dans le repo pour être versionnée avec le code (relue
  dans la même PR, pas de dérive entre deux emplacements). La réflexion
  prospective (explorations, challenges) et le process (`Workflow`) restent dans
  le vault.
- **Règle de maintenance de l'architecture** (en tête de ce fichier +
  `ARCHITECTURE.md`) : mettre à jour `docs/architecture/` seulement quand un
  changement touche un invariant/contrat listé, pas à chaque entrée CHANGELOG.

## 2026-07-09

### Modifié
- **Refonte complète de la navigation (barre flottante style Airbnb).**
  (`index.html`, #5)
  - Sélecteur de cinémas en haut : pills scrollables au drag + flèches
    conditionnelles ; se masque au scroll vers le bas, réapparaît vers le haut.
  - Barre flottante regroupant Séances/Évènements, le sélecteur de date et le
    type de vue (Détaillée/Liste). Se **compacte en icônes au scroll** (textes →
    bobine/étincelles/stack/liste) avec une transition fluide (largeur animée +
    fade du strip cinémas), et reste fixe en haut, pleine largeur, avec une
    border-bottom ; le contenu passe dessous.
  - Sélecteur de date : flèches ‹ › conditionnelles regroupées avec le bouton
    date dans un conteneur, apparition/disparition **animée** (largeur + fondu).
    En vue 7J le bouton date reste visible en état **inactif** (ne pilote plus
    l'affichage) mais reste cliquable — y choisir une date **bascule sur la
    vue 1J** au bon jour.
  - Segment 1J/7J : apparition animée via technique grid `0fr` → `1fr` (largeur
    auto exacte + fondu), sans à-coup du conteneur parent.
  - Palette de la barre : fond `#262020`, stroke `#33302E`, stroke des éléments
    actifs `#55473A`.
  - Titre raccourci en « CinéIndé Lyon » ; vue mobile dédiée (logo court, bouton
    « Les cinés », burger, toolbar en icônes).
- **Layout des films en colonne unique centrée** (`index.html`, #5). Le panneau
  détail ne s'ouvre plus par défaut : il n'apparaît qu'à la sélection d'un film.
  Bordure des cartes passée en noir + effet **« spotlight » réactif à la souris**
  au survol (halo `#78695B` diffusé autour du curseur), desktop uniquement.

### Supprimé
- **Colonne détail « Sélectionnez un film » affichée par défaut** (remplacée par
  la colonne de films centrée) et **sous-titre de l'en-tête**. (`index.html`, #5)

## 2026-07-08

### Corrigé
- **Écriture conditionnelle neutralisée par un champ volatil** (`scraper.py`,
  `main` + nouveau `_films_sans_volatiles`). Le champ `resa_url` des séances
  Lumière (lien cotecine) embarque un token horaire que le site régénère à
  chaque fetch : la comparaison `previous == all_films` voyait donc toujours un
  changement et réécrivait/committait `programme.json` à chaque run — le
  bénéfice « runs silencieux » était nul (détecté en run réel : deux runs
  espacés de ~3 h ne différaient QUE par `resa_url`). La détection de changement
  ignore désormais les champs volatils (`VOLATILE_SEANCE_FIELDS`) ; le `resa_url`
  frais reste écrit lors d'une réécriture déclenchée par un vrai changement.

### Modifié
- **Cadence du scraper : passage à un run un jour sur deux**
  (`.github/workflows/scraper.yml`). Remplace les deux crons serrés (mardi 20h +
  mercredi 1h UTC, séparés de 5 h) par un seul `0 20 */2 * *`. Motif : les deux
  runs se chevauchaient sur le même créneau de publication puis laissaient un
  **angle mort de ~6,5 jours** — une publication tardive ou une correction en
  milieu de semaine n'était reprise qu'au mardi suivant. Le run à 20:00 UTC
  couvre la publication du mardi soir (pas de régression de fraîcheur) et reprend
  toute mise à jour sous ≤48 h. Le frontend lisant Supabase en direct, la
  fraîcheur = l'instant d'insertion, pas le commit. (Le workflow est aussi
  renommé « Scraper programme » — nom neutre vis-à-vis de la cadence.)
- **Garde-fou Comoedia rendu asymétrique** (`scraper.py`, fonction `main`). On
  n'échoue (`exit 4`) désormais que si **Lumière a publié la semaine courante
  mais pas Comoedia** — l'asymétrie qui signe une vraie panne du parser Comoedia.
  Si aucune source n'a publié (personne n'a encore mis en ligne), c'est un
  non-événement → pas d'échec. Indispensable pour que la cadence rapprochée ne
  parte pas au rouge avant publication. La présence est lue dans
  Supabase après l'upsert du run. Nouveau helper `count_week_seances(...,
  slug=/exclude_slug=)` factorisant le comptage des séances par semaine.
- **Écriture conditionnelle de `programme.json`** (`scraper.py`, fonction
  `main`). Le fichier n'est réécrit que si la liste des films change réellement.
  Auparavant le champ `generated_at` bougeait à chaque run et forçait un commit
  + un redéploiement GitHub Pages à chaque run inutilement ; les runs sans
  nouveauté sont maintenant totalement silencieux.

### Corrigé
- **Faux échec `exit 4` du scraper chaque semaine (garde-fou Comoedia).** Le
  garde-fou anti-échec silencieux concluait « pipeline Comoedia cassé » dès que
  0 film était scrapé *pendant ce run*. Or le PDF hebdo n'est publié qu'une fois
  par semaine mais le cron tourne 2× (mardi 20h + mercredi 1h UTC) : le second
  run dédupliquait légitimement le PDF déjà traité (« PDF déjà traité — ignoré »)
  et renvoyait 0 film — déclenchant `sys.exit(4)` à tort. Le garde-fou vérifie
  désormais le **vrai** critère de santé : la semaine courante a-t-elle des
  séances Comoedia *en base* (peu importe quel run les a insérées) ? Il ne
  échoue que si la semaine est réellement absente (site changé, PDF
  introuvable/illisible). La semaine de référence est celle **en cours** (sans
  saut au mercredi suivant le mardi), pour ne pas échouer le run anticipé du
  mardi quand Comoedia n'a pas encore publié la semaine à venir. (`scraper.py`,
  fonction `main`)

## 2026-07-04

### Ajouté
- **Correction de la casse des titres déjà en base** (`scripts/fix_titles_case.py`).
  Script one-shot qui réapplique `_titlecase_fr` aux titres stockés dans Supabase
  (corrige les all-caps Comoedia historiques). Les titres déjà bien casés ne sont
  pas touchés. Réutilise le `.env` et les secrets Supabase existants. (`b29081c`)
- **Garde-fou anti-échec silencieux Comoedia** (`scraper.py`). Si 0 séance
  Comoedia n'est remontée, le job publie quand même Lumière puis se termine en
  échec (`sys.exit(4)`) pour que la GitHub Action passe au rouge au lieu de
  publier sans Comoedia sans alerte. (`3cd4698`)
- **`--pdf-url` force désormais le retraitement** d'un PDF même s'il figure déjà
  dans `processed_urls` (indispensable au debug et à la reprise manuelle).
  (`fb88755`)

### Corrigé
- **Comoedia de nouveau à 0 séance affichée.** Le cinéma expose deux PDF CDN
  (nom en hash) répartis sur deux pages, et selon les semaines l'un OU l'autre
  porte la grille courante (l'autre est parfois en retard d'une semaine) :
  la page d'accueil portait la semaine en cours, tandis que
  `/horaires-semaine-complete/` servait encore la semaine précédente (déjà en
  base, donc filtrée par l'affichage « séances à venir »). `fetch_pdf_urls()`
  scanne désormais les **deux** pages et **agrège** tous les PDF candidats au
  lieu de s'arrêter au premier ; la déduplication par semaine (Supabase) garde
  la semaine nouvelle et ignore celle déjà en base. Les deux URL CDN restées
  coincées dans `processed_urls` (donc systématiquement sautées) ont été
  purgées. (`3cd4698`, `fb88755`)
- **Titres Comoedia en CAPITALES.** Les titres extraits du PDF étaient affichés
  en tout-capitales. Ajout de `_titlecase_fr` dans `clean_pdf_table` : casse
  « titre » adaptée au français (mots courts en minuscules, apostrophes et
  traits d'union gérés — `L'Amour`, `Jean-Pierre`), appliquée uniquement quand
  le titre est majoritairement en capitales (un titre déjà bien casé, ex. TMDB,
  n'est pas modifié). Historique corrigé via `scripts/fix_titles_case.py`.
  (`79f37bb`)

## 2026-06-30

### Ajouté
- **Nettoyage hebdomadaire de Supabase** (`scripts/cleanup_old_seances.py` +
  workflow `cleanup.yml`). Tous les jeudis 03:00 UTC : suppression des séances
  antérieures à J−10 puis des films orphelins (sans séance restante). Garde la
  table légère et sous le plafond de 1000 lignes de l'API REST. Déclenchable
  manuellement avec `days` et `dry_run`. Réutilise les secrets Supabase existants.

### Modifié
- **Refonte de la fiche film (desktop + mobile).** (`index.html`)
  - Panneau ancré au bord droit, largeur `clamp(560px, 46vw, 820px)` (au lieu
    d'une colonne ~432px centrée avec décalage à droite).
  - Fermeture au clic sur le fond assombri (backdrop) + touche `Échap` ; sur
    desktop, bouton fermer flottant centré verticalement, 40px à gauche du panneau.
  - **Hero = backdrop paysage TMDB** (`backdrop_path`, w1280) net, au lieu de
    l'affiche floutée ; repli sur l'affiche floutée si absent. Bouton
    bande-annonce centré dans le hero ; titre + note superposés en bas du hero
    (desktop) ou sous le hero (mobile, croix en coin).
  - Liste des séances en chips plus fines.
- **Vue liste : aperçu poster au survol agrandi ×1.75** (110×165 → 193×289 px).
  Taille mise à jour en CSS (`#compactPosterTooltip`) et dans le calcul de
  positionnement JS (`TW`/`TH`) pour garder le centrage. (`index.html`)

### Corrigé
- **Site vide alors que Supabase contient les séances du jour.** La requête
  frontend (`loadFromSupabase`) récupérait toutes les séances sans filtre de
  date ni limite. La table contient tout l'historique (>5700 lignes) et l'API
  REST Supabase plafonne à 1000 lignes : les séances récentes étaient tronquées,
  ne laissant quasi rien dans la fenêtre d'affichage (aujourd'hui → mardi).
  Ajout d'un filtre serveur `.gte('date', aujourd'hui).order('date')` →
  ~312 lignes pertinentes, bien sous le plafond. (`index.html`)
- **Scraping Comoedia rétabli** (produisait 0 film) après deux changements côté
  cinema-comoedia.com :
  - Migration des PDF hebdomadaires vers un CDN (`cms-assets.webediamovies.pro`)
    avec noms de fichiers opaques ; l'ancienne page `/programme-semaine/` renvoie
    404. `fetch_pdf_urls()` découvre désormais le lien depuis la page d'accueil,
    avec repli sur l'ancienne page de listing puis la prédiction d'URL.
  - Ordre des pages du PDF inversé (planning passé en page 1) :
    `parse_comoedia_pdf()` repère le tableau par son contenu (entête de jours)
    au lieu d'un index de page fixe, et lit la date sur n'importe quelle page.
  - Regex de date assouplie pour le format « du Mercredi 17 au Mardi 23 Juin 2026 ».
  - Résultat : 22 films Comoedia extraits, 49 films au total. (`e71e8fd`)
