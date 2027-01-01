# DSDS — Design System, Documentation & Standards

> Le contrat du design system CineInde : principes, conventions, et règles que le code (et l'agent qui l'écrit) doit respecter. Complément de [STRATEGY.md](../docs/design-system/STRATEGY.md) et [AUDIT.md](../docs/design-system/AUDIT.md).
>
> Ce document grandira par sections. La première, ci-dessous, fixe le **nommage** — parce que c'est la règle la plus souvent enfreinte quand on ajoute un composant.

---

## 1. Convention de nommage des classes CSS

### L'idée en une phrase

Le **nom d'une classe dit trois choses** : à quel composant elle appartient, quelle partie de ce composant elle habille, et dans quel état il se trouve. Un lecteur doit pouvoir répondre à « c'est quoi, ça ? » rien qu'en lisant le nom.

### Les trois natures d'un nom

Il existe exactement trois familles de classes. Ne pas les mélanger.

| Nature | À quoi ça sert | Forme | Exemple |
|---|---|---|---|
| **Composant** | Nomme un bloc réutilisable et ses parties | `bloc` puis `bloc-partie` | `.card`, `.card-title`, `.card-poster` |
| **État** | Décrit une condition temporaire (souvent posée par le JS) | préfixe `is-` ou `has-` | `.is-active`, `.has-trailer` |
| **Variante** | Un mode d'affichage alterné du même composant | suffixe après `--` | `.card--compact` |

Règle de lecture rapide :

- un tiret simple (`card-title`) = **une partie** d'un composant ;
- `is-` / `has-` au début = **un état** ;
- double tiret (`card--compact`) = **une variante**.

### Le vocabulaire des composants (préfixes canoniques)

Ces préfixes existent déjà dans le code et forment le vocabulaire officiel. **Un nouveau composant réutilise un préfixe existant s'il en relève, sinon en crée un nouveau — jamais un synonyme d'un préfixe déjà là.**

| Préfixe | Composant | Exemple |
|---|---|---|
| `card-` | Carte film (vue détaillée) | `.card-poster`, `.card-slots` |
| `compact-` | Ligne film (vue liste) | `.compact-row`, `.compact-title` |
| `cw-` | Grille de la semaine | `.cw-grid`, `.cw-times` |
| `d-` | Panneau de détail | `.d-hero`, `.d-synopsis` |
| `ev-` | Événement | `.ev-date`, `.ev-desc` |
| `tb-` | Groupe de la barre | `.tb-zone`, `.tb-cadre` |
| `nav-` | En-tête / barre flottante | `.nav-shell` |
| `resa-` | Réservation (deep-link au survol) | `.resa-tkt` |

### La règle quand on ajoute une classe

Avant d'écrire une nouvelle classe, se poser ces questions dans l'ordre :

1. **Est-ce une partie d'un composant existant ?** → `préfixe-partie` (ex. une nouvelle ligne dans la carte = `.card-badge`).
2. **Est-ce un état ?** → `.is-…` ou `.has-…`, jamais un préfixe de composant.
3. **Est-ce une variante d'un composant existant ?** → `.bloc--variante`.
4. **Est-ce un composant vraiment nouveau ?** → nouveau préfixe court et parlant, ajouté au tableau ci-dessus **dans la même modification**.

Si aucune ne s'applique proprement, c'est le signe qu'il faut clarifier le design avant de coder — pas inventer un nom au hasard.

### ⚠️ Dette connue (à ne PAS reproduire, mais à ne pas renommer non plus)

Le panneau de détail est aujourd'hui désigné par **trois préfixes concurrents** : `d-`, `dc-`, et `detail-`. C'est une incohérence héritée.

- **Convention officielle : `d-`** pour tout ce qui touche le panneau de détail.
- On **ne renomme pas** l'existant (risque élevé, gain purement cosmétique, et le rendu doit rester identique).
- Mais **tout nouveau code** utilise `d-`. `dc-` et `detail-` sont gelés : on ne les étend pas.

C'est le principe général de cette dette : *documenter la bonne règle, l'appliquer au neuf, laisser le vieux tranquille tant qu'on n'a pas une raison forte d'y toucher.*

### Pourquoi cette section existe

Sans convention écrite, chaque nouveau composant — surtout quand c'est un agent qui l'écrit — invente sa propre logique de nommage. Au bout de quelques itérations, on se retrouve avec `d-`, `dc-` et `detail-` pour la même chose. Cette page est là pour que ça n'arrive plus : elle donne **une** réponse à « comment je nomme ça ? ».

## 2. Règles d'usage des tokens

> **Deux sources, complémentaires.** L'usage *court* de chaque token (« quand l'utiliser ») vit dans `src/ui/tokens.json` (champ `$description`) et s'affiche sur la galerie `design.html` — c'est la source unique, à jour automatiquement. Cette section couvre ce qui **ne tient pas en une ligne** : combinaisons, accessibilité, anti-patterns.

### Valeurs

- **Couleurs, tailles de police, rayons** : toujours `var(--…)`, jamais `#hex`, `rgba()` ou `Npx`. Nouveau besoin → proposer un token dans `src/ui/tokens.json`, pas une valeur en dur.
- **Exceptions couleur** (one-offs) : liste autorisée dans `design/check_tokens.py` et `docs/design-system/color-mapping.md`.

### Couleur

- **Deux familles, à ne pas mélanger.** La palette de marque est **chaude** (`--text-*`, `--gold*`, bruns). Les gris **neutres** ont leur propre rampe (`--neutral-lo/mid/hi`). Un gris neutre ne se remplace pas par un token chaud (décalage de teinte visible), et inversement.
- **`--gold` se dose.** C'est l'accent de marque : état actif, note, élément clé. Pas de doré décoratif partout — sinon il ne veut plus rien dire. Pour un doré discret au repos → `--gold-dim`.
- **Scrims vs overlays.** `--scrim-*` (noir) = assombrir : ombres portées, fonds de modale/hero. `--overlay-*` (blanc) = éclaircir légèrement : fills et survols subtils. Ne pas détourner l'un pour l'autre.
- **Bordures.** `--border` par défaut, `--border2` pour survol/actif. Ne pas réinventer une bordure en `rgba(255,255,255,.X)` brut.

### Accessibilité

- **Hiérarchie de texte = hiérarchie de contraste.** `--text` pour l'essentiel, `--text-2` pour le secondaire, `--text-3` pour l'accessoire. **Ne pas** mettre une information essentielle en `--text-3` sur petit corps (`--fs-xs/sm`) : contraste trop faible.
- Vérifier le contraste d'un texte doré (`--gold`) sur fond clair avant de l'utiliser hors accent.

### Typographie & rayons

- **`--fs-3xl` = la taille du titre dominant**, un rôle par vue : le titre de la fiche film, ou celui de l'évènement mis en avant dans la sélection. Ne pas empiler deux tailles display dans un même bloc. *(La formulation précédente le réservait au titre de fiche — l'onglet Évènements a un titre dominant qui n'est pas une fiche.)*
- **Familles (`--font-*`) — la police d'affichage ne s'écrit jamais en clair.**
  - `--font-display` = **Riegraf romain**, pour **tous les titres sans exception** (fiche film, évènement, section, modale).
  - `--font-display-italic` = Riegraf italique, voix éditoriale (étiquettes de section, mentions). Toujours accompagné de `font-style:italic` — c'est ce qui déclenche la fonte italique *et* aligne le repli.
  - ⚠️ **« Playfair Display » est un REPLI de chargement, pas un choix typographique.** Un titre qui l'écrit en dur rate la police de marque, en silence et pour toujours. Le lint refuse désormais toute famille littérale (`'Playfair Display'`, `'Riegraf'`).
  - ⚠️ **Riegraf n'a qu'une graisse.** Poser `font-weight:normal` : un `700` déclenche un gras synthétique par-dessus une fonte déjà grasse (et c'est ce qui faisait retomber certains titres sur le repli).
- **Un composant = un palier de rayon cohérent.** `--radius-pill` uniquement pour du pleinement arrondi (pills, boutons carrés → cercle).

### Dimensions

Une seule échelle, `--size-*` : 2, 4, 8, 12, 16, 20, 24, 32, 40, 48, 64, 72 px. Elle sert aux marges, aux écarts, aux décalages et aux hauteurs ou largeurs fixes.

- **Composants (`src/ui/`)** : `padding`, `margin`, `gap` et toute hauteur ou largeur fixe passent par `var(--size-*)`, jamais de px littéral (`0` excepté, traits de `1px` ou `2px` de bordure et de contour). Vaut pour tout composant créé ou modifié. Aucun token ne convient → le proposer et attendre l'accord, sans écrire la valeur en dur.
- **Largeur ou hauteur qui dépend du contenu** : ne rien fixer, le contenu et les marges la donnent.
- **Qui dépend du parent ou de l'écran** (`100%`, `flex`, `fr`, `vw`) : réglage CSS écrit tel quel, ce n'est pas un token.
- **Limite propre à un composant, hors échelle** (largeur minimale d'une liste, largeur d'un horaire) : variable locale déclarée en tête du CSS du composant (`--menu-*`, `--showtime-*`), pas dans `tokens.json`. Un token est partagé ; une valeur qui ne sert qu'à un composant reste chez lui.
- **Reste du site (`src/components.css`)** : grille 2px, valeurs paires ; littéral px toléré, `var(--size-*)` pour tout code neuf. Les impairs (3, 5, 7…) sont des accidents, refusés par le lint. Exceptions assumées : positions précises d'animation et hairlines `1px`.

### Anti-patterns (ce que le lint P3 bloquera)

- ❌ Valeur brute (`#hex`, `rgba()`, `px` de police/rayon/dimension) au lieu d'un `var(--…)` — sauf les one-offs documentés (voir `color-mapping.md`).
- ❌ Éditer `index.html` ou le bloc `:root` (générés). On édite `src/` / `src/ui/tokens.json` puis `python3 build_ui.py`.
- ❌ Créer un token pour une valeur utilisée une seule fois — d'abord se demander si un token existant convient (règle des deux).

## 3. Contrats de composants

> Un **contrat** décrit ce qu'un composant garantit : son anatomie (parties), ses états, ses variantes, ses règles d'accessibilité, et ses do/don't. Les composants **montrables** sont rendus en vrai dans `design.html` (section Composants) ; les **complexes** (dépendants du contexte de l'app) sont documentés ici mais pas rendus isolés.

### Cartes de film — `FilmCard`, `Showtime`

Les cartes viennent de la bibliothèque : contrat dans [`filmCard.md`](../src/ui/filmCard.md) et [`showtime.md`](../src/ui/showtime.md). `app.js` (`carteFilm`) ne fait que leur passer les données.

- **A11y** : un clic sur la carte ouvre la fiche. Un horaire réservable est un lien qui n'ouvre pas la fiche.
- **Do** : n'afficher « Réserver » **que** si un lien valide existe (invariant I5). **Don't** : recréer une carte ou un horaire à la main.

### Barre et navigation — `Button`, `SegmentedControl`, `Stepper`, `Menu`

- **Filtre cinéma** : `Button` `lg`, `pressed`, `pressedStyle: 'plein'` (un seul actif). Sous 820 px, un `Menu`.
- **Genre** (onglet Séances) : `Menu` à choix unique, bouton `compact`, `discret` au repos et `or` quand un genre est choisi, avec un chevron au repos (`suffixIcon`) ; posé sur `.ui-piste`. La liste porte le nombre de films du jour ou de la semaine. Le filtre s'applique dans `getRowsForDate`.
- **Séances / Évènements, Liste / Grille** (dans le code : `compactView` faux / vrai) : `SegmentedControl` `compact` ; au défilement, `replierSegments`. **1J / 7J** : `SegmentedControl`.
- **Jour et mois** : `Stepper`, mis à jour par `changerStepper` ; la liste n'est redessinée que si elle change.
- **Do** : changer le choix actif avec `activerChoix` (`app.js`), jamais par une classe.

### Ligne liste — `compact-`  *(montrable)*

- **Anatomie** : `.compact-row` › `.compact-title` (CAPITALES) · `.compact-poster-slot` (affiche au survol) · `.compact-times` (horaires condensés).
- **États** : `.active`. La ligne ouvre la fiche.

### Événement — `ev-`  *(montrable)*

Le préfixe couvre **tout l'onglet Évènements**, des deux niveaux. Réécrit le 2026-07-29 (l'ancienne carte `.ev` à colonne de date a disparu avec les données figées).

- **Colonne de contenu** : `.ev-col`, `max-width:820px`, centrée. Le desktop est un **centrage doublé d'un élargissement**, pas un passage multi-colonnes : le chrome (barre cinémas, toolbar) reste pleine largeur et la liste reste **mono-colonne à toutes les largeurs**.
- **Résumé — `.ev-summary`** : segments `.ev-seg-strong` (`--text`) / `.ev-seg-mute` (`--text-3`) et pastilles `.ev-ico` (cercle `--text`, glyphe `--bg`). **Do** : n'accepter qu'une icône de la liste fermée `EV_ICONS`. **Don't** : styler un segment autrement que par ces deux classes — le rendu multicolore doit rester déterministe.
- **Éventail de la sélection** : pas un composant, par décision ; son style reste dans `components.css`. Ne pas le reprendre comme modèle pour du code neuf.
- **Titres de la page** (« Sélection », « Toute la programmation du mois ») : `SectionLabel` variante `encart`. Les commandes autour sont des `Button`.
- **Éventail — `.ev-fan` › `.ev-card`** : trois niveaux de profondeur (`data-niveau` 0/1/2, `data-cote` -1/0/1), décalages et rotation en variables (`--ev-dx1`, `--ev-dx2`, `--ev-rot`), opacité 70 % au niveau 2. **Un seul format : le portrait 2:3** — centre à `--gab-v`, côtés au gabarit réduit (× .9 puis × .81). Toute affiche y est recadrée en `object-fit:cover` / `object-position:top` (préserve le bloc-titre), **y compris une source paysage** : elle remplit un cadre portrait et perd ses côtés. **Don't** : réintroduire un gabarit horizontal — il abaissait la carte centrale et déséquilibrait l'éventail.
  **Do** : n'animer que `transform`/`opacity`, et respecter `prefers-reduced-motion`. **Don't** : masquer une carte dont l'image casse — le **nombre** de cartes suit une règle produit, il ne doit pas dépendre d'un 403 (repli sur le visuel local).
  **État `.is-solo`** (un seul évènement éligible) : ni cartes latérales, ni flèches, ni swipe.
- **Apparition « tissu » — `.ev-tissu`** : à l'arrivée de la sélection, **chaque affiche** de l'éventail se déplie comme une étoffe qui se dépose (un canvas par carte, ≤ 5 contextes WebGL ; `profondeurZ` s'étage par `data-niveau`, les rangs du fond arrivant de plus loin) (shader WebGL2, `src/cloth.js`, réglé dans `design/lab/cloth.html`). Canvas superposé **dans la carte** — et non dans `.ev-fan` : il doit hériter de sa translation et de sa rotation, sinon le pli d'une carte latérale resterait au centre, à plat. `pointer-events:none`, `aria-hidden` : la carte dessous garde clic, focus et gabarit ; elle passe en `.tissu-en-cours` le temps du vol (image masquée, `overflow:visible` pour laisser sortir le pli). Une carte dont l'affiche n'est pas texturable retombe sur le fondu, au même tempo. Le `ratioCadre` est lu sur l'affiche **rendue**, donc il suit l'échelle élastique `--ev-u` et les rangs latéraux réduits sans les relire.
  **Déclenchement** : deux conditions cumulées — l'utilisateur a défilé au moins une fois (mémorisé pour la session), et l'éventail est dans la bande centrale de la fenêtre (`IntersectionObserver`, `rootMargin:-25%`). La condition de scroll n'est levée d'office que si la page **ne peut pas** défiler, sans quoi les cartes resteraient invisibles à jamais.
  **Une affiche exploitable au centre** : c'est la carte centrale qui porte le pli ; y placer une affiche que le shader ne peut pas texturer (cross-origin sans CORS) revient à désactiver l'effet. `evCentrerAfficheExploitable()` sonde les affiches et décale la sélection vers la plus proche qui convienne. Le test n'existant qu'une fois l'image chargée, la correction se fait à la volée (`evCardOrient`) — invisible, l'éventail étant encore escamoté. **Do** : la désarmer dès que l'utilisateur a navigué (`_evNavManuelle`), son choix prime. **Don't** : la laisser tourner hors de l'état `.ev-attente` — elle appelle `evFanApply`, qui fait TOURNER l'éventail : à chaque changement de mois, ça se voyait comme une flèche pressée toute seule. **Don't** : la laisser aboutir après le lancement de l'apparition — elle appelle `evFanApply`, qui détruit le tissu ; d'où `_evApparitionLancee` et l'attente de `_evChoixPromesse`.
  **Une seule fois, au mois d'arrivée** : l'apparition est un accueil. Elle ne se rejoue ni en changeant de mois, ni en revenant (`_evApparitionFaite`, `_evMoisAccueil`). **Do** : se caler sur le mois d'ARRIVÉE, pas sur la date du jour — `evMois` retombe sur le premier mois disponible quand le mois en cours est vide, et un test calendaire perdrait l'animation en silence.
  **Do** : précharger les mois adjacents en temps mort (`evPrechargerMoisVoisins`) — la même sonde sert au cache image et à l'arbitrage de la variante. **Do** : compter sur des affiches rapatriées (`scraper.py` → bucket `affiches`) — une origine sans en-tête CORS rend l'affiche intexturable et retire le pli à sa carte. **Do** : garder l'effet strictement facultatif — sans WebGL2, sans en-tête CORS sur l'affiche, ou sous `prefers-reduced-motion`, aucun canvas n'est créé et l'affiche s'affiche normalement. **Don't** : le déclencher sur la navigation de l'éventail — déplier est une **arrivée**, pas un déplacement ; `evFanApply` l'interrompt au contraire. **Don't** : laisser une carte en `.tissu-en-cours` sur un chemin d'erreur, elle resterait vide.
- **Ligne de liste — `EventRow`** : date, type, titre, filet, « + ». Le type se lit **avant** le titre : c'est une information structurante, lue à chaque item. La ligne est un bouton, donc atteignable au clavier.
- **Niveau 2** : réutilise la grammaire deux blocs de la fiche (`.d-hero` + `.d-body`) ; seules les parties propres portent `ev-` — `.ev-pills` (`.ev-pill-cine` en aplat `--text`, puis type et forme en contour), un `EventFilm` par film, sous un `SectionLabel` pour les séances à venir. **Don't** : afficher un `+` sans destination.
- **A11y** : `:focus-visible` doré sur les cartes, flèches et `+` ; flèches ‹ › au clavier quand l'éventail a le focus.

---

### Composants complexes *(doc-only — pas rendus isolés)*

- **Barre de nav — `.nav-shell`** : `position:fixed`, logo qui rétrécit au scroll (`.scrolled`, animé en `transform`). Dépend du scroll.
- **Barre — `.tb-cadre`, `.toolbar`, `.tb-zone`** : sur ordinateur, une barre trop large défile sous des flèches (`initStrip`). au scroll, textes → icônes et la barre perd son air haut et bas. Dépend du scroll + JS.
- **Grille semaine — `cw-`** : tableau films × jours ; dédup d'affichage ; deep-link **par séance** (invariant I5/contrat C3). Dépend des données.

- **Fenêtre « À propos »** et **grille semaine** : pas de composant, par décision. Les tokens sont posés dans `components.css` ; la croix de la fenêtre est un `Button`.
- **Intro** : animation dessinée, ses valeurs restent en dur ; seul « Passer l'intro » est un `Button`.

#### Fiche détail — `d-` / `detail-`

Ouverte via `.detail-open` sur `<body>` + `.has-detail` sur `.app`. Dépend de l'état global + JS.

- **Desktop (≥821px) — overlay plein écran, deux blocs.** `.app.has-detail` passe en flex et masque la liste (`.main{display:none}`) et le backdrop. Trois enfants : `.detail-visual` (visuel, gauche) · `#detailClose` (croix, centrée verticalement) · `.side` (détail, droite). Marges et gaps de 16px, hauteur `100vh`, coins `--radius-3xl`, liseré `--border`.
- **Largeurs (3 phases)** : détail figé à 510px puis élastique puis figé à 820px — `flex:0 0 clamp(510px, (100vw - 112px)/2, 820px)` ; le visuel est en `flex:1` plafonné à 820px, l'ensemble se centrant une fois les deux plafonds atteints. `112` = marges + gaps + largeur du bouton fermer : **le recalculer si l'une de ces valeurs bouge**.
- **Bloc visuel** : `.detail-visual` › `.dv-img` (affiche, `object-fit:cover`) [+ `.dv-scrim` = voile `--scrim-lg` **uniquement** sur l'image de repli]. Vidé/rempli par `renderDetail()`.
- **Bloc détail** : `.side` › `.detail-wrap` (scroll interne) › `.d-hero` + `.d-body` (padding 24px). La fiche est faite des composants de la bibliothèque (§4) : `Button` (fermer, bande-annonce, « Voir les N lignes »), `InfoField` (informations, équipe, palmarès), `Tag` (genres), `SectionLabel`, `Hint` (consigne de réservation) et `Showtime` en pastille, qui morphe au survol. `Tabs` porte les onglets « Séances / Coulisses », `EventBanner` le bandeau d’évènement, `Podium` le palmarès et `FilmVisual` les deux visuels.
- **Séances** : `.d-day-row` en grille `100px 1fr` (cinéma en colonne fixe) ; `.d-chips` en grille de chips à **largeur fixe** (140px) qui passent à la ligne. **Don't** : `1fr` sur les chips — elles s'étireraient à la largeur de la colonne.
- **Mobile (≤820px)** : même grammaire deux blocs que le desktop, empilés. `.side.open` occupe la vue avec 8px de padding et `overflow:hidden` ; `.d-hero` (visuel, sans dégradé) et `.d-body` (contenu, padding 16px) portent chacun `--radius-2xl` + liseré `--border`, séparés par 8px. **Le panneau ne scrolle pas** : chaîne flex `.side.open` › `.detail-wrap` › `#detailContent` (avec `min-height:0` à chaque maillon) pour que seul `.d-body` scrolle, son bas restant dans la vue. **Don't** : oublier un `min-height:0` — le bloc contenu reprend sa hauteur naturelle et sort de l'écran. Fermeture par `.d-back-btn`, backdrop actif.
- **Visuel réduit au scroll (mobile) — `.hero-min`** : passé ~48px de scroll dans `.d-body`, `.d-hero` passe de `--hero-h` (200px) à `--hero-min-h` (56px) et devient une barre pleinement arrondie ; la croix se cale à 4px du bord gauche, la bande-annonce quitte le centre pour 4px du bord droit (les deux à 48px de haut, l'image reste nette — pas de flou en V1). Motion écrit hauteur / rayon / transforms en inline ; les règles `html:not(.motion-ready)` ne sont que le repli. **Do** : garder les deux hauteurs dans `--hero-h` / `--hero-min-h` — le JS les relit. **Don't** : réduire quand le gain de hauteur suffirait à annuler le scroll (garde `room > gain + seuil`), sinon le scrollTop est écrêté et le bloc rebondit entre les deux états.
- **Info réservation** : `Hint` sous le titre des séances (voir `src/ui/hint.md`).
- **Transition liste ⇄ fiche** : l'affiche voyage entre `.card-poster` et `.dv-img` (FLIP — clone `position:fixed` animé via la Web Animations API, géométrie + rayon `--radius-md` → `--radius-3xl`). **Do** : garder la même image des deux côtés (sinon le morph n'a plus de sens). Repli automatique en ouverture instantanée si mobile / `prefers-reduced-motion` / API absente. Le scroll de la liste est mémorisé à l'ouverture et restauré à la fermeture.

⚠️ Rappel §1 : `d-`/`dc-`/`detail-` coexistent — n'étendre que `d-`. **Dette ajoutée en 2026-07-25** (refonte deux blocs) : `.detail-visual` étend `detail-`, et `.dv-img`/`.dv-scrim` introduisent un préfixe `dv-` de plus. À renommer en `d-visual*` lors d'une passe de nettoyage — ne pas prendre ces noms pour modèle.

## 4. Bibliothèque de composants (`src/ui/`)

- **Réutiliser avant d'écrire.** Chercher d'abord dans la bibliothèque (`composants.html`). La fiche `src/ui/<composant>.md` dit quand l'appeler, quand ne pas l'appeler et qui appeler à sa place.
- **Demander avant de créer** un composant ou une variante.
- **Ne pas contourner** : pas de `<button>` ni de copie d'un composant écrite à la main hors de `src/ui/`. *(Un seul `<button>` écrit à la main reste toléré, dans `app.js`.)*
- **Liste unique** : `src/ui/composants.json`, dans l'ordre de chargement. `build_ui.py` en tire le site et `composants.html`.
- **Un composant complet** : son `.js` (et son `.css`), sa fiche `.md`, ses combinaisons interdites dans `tests/types/`, et sa page dans `composants.html` avec anatomie, mesures et tokens.
- **Tokens** : les règles de la section 2 s'appliquent, et `design/check_tokens.py` les contrôle dans `src/ui/`. Toute nouvelle variable locale se demande d'abord ; une fois acceptée, elle s'inscrit dans `LOCALES_APPROUVEES` du contrôle.
- **Ne jamais désactiver** une règle, le lint ou un hook sans accord.

### Hors de la bibliothèque

`design/check_tokens.py` juge tous les `.css`, `.html` et `.js` du site, y compris les nouveaux : couleurs,
dimensions, typographie et opacité sans token, et éléments natifs `<button>`, `<input>`, `<select>`, `<textarea>`.
L'existant est toléré : son compte, par fichier et par écart, est dans `design/check_tokens_reference.json`.
Au-delà, le contrôle échoue. Après une migration, réenregistrer (`--ref`, avec accord) pour que le compte ne
puisse que baisser. Non jugés : `design/lab/`, `tests/`, les pages générées, les liens `<a>`.

## 5. Redondances

Une chose s'écrit à un seul endroit. Avant d'ajouter une fonction, un bloc de style ou un dessin,
chercher s'il existe.

| Quoi | Où il vit | Ne pas |
|---|---|---|
| Composant d'interface | `src/ui/` | le refaire à la main dans le site |
| Dessin d'icône | `src/ui/icon.js` | recopier un tracé SVG ailleurs |
| Repli en icône, piste | `button.css` (`.is-replie`, `.ui-piste`) | réécrire ces règles dans un autre composant |
| Fonction utilitaire | une seule définition, importée ou chargée avant | la recopier « parce qu'elle est courte » |
| Liste de valeurs métier (cinémas, genres) | une seule table, les autres s'en déduisent | tenir deux listes à jour à la main |
| Fusion ou filtrage de films | une fonction | répéter la règle à chaque écran |

- **Au deuxième usage, on factorise** ; pas avant : une abstraction pour un seul appelant est aussi une dette.
- **Code remplacé = code supprimé**, dans le même commit.
- Une répétition voulue (media query et classe qui disent la même chose) se signale par un commentaire et
  s'inscrit dans la référence, avec l'accord de Fabien.

`python3 design/check_redondances.py` signale tout ce qui s'ajoute à l'existant
(`design/check_redondances_reference.json`). Le hook `pre-commit` l'affiche **sans bloquer**.
`--tout` liste la dette connue ; `--ref` la réenregistre, avec l'accord de Fabien.

