// Tests de Button (stdlib node). Lancer : node tests/button.test.mjs
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';

const lire = f => readFileSync(new URL(`../src/ui/${f}`, import.meta.url), 'utf8');
const NOMS = JSON.parse(lire('composants.json'));
const exportes = NOMS.map(n => n[0].toUpperCase() + n.slice(1)).join(', ');
const { Button, Icon, Tag, Showtime, EmptyState, Menu, SegmentedControl, Stepper, SectionLabel, Skeleton, FilmCard, ListRow, Hint, InfoField, Tabs, EventBanner, Podium, FilmVisual, EventRow, EventFilm } =
  new Function(`${NOMS.map(n => lire(n + '.js')).join('\n')}; return { ${exportes} };`)();
let vert = 0;
const test = (nom, fn) => {
  try { fn(); vert++; console.log(`  ✓ ${nom}`); }
  catch (e) { console.error(`  ✗ ${nom}\n    ${e.message}`); process.exitCode = 1; }
};

test('bouton par défaut : contour, md, type button', () => {
  const h = Button({ label: 'Voir' });
  assert.match(h, /^<button class="ui-btn ui-btn--contour ui-btn--md" type="button">/);
});
test('le libellé et les attributs sont échappés', () => {
  const h = Button({ label: '<img onerror=x>', attrs: { 'data-t': '"><b>' } });
  assert.ok(!h.includes('<img') && !h.includes('"><b>'));
});
test('icône seule : nom accessible obligatoire et rendu', () => {
  const h = Button({ label: 'Fermer', icon: 'close', iconOnly: true });
  assert.match(h, /aria-label="Fermer"/);
  assert.ok(!h.includes('<span>Fermer</span>'));
});
test('désactivé et chargement : inerte, sans onclick', () => {
  for (const p of [{ disabled: true }, { loading: true }]) {
    const h = Button({ label: 'x', onclick: 'go()', ...p });
    assert.match(h, / disabled/);
    assert.ok(!h.includes('onclick'));
  }
  assert.match(Button({ label: 'x', loading: true }), /aria-busy="true"/);
});
test('lien : href sûr seulement, inactif sans href', () => {
  assert.match(Button({ label: 'x', href: 'https://a.fr/b', newTab: true }), /^<a [^>]*href="https:\/\/a\.fr\/b" target="_blank" rel="noopener noreferrer"/);
  assert.ok(!Button({ label: 'x', href: 'javascript:alert(1)' }).includes('href'));
  assert.ok(!Button({ label: 'x', href: '//evil.tld' }).includes('href'));
  assert.ok(!Button({ label: 'x', href: '#a', disabled: true }).includes('href='));
});
test('class et style ne passent pas par attrs', () => {
  // @ts-expect-error : refusé par les types, et ignoré à l'exécution.
  const h = Button({ label: 'x', attrs: { style: 'color:red' } });
  assert.ok(!h.includes('style='));
});
test('icône : 16 px et muette par défaut, nommée si elle porte une information', () => {
  assert.match(Icon({ name: 'close' }), /width="16" .*stroke-width="1\.8".*aria-hidden="true"/);
  assert.match(Icon({ name: 'close', size: 'lg', label: 'a"b' }), /width="24" .*role="img" aria-label="a&quot;b"/);
  // @ts-expect-error : nom inconnu, rien à dessiner.
  assert.equal(Icon({ name: 'toString' }), '');
});
test('Button dessine son icône par le nom, en 24 px sur xl', () => {
  assert.match(Button({ label: 'x', icon: 'plus' }), /<svg class="ui-icon" width="16"/);
  assert.match(Button({ label: 'x', icon: 'plus', iconOnly: true, size: 'xl' }), /<svg class="ui-icon" width="24"/);
});
test('compact, opaque et actif plein : des classes, le libellé reste dans la page', () => {
  const h = Button({ label: 'Séances', icon: 'reel', compact: true });
  assert.match(h, /ui-btn--compact/);
  assert.match(h, /<span class="ui-btn-label">Séances<\/span>/);
  assert.match(Button({ label: 'x', icon: 'close', iconOnly: true, opaque: true }), /ui-btn--opaque/);
  assert.match(Button({ label: 'x', pressed: true, pressedStyle: 'plein' }), /ui-btn--actif-plein" type="button" aria-pressed="true"/);
});
test('étiquette : contour par défaut, texte échappé, jamais cliquable', () => {
  assert.equal(Tag({ label: '<b>' }), '<span class="ui-tag ui-tag--contour">&lt;b&gt;</span>');
  assert.match(Tag({ label: 'x', variant: 'gris' }), /ui-tag--gris/);
});
test('horaire : réservable avec une adresse, jamais quand il est passé', () => {
  assert.match(Showtime({ heure: '18:00', href: 'https://x.test/r' }), /^<a [^>]*js-resa/);
  assert.match(Showtime({ heure: '18:00', onclick: 'go()' }), /^<button [^>]*onclick="event.stopPropagation\(\);go\(\)"/);
  assert.doesNotMatch(Showtime(/** @type {any} */ ({ heure: '18:00', href: '/r', passee: true, variant: 'pastille' })), /href/);
  assert.doesNotMatch(Showtime({ variant: 'pastille', heure: '18:00', href: 'javascript:alert(1)' }), /javascript/);
});
test('état vide : un encart, pictogramme du site, bouton seulement si on le demande', () => {
  const seul = EmptyState({ titre: '<b>' });
  assert.match(seul, /ui-icon.*&lt;b&gt;/s);
  assert.doesNotMatch(seul, /ui-btn/);
  assert.match(EmptyState({ titre: 't', message: 'a\nb', action: { label: 'Demain', onclick: 'go()' } }), /a<br>b.*ui-btn--plein/);
});
test('menu : un Button ouvre, les lignes sont des boutons, un seul choix', () => {
  const html = Menu({ id: 'm', bouton: { label: 'Mois' }, elements: [{ label: '<a>', onclick: 'x()' }, { label: 'b', onclick: 'y()' }], choisi: 1 });
  assert.match(html, /<button popovertarget="m-liste" [^>]*class="ui-btn/);
  assert.equal(html.match(/class="ui-menu-element"/g)?.length, 2);
  assert.equal(html.match(/aria-current/g)?.length, 1);
  assert.match(html, /&lt;a&gt;/);
});
test('bascule : un groupe nommé, des Button, un seul actif', () => {
  const h = SegmentedControl({ label: 'Vue "a"', choisi: 1, segments: [{ label: 'Un', onclick: 'a()' }, { label: 'Deux', onclick: 'b()' }] });
  assert.match(h, /^<div class="ui-seg ui-piste" role="group" aria-label="Vue &quot;a&quot;">/);
  assert.equal(h.match(/ui-btn--discret/g).length, 2);
  assert.equal(h.match(/aria-pressed="true"/g).length, 1);
  assert.match(h, /aria-pressed="true" onclick="b\(\)"/);
});
test('pas à pas : deux flèches nommées autour d’un Menu, la flèche impossible est cachée', () => {
  const h = Stepper({ id: 's', label: 'Jour', valeur: 'AUJ 31', precedent: { label: 'Avant', onclick: 'a()', cache: true },
    suivant: { label: 'Après', onclick: 'b()' }, elements: [{ label: 'x', onclick: 'c()' }] });
  assert.match(h, /data-cote="precedent" hidden>/);
  assert.match(h, /data-cote="suivant">/);
  assert.match(h, /aria-label="Après"/);
  assert.match(h, /class="ui-menu" id="s-menu"/);
});
test('titre de section : un vrai titre, texte échappé, précision en italique', () => {
  assert.equal(SectionLabel({ titre: '<b>' }), '<h2 class="ui-sec ui-sec--filet">&lt;b&gt;</h2>');
  assert.equal(SectionLabel({ variant: 'cinema', titre: 'Lumière', precision: 'Terreaux', niveau: 3 }),
    '<h3 class="ui-sec ui-sec--cinema">Lumière <em>Terreaux</em></h3>');
});
test('chargement : une seule annonce, les cartes sont muettes', () => {
  const h = Skeleton();
  assert.match(h, /^<div class="ui-sk" role="status" aria-label="Chargement des séances">/);
  assert.equal(h.split('class="ui-sk-carte" aria-hidden="true"').length - 1, 3);
  assert.equal(Skeleton({ cartes: 1 }).split('ui-sk-carte').length - 1, 1);
});
test('carte de film : titre cliquable, texte échappé, un Showtime par horaire', () => {
  const h = FilmCard({ titre: '<i>', onclick: 'o()', seances: [{ cinema: 'Comoedia', horaires: [{ heure: '18:00', onclick: 'a()' }, { heure: '20:00', onclick: 'b()' }] }] });
  assert.match(h, /<h3 class="ui-film-titre"><button type="button" class="ui-film-ouvrir" onclick="o\(\)">&lt;i&gt;<\/button><\/h3>/);
  assert.equal(h.split('class="ui-show ').length - 1, 2);
  assert.match(h, /aria-label="18:00 · Comoedia — &lt;i&gt;"/);
  assert.doesNotMatch(h, /ui-film-realisateur/);
});
test('ligne de liste : un seul bouton, heures à la française, texte échappé', () => {
  const h = ListRow({ titre: '<i>', horaires: ['14:00', '18:30'], onclick: 'o()' });
  assert.match(h, /^<button type="button" class="ui-row" onclick="o\(\)" data-poster=""><span class="ui-row-titre">&lt;i&gt;<\/span>/);
  assert.match(h, /14h00 · 18h30<\/span><\/button>$/);
  assert.doesNotMatch(h, / src=/, 'aucune affiche demandée avant le survol');
});
test('Hint : texte échappé, précision seulement si on en donne une', () => {
  const h = Hint({ texte: '<b>', note: 'sauf ici' });
  assert.match(h, /&lt;b&gt;/);
  assert.match(h, /ui-hint-note">sauf ici/);
  assert.doesNotMatch(Hint({ texte: 't' }), /ui-hint-note/);
});
test('InfoField : trois variantes, textes échappés, options absentes si non données', () => {
  assert.match(InfoField({ label: '<b>', valeur: 'v' }), /ui-info--champ.*&lt;b&gt;/);
  const seul = InfoField({ variant: 'personne', label: 'r', valeur: 'n' });
  assert.doesNotMatch(seul, /<button|ui-info-films/);
  assert.match(InfoField({ variant: 'personne', label: 'r', valeur: 'n', films: ['<i>'], prix: { resume: '1', oeuvres: [{ oeuvre: 'F', total: 2, type: 'nomination', lignes: ['a'] }] } }), /aria-expanded="false".*ui-info-films"><li>&lt;i&gt;.*hidden><h4>2 nominations sur <i>F<\/i>, parmi :/);
  const prix = InfoField({ variant: 'prix', lignes: [{ categorie: 'c', resultat: 'oui', gagne: true }, { categorie: 'd', resultat: 'non' }] });
  assert.equal(prix.match(/resultat--gagne/g)?.length, 1);
  assert.doesNotMatch(prix, /<h4/);
});
test('Tabs : un seul onglet actif et atteint par Tab, textes échappés', () => {
  const h = Tabs({ label: 'a"b', choisi: 1, onglets: [{ id: 'u', label: '<i>', panneau: 'p' }, { id: 'd', label: 'Deux', panneau: 'q', icon: 'laurel', iconLabel: 'Primé' }] });
  assert.match(h, /aria-label="a&quot;b"/);
  assert.match(h, /id="u" aria-controls="p" aria-selected="false" tabindex="-1">&lt;i&gt;</);
  assert.match(h, /id="d" aria-controls="q" aria-selected="true" tabindex="0">Deux<svg[^>]*aria-label="Primé"/);
});
test('EventBanner : dépliable seulement avec un détail, textes échappés', () => {
  const simple = EventBanner({ nom: '<b>', quand: 'jeudi' });
  assert.match(simple, /^<div class="ui-ev">.*&lt;b&gt;/);
  assert.doesNotMatch(simple, /<summary|ui-ev-detail/);
  const plein = EventBanner({ nom: 'n', quand: 'q', mentions: ['<i>'], texte: 't', autres: ['a', 'b'] });
  assert.match(plein, /^<details class="ui-ev">.*<strong>&lt;i&gt;<\/strong>.*<p>t<\/p><p>Aussi : a ; b<\/p>/);
});
test('Podium : une marche par rubrique remplie, la couronne sur les récompenses seules', () => {
  assert.equal(Podium({}), '');
  assert.equal(Podium({ selections: 0 }), '');
  const un = Podium({ nominations: 1 });
  assert.equal(un.match(/ui-podium-marche--/g).length, 1);
  assert.match(un, />nomination</);
  assert.doesNotMatch(un, /gravure/);
  const trois = Podium({ recompenses: 2, nominations: 3, selections: 4 });
  assert.equal(trois.match(/ui-podium-marche--/g).length, 3);
  assert.equal(trois.match(/ui-podium-gravure/g).length, 1);
  assert.match(trois, />récompenses<.*>nominations<.*>sélections</);
});
test('FilmVisual : secours sans image, croix et bande-annonce sur l’en-tête seul', () => {
  assert.match(FilmVisual({ variant: 'affiche' }), /visual-fallback\.webp.*ui-visuel-voile/);
  assert.match(FilmVisual({ variant: 'affiche', image: 'a"b.jpg' }), /src="a&quot;b\.jpg"/);
  const nu = FilmVisual({ variant: 'entete', onFermer: 'f()' });
  assert.match(nu, /ui-visuel-vide.*aria-label="Fermer la fiche"/);
  assert.doesNotMatch(nu, /ui-visuel-bande/);
  assert.match(FilmVisual({ variant: 'entete', image: 'i.jpg', flou: true, onFermer: 'f()', bandeAnnonce: 'https://v.test/1' }), /ui-visuel-img--flou.*ui-visuel-bande.*href="https:\/\/v\.test\/1"/);
});
test('EventRow : un bouton, échappé, pâli quand l’évènement est passé', () => {
  const ligne = EventRow({ date: '5', type: 'Rencontre', titre: 'A <b> "c"', onclick: "openEvent('x')" });
  assert.match(ligne, /^<button type="button" class="ui-evrow" /);
  assert.match(ligne, /A &lt;b&gt; &quot;c&quot;/);
  assert.match(EventRow({ date: '5', type: 'R', titre: 't', onclick: '', passe: true }), /ui-evrow--passe/);
});
test('EventFilm : un bouton avec « + » seulement quand il mène quelque part', () => {
  const ouvert = EventFilm({ titre: 'A "b"', affiche: 'i.jpg', onclick: 'f()' });
  assert.match(ouvert, /^<button type="button".*aria-label="Ouvrir la fiche de A &quot;b&quot;".*ui-evfilm-plus/);
  const informatif = EventFilm({ titre: 't', etat: 'Séance passée' });
  assert.match(informatif, /^<div class="ui-evfilm ui-evfilm--sans-affiche">/);
  assert.doesNotMatch(informatif, /ui-evfilm-plus|<img/);
});
console.log(`\n${vert} tests OK`);
