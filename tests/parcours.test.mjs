// Parcours d'un visiteur : ouvrir une fiche, changer de jour, de vue, de mois.
//   npm run parcours                              → le site (index.html)
//   PAGE=apercu-composants.html npm run parcours  → la copie d'essai des composants
// Données et date fixes (tests/parcours/), aucun accès à Internet ni à la base.
import assert from 'node:assert/strict';
import { after, afterEach, before, describe, test } from 'node:test';
import { EVENEMENTS_PAGES } from './parcours/evenements.mjs';
import { FICHE_PAGES } from './parcours/fiche.mjs';
import { FAUSSE_BASE, LIEN_COMOEDIA, LIEN_LUMIERE } from './parcours/base.mjs';
import { ouvrirNavigateur, pause } from './parcours/navigateur.mjs';

const PAGE = process.env.PAGE || 'index.html';
const LISTE = '.main', BARRE = '#navShell', FICHE = '#sidePanel';
const DEUX = 'Film des deux jours', JOUR = 'Film du jour seulement', DEMAIN = 'Film de demain seulement';

describe(`parcours : ${PAGE}`, { concurrency: false }, () => {
  let n;
  before(async () => { n = await ouvrirNavigateur(); });
  after(async () => { await n?.fermer(); });
  afterEach(async () => { assert.deepEqual(await n.erreurs(), [], 'erreur JavaScript dans la page'); });

  const ficheOuverte = () => n.lire(`document.body.classList.contains('detail-open')`);
  /** La fiche s'ouvre ET reste ouverte. */
  async function verifierFiche(titre) {
    await pause(700);
    assert.equal(await ficheOuverte(), true, 'la fiche ne reste pas ouverte');
    await n.attendreTexte(titre, FICHE);
  }

  test('fiche : un clic sur le titre l’ouvre, la croix la ferme', async () => {
    await n.aller(PAGE);
    await n.cliquer(JOUR, LISTE);
    await verifierFiche(JOUR);
    await n.cliquer('Fermer la fiche', 'body');
    await n.attendre(`!document.body.classList.contains('detail-open')`, 'la fiche fermée');
  });

  test('fiche : les onglets « Coulisses » apparaissent', async () => {
    await n.aller(PAGE);
    await n.cliquer(DEUX, LISTE);
    await verifierFiche(DEUX);
    await n.attendreTexte('Coulisses', FICHE);
  });

  test('fiche : elle s’ouvre aussi sur téléphone', async () => {
    await n.aller(PAGE, { largeur: 375, hauteur: 812 });
    await n.cliquer(JOUR, LISTE);
    await verifierFiche(JOUR);
  });

  test('jour : les flèches avancent et reviennent', async () => {
    await n.aller(PAGE);
    await n.attendreTexte(JOUR, LISTE);   // la liste arrive en fondu : on l'attend
    assert.equal(await n.voit(DEMAIN, LISTE), false);
    assert.equal(await n.voit('Jour précédent', BARRE), false, 'rien avant aujourd’hui');
    await n.cliquer('Jour suivant', BARRE);
    await n.attendreTexte(DEMAIN, LISTE);
    assert.equal(await n.voit(JOUR, LISTE), false);
    await n.cliquer('Jour précédent', BARRE);
    await n.attendreTexte(JOUR, LISTE);
  });

  test('jour : on choisit une date dans la liste', async () => {
    await n.aller(PAGE);
    await n.cliquer('AUJ 31', BARRE);
    await n.cliquer('vendredi 1 janvier', 'body');
    await n.attendreTexte(DEMAIN, LISTE);
    await n.attendreTexte('VEN 1', BARRE);
  });

  test('vue : liste, ouverture d’une ligne, retour aux cartes', async () => {
    await n.aller(PAGE);
    await n.cliquer('Grille', BARRE);
    await n.attendreTexte('18h00', LISTE);
    await n.cliquer(JOUR, LISTE);
    await verifierFiche(JOUR);
    await n.cliquer('Fermer la fiche', 'body');
    await pause(500);
    await n.cliquer('Liste', BARRE);
    await n.attendreTexte('Par Nom Prénom', LISTE);   // n'apparaît que sur les cartes
  });

  // Les images qu'un visiteur voit : ni transparentes, ni cachées par un parent.
  const imagesVisibles = () => n.lire(`[...document.querySelectorAll('img')].filter(i => i.checkVisibility({ opacityProperty: true, visibilityProperty: true }) && i.getBoundingClientRect().width > 100 && i.naturalWidth > 0).length`);

  test('liste : au survol d’un film, son affiche apparaît', async () => {
    await n.aller(PAGE);
    await n.cliquer('Grille', BARRE);
    await n.attendreTexte(JOUR, LISTE);
    await pause(500);
    const avant = await imagesVisibles();   // le logo
    await n.survoler(JOUR, LISTE);
    await pause(700);
    assert.equal(await imagesVisibles(), avant + 1, 'une affiche de plus au survol');
    await n.survoler(DEUX, LISTE);
    await pause(700);
    assert.equal(await imagesVisibles(), avant + 1, 'toujours une seule affiche sur la ligne suivante');
  });

  test('liste : le filtre ne garde que le cinéma choisi', async () => {
    await n.aller(PAGE);
    await n.cliquer('Grille', BARRE);
    await n.attendreTexte(JOUR, LISTE);
    await n.cliquer('Le Comoedia', 'body');
    await n.attendre(`!document.querySelector('.main').innerText.toLowerCase().includes(${JSON.stringify(JOUR.toLowerCase())})`, 'les autres cinémas retirés');
    await n.attendreTexte(DEUX, LISTE);
  });

  test('genre : le filtre, la liste vide et l’adresse', async () => {
    await n.aller(PAGE);
    await n.attendreTexte(JOUR, LISTE);
    await n.cliquer('Genre', BARRE);
    await n.cliquer('Comédie · 1', BARRE);
    await n.attendre(`!document.querySelector('.main').innerText.includes(${JSON.stringify(DEUX)})`, 'les autres genres retirés');
    await n.attendreTexte(JOUR, LISTE);
    await n.attendre(`location.hash.includes('genre=comedie')`, 'le genre dans l’adresse');
    // demain, aucune comédie : un message et une porte de sortie
    await n.cliquer('Jour suivant', BARRE);
    await n.attendreTexte('Aucun film de ce genre ce jour', LISTE);
    await n.cliquer('Voir tous les genres', LISTE);
    await n.attendreTexte(DEMAIN, LISTE);
    await n.attendre(`!location.hash.includes('genre=')`, 'le genre retiré de l’adresse');
  });

  test('vue : la semaine montre aussi les séances de demain', async () => {
    await n.aller(PAGE);
    await n.cliquer('Grille', BARRE);
    await n.cliquer('7J', BARRE);
    await n.attendreTexte(DEMAIN, LISTE);
    await n.attendreTexte(JOUR, LISTE);   // la liste arrive en fondu : on l'attend
    await n.cliquer('1J', BARRE);
    await n.attendre(`!document.querySelector('.main').innerText.toLowerCase().includes(${JSON.stringify(DEMAIN.toLowerCase())})`, 'le retour à un seul jour');
  });

  test('grille 7 jours : un titre puis une heure ouvrent la fiche', async () => {
    await n.aller(PAGE);
    await n.cliquer('Grille', BARRE);
    await n.cliquer('7J', BARRE);
    await n.attendreTexte(DEMAIN, LISTE);
    await pause(500);
    await n.cliquer(DEUX, LISTE);
    await verifierFiche(DEUX);
    await n.cliquer('Fermer la fiche', 'body');
    await n.attendre(`!document.body.classList.contains('detail-open')`, 'la fiche fermée');
    await pause(500);
    await n.cliquer('20:00', LISTE);
    await verifierFiche(DEUX);
  });

  test('mois : on passe à janvier et on revient à décembre', async () => {
    await n.aller(PAGE);
    await n.cliquer('Évènements', BARRE);
    await n.attendreTexte('Rencontre de décembre', '#secEvents');
    await n.cliquer('Mois suivant', BARRE);
    await n.attendreTexte('JANVIER', BARRE);
    await n.attendreTexte('Rencontre de janvier', '#secEvents');
    await n.cliquer('Mois précédent', BARRE);
    await n.attendreTexte('DÉCEMBRE', BARRE);
  });
});

// La barre : cinémas, menus du téléphone, clavier, barre réduite au défilement.
describe(`barre : ${PAGE}`, { concurrency: false }, () => {
  let n;
  before(async () => { n = await ouvrirNavigateur(); });
  after(async () => { await n?.fermer(); });
  afterEach(async () => { assert.deepEqual(await n.erreurs(), [], 'erreur JavaScript dans la page'); });

  const TELEPHONE = { largeur: 375, hauteur: 812 };
  const sansLeFilmDuJour = () => n.attendre(`!document.querySelector('.main').innerText.toLowerCase().includes(${JSON.stringify(JOUR.toLowerCase())})`, 'les autres cinémas retirés');
  const aProposOuvert = () => n.lire(`!document.getElementById('aboutOverlay').classList.contains('hidden')`);

  test('cinémas : on en choisit un, puis on revient à tous', async () => {
    await n.aller(PAGE);
    await n.attendreTexte(JOUR, LISTE);
    await n.cliquer('Le Comoedia', BARRE);
    await sansLeFilmDuJour();
    await n.cliquer('Les 5 cinémas', BARRE);
    await n.attendreTexte(JOUR, LISTE);
  });

  test('à propos : le bouton ouvre la fenêtre, la croix la ferme', async () => {
    await n.aller(PAGE);
    await n.cliquer('À propos', BARRE);
    assert.equal(await aProposOuvert(), true);
    await n.cliquer('Fermer', '#aboutOverlay');
    assert.equal(await aProposOuvert(), false);
  });

  test('téléphone : le menu des cinémas filtre', async () => {
    await n.aller(PAGE, TELEPHONE);
    await n.attendreTexte(JOUR, LISTE);
    await n.cliquer('Les cinés', BARRE);
    await n.cliquer('Le Comoedia', BARRE);
    await sansLeFilmDuJour();
  });

  test('téléphone : le menu ☰ ouvre « À propos »', async () => {
    await n.aller(PAGE, TELEPHONE);
    await n.cliquer('Menu', BARRE);
    await n.cliquer('À propos', BARRE);
    assert.equal(await aProposOuvert(), true);
  });

  test('clavier : Entrée change de vue, de période et de jour', async () => {
    await n.aller(PAGE);
    await n.clavier('Grille', BARRE);
    await n.attendreTexte('18h00', LISTE);
    await n.clavier('7J', BARRE);
    await n.attendreTexte(DEMAIN, LISTE);
    await n.clavier('1J', BARRE);
    await n.clavier('Jour suivant', BARRE);
    await n.attendreTexte('VEN 1', BARRE);
    await n.clavier('VEN 1', BARRE);
    await n.attendre(`!!document.querySelector('.ui-menu-liste:popover-open')`, 'la liste des jours ouverte');
    await n.clavier('VEN 1', BARRE, 'Escape');
    await n.attendre(`!document.querySelector('.ui-menu-liste:popover-open')`, 'la liste refermée');
  });

  test('défilement : la barre réduite en icônes reste utilisable', async () => {
    await n.aller(PAGE, { hauteur: 500 });
    await n.attendreTexte(JOUR, LISTE);
    await n.lire('scrollTo(0, 200)');
    await n.attendre(`document.getElementById('navShell').classList.contains('compact')`, 'la barre réduite');
    await pause(500);
    await n.cliquer('Grille', BARRE);
    await n.attendreTexte('18h00', LISTE);
  });

  test('évènements : les types filtrent la liste', async () => {
    await n.aller(PAGE);
    await n.cliquer('Évènements', BARRE);
    await n.attendreTexte('Rencontre de décembre', '#secEvents');
    await n.cliquer('Rencontres', BARRE);
    await n.attendre(`location.hash.includes('type=')`, 'le type dans l’adresse');
    await n.attendreTexte('Rencontre de décembre', '#secEvents');
    await n.cliquer('Tous', BARRE);
    await n.attendre(`!location.hash.includes('type=')`, 'le retour à tous les types');
  });
});

describe(`évènements : ${PAGE}`, { concurrency: false }, () => {
  let n;
  before(async () => { n = await ouvrirNavigateur({ pages: EVENEMENTS_PAGES }); });
  after(async () => { await n?.fermer(); });
  afterEach(async () => { assert.deepEqual(await n.erreurs(), [], 'erreur JavaScript dans la page'); });

  const titreChoisi = () => n.lire(`document.querySelector('#evMeta .ev-meta-titre')?.textContent`);
  const ficheOuverte = () => n.lire(`document.body.classList.contains('detail-open')`);
  async function ouvrirEcran(options) {
    await n.aller(PAGE, options);
    await n.cliquer('Évènements', BARRE);
    await n.attendreTexte('Festival d’hiver', '#evList');
  }
  /** La sélection n'apparaît qu'une fois à l'écran : on y va avant d'agir. */
  async function montrerSelection() {
    await n.lire(`document.getElementById('evFanNav').scrollIntoView({ block: 'center', behavior: 'instant' })`);
    await pause(1500);
  }

  test('évènements : une ligne ouvre la page de l’évènement, puis la fiche d’un de ses films', async () => {
    await ouvrirEcran();
    await n.cliquer('Festival d’hiver', '#evList');
    await n.attendreTexte('Film jamais daté', FICHE);
    await n.attendre(`location.hash.includes('ev=')`, 'l’évènement dans l’adresse');
    await n.cliquer('Film des deux jours', FICHE);
    await n.attendre(`location.hash.includes('film=')`, 'la fiche du film');
    await n.attendreTexte('Séances', FICHE);
  });

  test('évènements : au clavier, une ligne s’ouvre avec Entrée', async () => {
    await ouvrirEcran();
    await n.clavier('Festival d’hiver', '#evList');
    await n.attendreTexte('Film jamais daté', FICHE);
  });

  test('évènements : un évènement qui n’est qu’un film ouvre directement sa fiche', async () => {
    await ouvrirEcran();
    await n.cliquer('Avant-première d’essai', '#evList');
    await n.attendre(`location.hash.includes('film=')`, 'la fiche du film');
    assert.equal(await ficheOuverte(), true);
    await n.cliquer('Fermer la fiche', 'body');
    await n.attendre(`!document.body.classList.contains('detail-open')`, 'la fiche fermée');
  });

  test('évènements : les passés se montrent puis se cachent', async () => {
    await ouvrirEcran();
    assert.equal(await n.voit('Rencontre passée', '#evList'), false);
    await n.cliquer('Voir les passés (1)', '#secEvents');
    await n.attendreTexte('Rencontre passée', '#evList');
    await n.cliquer('Masquer les passés', '#secEvents');
    await n.attendre(`!document.getElementById('evList').innerText.includes('Rencontre passée')`, 'les passés cachés');
  });

  test('évènements : « Mois suivant » passe à janvier', async () => {
    await ouvrirEcran();
    await n.cliquer('Mois suivant', '#secEvents');
    await n.attendreTexte('Rencontre de janvier', '#evList');
    await n.attendre(`location.hash.includes('mois=2027-01')`, 'le mois dans l’adresse');
  });

  test('sélection : les flèches changent l’évènement mis en avant, « + » l’ouvre', async () => {
    await ouvrirEcran();
    await montrerSelection();
    const premier = await titreChoisi();
    assert.ok(premier, 'aucun évènement mis en avant');
    await n.cliquer('Évènement suivant', '#evSelection');
    const second = await titreChoisi();
    assert.notEqual(second, premier);
    await n.cliquer('Évènement précédent', '#evSelection');
    assert.equal(await titreChoisi(), premier);
    await n.clavier('Évènement précédent', '#evSelection', 'ArrowRight');
    assert.notEqual(await titreChoisi(), premier);
    await n.cliquer('Voir le détail de l\'évènement', '#evSelection');
    await n.attendre(`document.body.classList.contains('detail-open')`, 'le détail ouvert');
  });

  test('évènements : sur téléphone, le balayage tourne la sélection et une ligne s’ouvre', async () => {
    await ouvrirEcran({ largeur: 375, hauteur: 812 });
    await montrerSelection();
    const premier = await titreChoisi();
    await n.lire(`(() => { const e = document.getElementById('evFan');
      e.dispatchEvent(new PointerEvent('pointerdown', { clientX: 300, bubbles: true }));
      e.dispatchEvent(new PointerEvent('pointerup', { clientX: 100, bubbles: true })); })()`);
    assert.notEqual(await titreChoisi(), premier);
    await n.cliquer('Festival d’hiver', '#evList');
    await n.attendreTexte('Film jamais daté', FICHE);
  });
});

// Les messages et le chargement demandent une autre date ou des données manquantes : un navigateur par cas.
describe(`messages : ${PAGE}`, { concurrency: false }, () => {
  /** @param {object} options @param {(n: any) => Promise<void>} scenario */
  async function avec(options, scenario) {
    const n = await ouvrirNavigateur(options);
    try { await scenario(n); assert.deepEqual(await n.erreurs(), [], 'erreur JavaScript dans la page'); }
    finally { await n.fermer(); }
  }

  test('chargement : annoncé tant que le programme n’est pas arrivé', () => avec({ muets: ['programme.json'] }, async n => {
    await n.aller(PAGE, { charge: false });
    await n.attendre(`!!document.querySelector('#skeletons')?.firstElementChild?.getBoundingClientRect().height`, 'les cartes grisées');
    await n.attendreTexte('AUJ 31', BARRE);   // la date n'attend pas le programme
    assert.equal(await n.lire(`document.getElementById('evTypeWrap').checkVisibility()`), false, 'pas de filtres d’évènement vides');
  }));

  test('chargement en échec : la page reste utilisable', () => avec({ absents: ['programme.json'] }, async n => {
    await n.aller(PAGE);
    await n.attendreTexte('Grille', BARRE);
  }));

  test('aujourd’hui sans séance : le message et le bouton vers demain', () => avec({ jour: 30 }, async n => {
    await n.aller(PAGE);
    await n.attendreTexte('Plus de séances aujourd\'hui', LISTE);
    await n.cliquer('jeudi 31 décembre', LISTE);
    await n.attendre(`!document.querySelector('.main').innerText.includes('Plus de séances')`, 'le programme de demain seul');
    await n.attendreTexte(JOUR, LISTE);
  }));

  test('jour sans séance : un message le dit', () => avec({}, async n => {
    await n.aller(PAGE);
    await n.cliquer('Jour suivant', BARRE);
    await n.lire(`setCinema('Le Zola')`);   // aucune séance du Zola dans les données d'essai
    await n.attendre(`document.querySelector('.main').innerText.includes('Aucune séance programmée')`, 'le message');
  }));
});

// Les liens de réservation : ce qui mène à la billetterie, et surtout ce qui ne doit pas y mener.
describe(`réservation : ${PAGE}`, { concurrency: false }, () => {
  const RESA = 'Film réservable', REFUS = 'Film aux liens refusés';
  let n;
  before(async () => { n = await ouvrirNavigateur({ avant: FAUSSE_BASE }); });
  after(async () => { await n?.fermer(); });
  afterEach(async () => { assert.deepEqual(await n.erreurs(), [], 'erreur JavaScript dans la page'); });

  // Ce que le visiteur peut suivre : le nom annoncé, l'adresse, et le nouvel onglet.
  const liens = zone => n.lire(`[...document.querySelectorAll('${zone} a[href]')].filter(a => a.checkVisibility() && /^réserver/i.test(a.getAttribute('aria-label') || ''))
    .map(a => ({ nom: a.getAttribute('aria-label'), adresse: a.href, onglet: a.target, rel: a.rel }))`);
  const ficheOuverte = () => n.lire(`document.body.classList.contains('detail-open')`);
  const lien = (nom, adresse) => ({ nom, adresse, onglet: '_blank', rel: 'noopener noreferrer' });

  async function ouvrir() {
    await n.aller(PAGE);
    await n.attendreTexte(RESA, LISTE);
  }

  test('cartes : un lien par séance à venir vers la bonne billetterie, et aucun autre', async () => {
    await ouvrir();
    assert.deepEqual(await liens(LISTE), [
      lien(`Réserver 18:00 à Comédia — ${RESA}`, LIEN_COMOEDIA),
      lien(`Réserver 19:00 à Terreaux — ${RESA}`, LIEN_LUMIERE),
    ], 'ni la séance passée, ni les adresses douteuses ne sont des liens');
  });

  test('cartes : réserver n’ouvre pas la fiche', async () => {
    await ouvrir();
    await n.cliquer(`Réserver 18:00 à Comédia — ${RESA}`, LISTE);
    await pause(500);
    assert.equal(await ficheOuverte(), false);
  });

  test('cartes : une séance passée ou au lien refusé ouvre la fiche', async () => {
    for (const nom of [`10:00 · Comédia — ${RESA}`, `20:00 · Comédia — ${REFUS}`]) {
      await ouvrir();
      await n.cliquer(nom, LISTE);
      await n.attendre(`document.body.classList.contains('detail-open')`, `la fiche après « ${nom} »`);
    }
  });

  test('cartes : avec un seul cinéma choisi, les liens restent', async () => {
    await ouvrir();
    await n.lire(`setCinema('Le Comoedia')`);
    await pause(700);
    assert.deepEqual(await liens(LISTE), [lien(`Réserver 18:00 — ${RESA}`, LIEN_COMOEDIA)]);
  });

  // les cartes sur 7 jours ne s'atteignent que par l'adresse
  test('cartes sur 7 jours : les mêmes liens, et la fiche s’ouvre', async () => {
    await ouvrir();
    await n.lire(`applyState('#/seances?periode=7j')`);
    await n.attendreTexte('Aujourd\'hui', LISTE);
    await pause(700);
    assert.deepEqual((await liens(LISTE)).map(l => l.adresse), [LIEN_COMOEDIA, LIEN_LUMIERE]);
    await n.cliquer(RESA, LISTE);
    await n.attendre(`document.body.classList.contains('detail-open')`, 'la fiche depuis la vue 7 jours');
  });

  test('fiche : les mêmes billetteries, et la consigne de réservation', async () => {
    await ouvrir();
    await n.cliquer(RESA, LISTE);
    await pause(900);
    assert.deepEqual((await liens(FICHE)).map(l => [l.adresse, l.onglet]), [[LIEN_COMOEDIA, '_blank'], [LIEN_LUMIERE, '_blank']]);
    assert.equal(await n.lire(`/pour réserver/i.test(document.querySelector('${FICHE}').innerText)`), true);
  });

  test('fiche : un film sans lien sûr n’en montre aucun, ni la consigne', async () => {
    await ouvrir();
    await n.cliquer(REFUS, LISTE);
    await pause(900);
    assert.deepEqual(await liens(FICHE), []);
    assert.equal(await n.lire(`/pour réserver/i.test(document.querySelector('${FICHE}').innerText)`), false);
  });
});

describe(`fiche d’un film : ${PAGE}`, { concurrency: false }, () => {
  const TITRE = 'Film des deux jours';
  let n;
  before(async () => { n = await ouvrirNavigateur({ pages: FICHE_PAGES }); });
  after(async () => { await n?.fermer(); });
  afterEach(async () => { assert.deepEqual(await n.erreurs(), [], 'erreur JavaScript dans la page'); });

  async function ouvrir() {
    await n.aller(PAGE);
    await n.cliquer(TITRE, LISTE);
    await n.attendre(`!!document.querySelector('${FICHE} [role=tablist]')`, 'les onglets de la fiche');
    await pause(700);
  }
  const affiche = texte => n.lire(`document.querySelector('${FICHE}').innerText.toLowerCase().includes(${JSON.stringify(texte.toLowerCase())})`);
  const onglet = nom => n.lire(`[...document.querySelectorAll('${FICHE} [role=tab]')].find(t => t.textContent.trim() === ${JSON.stringify(nom)}).getAttribute('aria-selected')`);
  const attendreFiche = (texte, quoi) => n.attendre(`document.querySelector('${FICHE}').innerText.toLowerCase().includes(${JSON.stringify(texte.toLowerCase())})`, quoi);

  test('onglets : « Coulisses » remplace les séances, « Séances » les ramène', async () => {
    await ouvrir();
    assert.equal(await onglet('Séances'), 'true');
    assert.equal(await affiche('Tourné à Lyon.'), false);
    await n.cliquer('Coulisses', FICHE);
    assert.equal(await onglet('Coulisses'), 'true');
    assert.equal(await affiche('Tourné à Lyon.'), true);
    assert.equal(await affiche('Prochaines séances'), false);
    assert.equal(await n.voit('VF', FICHE), false, 'les horaires sont masqués');
    await n.cliquer('Séances', `${FICHE} [role=tablist]`);
    assert.equal(await n.voit('VF', FICHE), true, 'les horaires reviennent');
    assert.equal(await affiche('Tourné à Lyon.'), false);
  });

  test('onglets : les flèches du clavier changent d’onglet', async () => {
    await ouvrir();
    await n.clavier('Séances', `${FICHE} [role=tablist]`, 'ArrowRight');
    assert.equal(await onglet('Coulisses'), 'true');
    assert.equal(await affiche('Tourné à Lyon.'), true);
    assert.equal(await n.lire(`document.activeElement.textContent.trim()`), 'Coulisses', 'le focus suit');
    await n.clavier('Coulisses', `${FICHE} [role=tablist]`, 'ArrowRight');
    assert.equal(await onglet('Séances'), 'true', 'après le dernier, le premier');
  });

  test('onglets : barre collée, le nouveau contenu reprend à son début', async () => {
    await ouvrir();
    await n.cliquer('Coulisses', FICHE);
    await n.lire(`(() => { const d = document.querySelector('.detail-wrap'); d.scrollTop = d.scrollHeight; })()`);
    const ecart = () => n.lire(`document.getElementById('dSeances').getBoundingClientRect().top - document.querySelector('${FICHE} [role=tablist]').getBoundingClientRect().bottom`);
    await n.cliquer('Séances', `${FICHE} [role=tablist]`);
    assert.ok(Math.abs(await ecart() - 20) < 2, `écart de ${await ecart()} px sous la barre`);
  });

  test('prix : le total remplace les films par le détail, puis les rend', async () => {
    await ouvrir();
    await n.cliquer('Coulisses', FICHE);
    // « Ancien film » est aussi cité dans le détail : on ne regarde que les lignes d'une liste
    const films = () => n.lire(`[...document.querySelectorAll('${FICHE} li')].some(li => li.checkVisibility() && li.textContent.trim() === 'Ancien film')`);
    assert.equal(await films(), true);
    await n.cliquer('2 récompenses', FICHE);
    await attendreFiche('Meilleur son 2019', 'le détail des récompenses');
    assert.equal(await films(), false);
    await n.cliquer('2 récompenses', FICHE);
    await attendreFiche('Ancien film', 'les films de retour');
    assert.equal(await films(), true);
    assert.equal(await affiche('Meilleur son 2019'), false);
  });

  test('prix : le palmarès montre 10 lignes, puis toutes', async () => {
    await ouvrir();
    await n.cliquer('Coulisses', FICHE);
    assert.equal(await affiche('Catégorie 12'), false);
    await n.cliquer('Voir les 12 lignes', FICHE);
    assert.equal(await affiche('Catégorie 12'), true);
    await n.cliquer('Replier', FICHE);
    assert.equal(await affiche('Catégorie 12'), false);
  });

  test('bande-annonce : un lien vers la vidéo, dans un nouvel onglet', async () => {
    await ouvrir();
    assert.deepEqual(await n.lire(`[...document.querySelectorAll('${FICHE} a')].filter(a => a.checkVisibility() && a.textContent.trim() === 'Bande-annonce').map(a => [a.href, a.target, a.rel])`),
      [['https://www.youtube.com/watch?v=essai', '_blank', 'noopener noreferrer']]);
  });

  test('visuel : sur téléphone, l’en-tête se réduit en barre au défilement puis se redéploie', async () => {
    await n.aller(PAGE, { largeur: 375, hauteur: 812 });
    await n.cliquer(TITRE, LISTE);
    await n.attendre(`!!document.querySelector('${FICHE} [role=tablist]')`, 'la fiche');
    await n.cliquer('Coulisses', FICHE);
    await pause(700);
    const hauteur = () => n.lire(`Math.round(document.querySelector('.ui-visuel--entete').getBoundingClientRect().height)`);
    const defiler = y => n.lire(`document.querySelector('.d-body').scrollTop = ${y}`);
    assert.equal(await hauteur(), 200);
    await defiler(400);
    await n.attendre(`Math.round(document.querySelector('.ui-visuel--entete').getBoundingClientRect().height) === 56`, 'l’en-tête réduit');
    await defiler(0);
    await n.attendre(`Math.round(document.querySelector('.ui-visuel--entete').getBoundingClientRect().height) === 200`, 'l’en-tête redéployé');
  });

  test('évènement : le bandeau se déplie et se replie', async () => {
    await ouvrir();
    const ouvert = () => n.lire(`document.querySelector('${FICHE} details').open`);
    assert.equal(await affiche('en présence de l’équipe'), false);
    await n.cliquer('Rencontre', FICHE);
    assert.equal(await ouvert(), true);
    assert.equal(await affiche('en présence de l’équipe'), true);
    await n.cliquer('Rencontre', FICHE);
    assert.equal(await ouvert(), false);
  });

  test('lien direct : l’adresse du film ouvre sa fiche, la croix la retire de l’adresse', async () => {
    await n.aller(`${PAGE}#/seances?film=${encodeURIComponent(TITRE)}`);
    await n.attendre(`document.body.classList.contains('detail-open')`, 'la fiche ouverte par l’adresse');
    await n.attendreTexte(TITRE, FICHE);
    await pause(700);
    await n.cliquer('Fermer la fiche', 'body');
    await n.attendre(`!document.body.classList.contains('detail-open') && !location.hash.includes('film=')`, 'l’adresse sans le film');
  });
});

describe(`parcours : ${PAGE}, aucune source de données`, { concurrency: false }, () => {
  let n;
  // Sans Internet, Supabase est hors d'atteinte ; `absents` retire le repli.
  before(async () => { n = await ouvrirNavigateur({ absents: ['programme.json'] }); });
  after(async () => { await n?.fermer(); });
  afterEach(async () => { assert.deepEqual(await n.erreurs(), [], 'erreur JavaScript dans la page'); });

  const TITRE = 'Programme indisponible';

  test('panne : un message et « Réessayer », jamais de séances', async () => {
    await n.aller(PAGE);
    await n.attendreTexte(TITRE, LISTE);
    const sansSeance = async () => {
      await n.attendreTexte(TITRE, LISTE);
      assert.doesNotMatch(await n.lire(`document.querySelector('.main').innerText`), /\d{1,2}[:h]\d{2}|aucune séance/i);
    };
    await sansSeance();
    await n.cliquer('Grille', BARRE);
    await sansSeance();
    await n.cliquer('7J', BARRE);
    await sansSeance();
    await n.cliquer('Évènements', BARRE);
    await n.attendreTexte(TITRE, '#secEvents');
  });

  test('panne : « Réessayer » recharge la page', async () => {
    await n.aller(PAGE);
    await n.lire('window.__avant = true');
    await n.cliquer('Réessayer', LISTE);
    await n.attendre(`!window.__avant && document.readyState === 'complete' && !document.getElementById('skeletons')`, 'le rechargement', 15000);
    await n.attendreTexte(TITRE, LISTE);
  });
});
