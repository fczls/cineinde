// Tests de Button (stdlib node). Lancer : node tests/button.test.mjs
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';

const Button = new Function(`${readFileSync(new URL('../src/ui/button.js', import.meta.url), 'utf8')}; return Button;`)();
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
  const h = Button({ label: 'Fermer', icon: '<svg></svg>', iconOnly: true });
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
console.log(`\n${vert} tests OK`);
