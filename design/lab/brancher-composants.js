// Copie d'essai, après le code du site : ses mises à jour passent par les composants.
updateDayButton = function () {
  const today = new Date(); today.setHours(0, 0, 0, 0);
  const days = getDaysUntilNextTuesday();
  const i = Math.max(0, days.findIndex(d => sameDay(d, selDate)));
  const valeur = sameDay(selDate, today) ? 'AUJ ' + selDate.getDate() : JOURS[selDate.getDay()].toUpperCase() + ' ' + selDate.getDate();
  // La liste n'est construite qu'une fois : ensuite on met à jour, et le composant garde ses mouvements.
  if (document.querySelectorAll('#dayPas .ui-menu-element').length < 2) essaiPas('dateGroup', 'day', 'Jour', valeur, 'Jour', 'navDay', days.map(d => ({ label: sameDay(d, today) ? "Aujourd'hui" : d.toLocaleDateString('fr-FR', { weekday: 'long', day: 'numeric', month: 'long' }), numero: d.getDate(), onclick: "pickDay('" + dKey(d) + "')" })), i);
  changerStepper(document.getElementById('dayPas'), { valeur, choisi: i, sens: i >= (window.essaiJour || 0) ? 1 : -1, attenue: viewMode === 'semaine',
    precedent: !sameDay(selDate, today), suivant: !sameDay(selDate, days[days.length - 1]) });
  window.essaiJour = i;
};
updateMonthButton = function () {
  const dispo = evMoisDispos();
  if (!dispo.length) return;
  essaiPas('monthGroup', 'month', 'Mois', (evMoisLabel(evMois).split(' ')[0] || '').toUpperCase(), 'Mois', 'navMonth',
    dispo.map(m => ({ label: evMoisLabelCap(m), onclick: "setEvMois('" + m + "')" })), Math.max(0, dispo.indexOf(evMois)));
  changerStepper(document.getElementById('monthPas'), { precedent: dispo.some(m => m < evMois), suivant: dispo.some(m => m > evMois) });
};
if (document.getElementById('dayBtnLabel')) updateDayButton();
