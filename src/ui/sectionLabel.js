// SectionLabel — le titre qui ouvre une section. Voir sectionLabel.md.

/**
 * @typedef {{titre: string, niveau?: 2|3|4} & (
 *     {variant?: 'filet', accent?: boolean, precision?: string}
 *   | {variant: 'cinema', precision?: string, accent?: never}
 *   | {variant: 'encart', precision?: never, accent?: never}
 * )} SectionLabelProps
 */

/** @param {SectionLabelProps} props  @returns {string} */
function SectionLabel({ titre, niveau = 2, variant = 'filet', accent = false, precision }) {
  /** @param {unknown} v */
  const txt = v => String(v).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
  const h = [2, 3, 4].includes(niveau) ? `h${niveau}` : 'h2';
  return `<${h} class="ui-sec ui-sec--${variant}${accent ? ' ui-sec--accent' : ''}">${txt(titre)}`
    + (precision ? ` <em>${txt(precision)}</em>` : '') + `</${h}>`;
}
