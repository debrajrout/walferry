/** The ferry of the site, in a box of 220 by 58. */
export const ship = (name, hull) => `<svg viewBox="0 0 220 58" width="100%"><path d="M150 0h34v24h-34z" fill="#fff"/><path d="M156 7h8v8h-8zM170 7h8v8h-8z" fill="#0e2a3b"/><path d="M4 24h212l-22 34H26z" fill="#fff"/><path d="M15 42h190l-11 16H26z" fill="${hull}"/><text x="105" y="39" text-anchor="middle" style="font:780 13px Archivo;font-stretch:120%;letter-spacing:.03em" fill="#0e2a3b">${name}</text></svg>`;
export const waves = (width, height, color) => {
  let d = 'M0 9';
  for (let x = 0; x < width; x += 30) d += `q7.5-8 15 0t15 0`;
  return `<svg width="${width}" height="${height}" style="position:absolute;left:0;bottom:0"><path d="${d}V${height}H0z" fill="${color}"/></svg>`;
};
export const count = (n) => Math.round(n).toLocaleString('en-US');
export const ease = (x) => (x = Math.min(1, Math.max(0, x)), x * x * (3 - 2 * x));
