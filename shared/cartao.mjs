// Cartão de rolagem do chat (/r e /rs). O SERVIDOR usa uma cópia idêntica deste arquivo
// (backend/shared/cartao.mjs): quem rola de verdade é o servidor; o app só mostra.
import { rollLine } from './diceengine.mjs';

// total, dados, crítico/falha e "acerta/erra" contra Defesa ou CD
export function cartaoRolagem(linha) {
  let alvo = null, s = String(linha || '');
  const a = /\s+(vs|def(?:esa)?|cd)\s*(\d{1,3})\b/i.exec(s);
  if (a) { alvo = { tipo: /^cd$/i.test(a[1]) ? 'cd' : 'def', valor: +a[2] }; s = s.slice(0, a.index) + s.slice(a.index + a[0].length); }
  const r = rollLine(s.trim());
  const out = { expr: r.expr, label: r.label || '', total: r.total, detail: String(r.detail), nat: r.nat ?? null };
  if (r.multi) out.multi = r.multi.map((x) => ({ total: x.total, detail: String(x.detail), nat: x.nat ?? null }));
  if (alvo) {
    out.alvo = alvo;
    if (out.multi) out.multi.forEach((x) => (x.ok = acertou(x, alvo.valor))); else out.ok = acertou(out, alvo.valor);
  }
  return out;
}

// como na mesa: 20 natural sempre acerta/passa e 1 natural sempre erra/falha (natAuto = regra ligada)
export function acertou(x, valor, natAuto = true) {
  if (natAuto && x.nat === 20) return true;
  if (natAuto && x.nat === 1) return false;
  return x.total >= valor;
}
