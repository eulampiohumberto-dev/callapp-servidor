// Motor de dados no estilo do Rollem (Discord).
//   1d20+5          d20 + 1d4 + 2        2d6+1d8+3         (1d6+2)*2       4d6/2
//   4d6kh3 (fica com os 3 maiores)   2d20kl1 (o menor)   4d6d1 (descarta o menor)   4d6dh1
//   1d6! (explode no máximo)   6d10>=8 (conta sucessos)   d% (= d100)
//   3#1d20+5 (rola 3 vezes)   1d20+5, 2d6+3 (várias rolagens)   1d20+7 ataque com espada (texto vira o motivo)
const rnd = (s) => {
  const a = new Uint32Array(1); const lim = Math.floor(0x100000000 / s) * s;
  do { crypto.getRandomValues(a); } while (a[0] >= lim);
  return (a[0] % s) + 1;
};

const MAX_DICE = 200;

// ---------------------------------------------------------------- leitura da expressão
function parser(src) {
  let i = 0, dice = 0;
  const peek = () => src[i];
  const ws = () => { while (src[i] === ' ' || src[i] === '\t') i++; };
  const num = () => { const m = /^\d+/.exec(src.slice(i)); if (!m) return null; i += m[0].length; return +m[0]; };
  const err = (msg) => { throw new Error(msg); };

  function expr() {
    let node = term();
    for (;;) {
      ws(); const c = peek();
      if (c === '+' || c === '-') { i++; node = { op: c, a: node, b: term() }; } else return node;
    }
  }
  function term() {
    let node = factor();
    for (;;) {
      ws(); const c = peek();
      if (c === '*' || c === '/') { i++; node = { op: c, a: node, b: factor() }; } else return node;
    }
  }
  function factor() {
    ws();
    const c = peek();
    if (c === '-') { i++; return { op: 'neg', a: factor() }; }
    if (c === '+') { i++; return factor(); }
    if (c === '(') { i++; const n = expr(); ws(); if (peek() !== ')') err('Faltou fechar o parêntese.'); i++; return n; }
    const start = i;
    const n = num();
    if (peek() === 'd' && /^d(\d|%)/.test(src.slice(i))) return diceTerm(n == null ? 1 : n);
    if (n == null) err(i >= src.length ? 'A expressão terminou no meio.' : `Não entendi "${src.slice(start, start + 8)}".`);
    return { num: n };
  }
  function diceTerm(count) {
    i++; // 'd'
    let sides;
    if (peek() === '%') { i++; sides = 100; } else { sides = num(); if (sides == null) err('Faltou o número de lados do dado (ex.: d20).'); }
    if (count < 1 || count > MAX_DICE) err(`Dá para rolar de 1 a ${MAX_DICE} dados de uma vez.`);
    if (sides < 2 || sides > 1000) err('O dado precisa ter de 2 a 1000 lados.');
    dice += count; if (dice > MAX_DICE * 2) err('Dados demais nessa rolagem.');
    const t = { dice: true, n: count, s: sides, keep: null, k: 0, explode: false, cmp: null, cv: 0 };
    for (;;) {
      const rest = src.slice(i);
      let m;
      if ((m = /^(kh|kl|k)(\d*)/.exec(rest))) { i += m[0].length; t.keep = m[1] === 'kl' ? 'kl' : 'kh'; t.k = m[2] === '' ? 1 : +m[2]; continue; }
      if ((m = /^(dh|dl|d)(\d+)/.exec(rest))) { i += m[0].length; t.keep = m[1] === 'dh' ? 'kl' : 'kh'; t.k = Math.max(0, count - +m[2]); continue; }
      if (rest[0] === '!') { i++; t.explode = true; continue; }
      if ((m = /^(>=|<=|>|<|=)(\d+)/.exec(rest))) { i += m[0].length; t.cmp = m[1]; t.cv = +m[2]; continue; }
      break;
    }
    if (t.keep && (t.k < 0 || t.k > count)) t.k = Math.min(Math.max(t.k, 0), count);
    return t;
  }
  return { expr, ws, get pos() { return i; }, set pos(v) { i = v; } };
}

// lê uma rolagem; devolve a árvore e o texto que sobrou (motivo)
function parseOne(text) {
  const src = text.toLowerCase();
  const p = parser(src);
  p.ws();
  const tree = p.expr();
  p.ws();
  const rest = text.slice(p.pos).trim();
  if (rest && /^[\d(+\-*/]/.test(rest)) throw new Error(`Faltou + ou - antes de "${rest.slice(0, 10)}".`);
  return { tree, label: rest, expr: text.slice(0, p.pos).replace(/\s+/g, '') };
}

export function parse(expr) { return parseOne(String(expr || '').trim()).tree; }

// ---------------------------------------------------------------- rolar
function evaluate(node, ctx) {
  if (node.num != null) return { v: node.num, txt: String(node.num) };
  if (node.op === 'neg') { const a = evaluate(node.a, ctx); return { v: -a.v, txt: '-' + a.txt }; }
  if (node.op) {
    const a = evaluate(node.a, ctx), b = evaluate(node.b, ctx);
    let v;
    if (node.op === '+') v = a.v + b.v; else if (node.op === '-') v = a.v - b.v;
    else if (node.op === '*') v = a.v * b.v; else { if (b.v === 0) throw new Error('Divisão por zero.'); v = Math.floor(a.v / b.v); }
    return { v, txt: `${a.txt} ${node.op === '*' ? '×' : node.op === '/' ? '÷' : node.op} ${b.txt}` };
  }
  // dados
  const t = node;
  const count = t.n * (t.keep ? 1 : ctx.mult);
  const rolls = [];
  for (let j = 0; j < count; j++) {
    let r = rnd(t.s), guard = 0; const chain = [r];
    while (t.explode && r === t.s && guard++ < 20) { r = rnd(t.s); chain.push(r); }
    rolls.push({ v: chain.reduce((x, y) => x + y, 0), chain, first: chain[0] });
  }
  let kept = rolls.map((_, idx) => idx);
  if (t.keep) {
    const order = rolls.map((r, idx) => [r.v, idx]).sort((a, b) => (t.keep === 'kh' ? b[0] - a[0] : a[0] - b[0]));
    kept = order.slice(0, t.k).map((x) => x[1]);
  }
  const keptSet = new Set(kept);
  let v;
  if (t.cmp) {
    const ok = (x) => (t.cmp === '>=' ? x >= t.cv : t.cmp === '<=' ? x <= t.cv : t.cmp === '>' ? x > t.cv : t.cmp === '<' ? x < t.cv : x === t.cv);
    v = kept.filter((idx) => ok(rolls[idx].v)).length;
  } else {
    v = kept.reduce((s, idx) => s + rolls[idx].v, 0);
    if (t.keep && ctx.mult > 1) v *= ctx.mult;
  }
  if (t.s === 20) { ctx.d20 += 1; if (kept.length === 1 && !t.explode) ctx.nat = rolls[kept[0]].first; else ctx.multiD20 = true; }
  const list = rolls.map((r, idx) => {
    const s = r.chain.length > 1 ? r.chain.join('!+') : String(r.v);
    return keptSet.has(idx) ? s : '~' + s + '~';
  }).join(', ');
  const name = `${count}d${t.s}${t.keep ? t.keep + t.k : ''}${t.explode ? '!' : ''}${t.cmp ? t.cmp + t.cv : ''}`;
  return { v, txt: `${name} [${list}]${t.cmp ? ` = ${v} sucesso${v === 1 ? '' : 's'}` : ''}` };
}

function rollTree(tree, expr, mult) {
  const ctx = { mult, d20: 0, nat: null, multiD20: false };
  const r = evaluate(tree, ctx);
  const nat = ctx.d20 === 1 && !ctx.multiD20 ? ctx.nat : null;
  return { expr, total: r.v, detail: r.txt, nat };
}

// mult: multiplica só os dados (crítico de T20)
export function roll(expr, { mult = 1 } = {}) {
  const { tree, expr: e } = parseOne(String(expr || '').trim());
  return rollTree(tree, e, mult);
}

// Linha completa do Rollem: várias rolagens separadas por vírgula ou ";", repetição com "N#" e motivo no fim.
export function rollLine(line) {
  const text = String(line || '').trim();
  if (!text) throw new Error('Expressão vazia.');
  const parts = text.split(/[;,](?![^(]*\))/).map((s) => s.trim()).filter(Boolean);
  if (parts.length > 10) throw new Error('No máximo 10 rolagens de uma vez.');
  const results = []; const exprs = []; let label = '';
  for (const part of parts) {
    let rep = 1, body = part;
    const m = /^(\d+)\s*#\s*(.*)$/.exec(part);
    if (m) { rep = +m[1]; body = m[2]; if (rep < 1 || rep > 20) throw new Error('Repetição de 1 a 20 vezes (ex.: 3#1d20+5).'); }
    const { tree, label: lab, expr } = parseOne(body);
    if (lab) label = label ? label + ' / ' + lab : lab;
    exprs.push((m ? rep + '#' : '') + expr);
    for (let j = 0; j < rep; j++) results.push(rollTree(tree, expr, 1));
  }
  const first = results[0];
  return {
    expr: exprs.join(', '),
    total: first.total, detail: first.detail, nat: results.length === 1 ? first.nat : null,
    multi: results.length > 1 ? results : null, label,
  };
}
