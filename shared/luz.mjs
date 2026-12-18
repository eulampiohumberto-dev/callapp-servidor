// Luz e escuridão da mesa: paredes e portas bloqueiam a visão; luzes com raio claro e penumbra;
// visão no escuro por token. Código puro (testes no Node); o desenho fica em map.js.
// Pontos em pixels do mapa. Metros viram pixels pela grade: 1 quadrado = 1,5 m.

export const ALCANCE_CURTO_M = 9; // visão no escuro / na penumbra valem em alcance curto
export const mParaPx = (m, gridSize) => (Number(m) || 0) / 1.5 * gridSize;

// predefinições (raio em metros; o livro dá um raio só: claro até ali). Vela e fogueira: o livro não dá números
export const PRESETS = {
  tocha: { nome: 'Tocha', c: 9, p: 9, dur: 'cena' },
  lampiao: { nome: 'Lampião', c: 15, p: 15, dur: 'cena' },
  luz: { nome: 'Magia Luz', c: 6, p: 6, dur: 'cena' },
  vela: { nome: 'Vela (regra da casa)', c: 1.5, p: 3 },
  fogueira: { nome: 'Fogueira (regra da casa)', c: 6, p: 9 },
  globo: { nome: 'Globo de luz (regra da casa)', c: 3, p: 3, dur: 'cena' },
  escuridao: { nome: 'Escuridão (magia)', c: 6, p: 6, dur: 'cena', esc: true }, // L14: apaga a luz dentro da área
};
export const TIPOS_PAREDE = { normal: 'Parede', janela: 'Janela (deixa ver, não deixa passar)', cortina: 'Cortina (não deixa ver, deixa passar)' };
export const VISOES = { normal: 'Visão normal', penumbra: 'Visão na penumbra', escuro: 'Visão no escuro', percepcao: 'Percepção às cegas (9 m)', cego: 'Cego' };
export const AMBIENTES = { claro: 'Iluminada', penumbra: 'Escuridão leve', escuro: 'Escuridão total' };

// o que bloqueia a visão e a luz agora: parede e cortina sempre; janela não; porta só fechada
// lado: 0 = bloqueia dos dois lados; 1 ou -1 = parede de um lado só (L3): bloqueia só quem está do lado de trás
// cortina (spec L3): bloqueia a visão mas deixa a luz passar; por isso vem marcada e a luz usa semCortina()
// L5: a porta aberta põe um vão na parede que está por baixo dela (a porta pode ser arrastada sobre uma parede inteira)
const COLINEAR_TOL = 8; // px: distância máxima da porta à linha da parede para contar como "sobre a parede"
function cortaVao(partes, w, p) {
  const dx = w.b[0] - w.a[0], dy = w.b[1] - w.a[1], len2 = dx * dx + dy * dy;
  if (!len2) return partes;
  const len = Math.sqrt(len2);
  // a porta tem que estar sobre a linha da parede (distância perpendicular pequena nas duas pontas)
  const distLinha = (q) => Math.abs((q[0] - w.a[0]) * dy - (q[1] - w.a[1]) * dx) / len;
  if (distLinha(p.a) > COLINEAR_TOL || distLinha(p.b) > COLINEAR_TOL) return partes;
  const tDe = (q) => ((q[0] - w.a[0]) * dx + (q[1] - w.a[1]) * dy) / len2; // 0 = ponta a da parede, 1 = ponta b
  const t0 = Math.min(tDe(p.a), tDe(p.b)), t1 = Math.max(tDe(p.a), tDe(p.b));
  return partes.flatMap(([u0, u1]) => {
    if (t1 <= u0 || t0 >= u1) return [[u0, u1]];
    const r = [];
    if (t0 > u0) r.push([u0, t0]);
    if (t1 < u1) r.push([t1, u1]);
    return r;
  });
}
export const bloqueios = (paredes) => {
  const todas = Object.values(paredes || {}).filter((w) => w);
  const abertas = todas.filter((w) => w.d && w.o);
  return todas.filter((w) => w.tipo !== 'janela' && !(w.d && w.o)).flatMap((w) => {
    let partes = [[0, 1]];
    for (const p of abertas) partes = cortaVao(partes, w, p);
    const at = (t) => ({ x: w.a[0] + (w.b[0] - w.a[0]) * t, y: w.a[1] + (w.b[1] - w.a[1]) * t });
    return partes.filter(([u0, u1]) => u1 - u0 > 1e-6).map(([u0, u1]) => ({ a: at(u0), b: at(u1), lado: w.lado || 0, cortina: w.tipo === 'cortina', andar: w.andar || 0 }));
  });
};
// L7: uma luz (ou um token) do andar F só é bloqueada por paredes do andar F ou de andares acima
export const segsDoAndar = (segs, andar) => segs.filter((s) => (s.andar ?? 0) >= (andar ?? 0));
export const semCortina = (segs) => segs.filter((s) => !s.cortina);
// de que lado da parede está o ponto: 1 ou -1 (mesmo critério de sinal do cruzamento)
const ladoDe = (s, p) => Math.sign((s.b.x - s.a.x) * (p.y - s.a.y) - (s.b.y - s.a.y) * (p.x - s.a.x));

// cruzamento do raio o + t·d (t ≥ 0) com o segmento a–b; devolve t ou null
function raioSeg(o, d, a, b) {
  const sx = b.x - a.x, sy = b.y - a.y, den = d.x * sy - d.y * sx;
  if (Math.abs(den) < 1e-12) return null;
  const t = ((a.x - o.x) * sy - (a.y - o.y) * sx) / den, u = ((a.x - o.x) * d.y - (a.y - o.y) * d.x) / den;
  return t >= 0 && u >= 0 && u <= 1 ? t : null;
}
// os dois segmentos se cruzam (sem contar encostar na ponta)?
function cruza(p1, p2, a, b) {
  const d1 = (b.x - a.x) * (p1.y - a.y) - (b.y - a.y) * (p1.x - a.x);
  const d2 = (b.x - a.x) * (p2.y - a.y) - (b.y - a.y) * (p2.x - a.x);
  const d3 = (p2.x - p1.x) * (a.y - p1.y) - (p2.y - p1.y) * (a.x - p1.x);
  const d4 = (p2.x - p1.x) * (b.y - p1.y) - (p2.y - p1.y) * (b.x - p1.x);
  return ((d1 > 0 && d2 < 0) || (d1 < 0 && d2 > 0)) && ((d3 > 0 && d4 < 0) || (d3 < 0 && d4 > 0));
}
// dá para ver (ou a luz chega) de a até b sem parede no meio?
// a parede de um lado só não bloqueia quem está do lado da frente (a origem a)
export const temLinha = (a, b, segs) => !segs.some((s) => cruza(a, b, s.a, s.b) && !(s.lado && ladoDe(s, a) === s.lado));

// área que se vê de o até o raio (polígono, lista de pontos em ordem de ângulo)
export function poligonoVisao(o, segs, raio, lados = 64) {
  const perto = segs.filter((s) => distSeg(o, s.a, s.b) <= raio);
  const angs = [];
  for (const s of perto) for (const p of [s.a, s.b]) { const a = Math.atan2(p.y - o.y, p.x - o.x); angs.push(a - 1e-4, a, a + 1e-4); }
  for (let i = 0; i < lados; i++) angs.push(-Math.PI + (i * 2 * Math.PI) / lados);
  angs.sort((x, y) => x - y);
  const pts = [];
  for (const a of angs) {
    const d = { x: Math.cos(a), y: Math.sin(a) };
    let t = raio;
    for (const s of perto) { const k = raioSeg(o, d, s.a, s.b); if (k != null && k < t) t = k; }
    pts.push({ x: o.x + d.x * t, y: o.y + d.y * t });
  }
  return pts;
}
export function distSeg(p, a, b) {
  const dx = b.x - a.x, dy = b.y - a.y, L = dx * dx + dy * dy;
  const t = L ? Math.max(0, Math.min(1, ((p.x - a.x) * dx + (p.y - a.y) * dy) / L)) : 0;
  return Math.hypot(p.x - (a.x + t * dx), p.y - (a.y + t * dy));
}
export function dentro(p, poly) {
  let ok = false;
  for (let i = 0, j = poly.length - 1; i < poly.length; j = i++) {
    const a = poly[i], b = poly[j];
    if ((a.y > p.y) !== (b.y > p.y) && p.x < ((b.x - a.x) * (p.y - a.y)) / (b.y - a.y) + a.x) ok = !ok;
  }
  return ok;
}

// luzes do mapa + tochas carregadas pelos tokens → [{ x, y, claro, penumbra }] em pixels
export function fontesDeLuz(luzes, tokens, gridSize) {
  const out = [];
  // L14: fonte de escuridão (l.esc) escurece a área em vez de iluminar
  // L9: cone = ang (graus, 360 ou ausente = círculo) e dir (radianos, direção do eixo no desenho)
  for (const l of Object.values(luzes || {})) if (l && !l.off) out.push({ x: l.x, y: l.y, claro: mParaPx(l.c, gridSize), penumbra: mParaPx(Math.max(l.c || 0, l.p || 0), gridSize), esc: !!l.esc, andar: l.andar || 0, cor: l.cor || '', inten: l.inten ?? 1, sec: !!l.sec, suave: !!l.suave, tremula: !!l.tremula, ang: l.ang, dir: ((Number(l.dir) || 0) * Math.PI) / 180 });
  for (const t of tokens || []) if (t.luz && !t.luz.off && (t.luz.c || t.luz.p)) {
    const h = ((t.size || 1) * gridSize) / 2;
    // o cone do token segue a frente dele: rot 0 aponta para cima (como na seta do token), por isso -90
    out.push({ x: t.x + h, y: t.y + h, claro: mParaPx(t.luz.c, gridSize), penumbra: mParaPx(Math.max(t.luz.c || 0, t.luz.p || 0), gridSize), token: t.id, andar: t.andar || 0, cor: t.luz.cor || '', inten: t.luz.inten ?? 1, sec: !!t.luz.sec, suave: !!t.luz.suave, tremula: !!t.luz.tremula, ang: t.luz.ang, dir: (((Number(t.rot) || 0) - 90 + (Number(t.luz.dir) || 0)) * Math.PI) / 180 });
  }
  return out;
}
// L1: a borda da névoa (célula coberta encostada numa descoberta) vira parede para visão e luz.
// f = { on, cols, rows, x0, y0, size, cells } com cells em string ('1'/'0') ou Uint8Array
export function bordasDaGrade(f) {
  if (!f || !f.on || !f.cells) return [];
  const on = (v) => v === 1 || v === '1';
  const at = (c, r) => (c < 0 || r < 0 || c >= f.cols || r >= f.rows ? false : on(f.cells[r * f.cols + c]));
  const X = (c) => f.x0 + c * f.size, Y = (r) => f.y0 + r * f.size, out = [];
  for (let r = 0; r < f.rows; r++) for (let c = 0; c < f.cols; c++) {
    if (!at(c, r)) continue;
    if (!at(c, r - 1)) out.push({ a: { x: X(c), y: Y(r) }, b: { x: X(c + 1), y: Y(r) } });
    if (!at(c, r + 1)) out.push({ a: { x: X(c), y: Y(r + 1) }, b: { x: X(c + 1), y: Y(r + 1) } });
    if (!at(c - 1, r)) out.push({ a: { x: X(c), y: Y(r) }, b: { x: X(c), y: Y(r + 1) } });
    if (!at(c + 1, r)) out.push({ a: { x: X(c + 1), y: Y(r) }, b: { x: X(c + 1), y: Y(r + 1) } });
  }
  return out;
}
// L20: sentido de visão que a raça dá, conferido no texto dos livros de Tormenta20 (Livro Básico e Heróis de Arton):
// Anão (Conhecimento das Rochas), Goblin (Espelunqueiro), Golem (Criatura Artificial), Trog (Reptiliano),
// Aggelus e Sulfure (Herança Divina): visão no escuro. Elfo (Sentidos Élficos), Eiradaan (Essência Feérica),
// Sátiro (Festeiro Feérico): visão na penumbra. Kobold vem da regra da casa do spec (é monstro nas Ameaças).
export const SENTIDOS_RACA = { anao: 'escuro', goblin: 'escuro', golem: 'escuro', trog: 'escuro', aggelus: 'escuro', sulfure: 'escuro', kobold: 'escuro',
  elfo: 'penumbra', eiradaan: 'penumbra', satiro: 'penumbra' };
const semAcento = (s) => s.normalize('NFD').replace(/[\u0300-\u036f]/g, '');
export function visaoDaFicha(campos) {
  const txt = semAcento(Object.values(campos || {}).filter((v) => typeof v === 'string').join(' ').toLowerCase());
  if (/percepcao as cegas/.test(txt)) return 'percepcao';
  if (/visao no escuro/.test(txt)) return 'escuro';
  if (/visao na penumbra/.test(txt)) return 'penumbra';
  for (const [k, v] of Object.entries(SENTIDOS_RACA)) if (new RegExp('\\b' + k + '\\b').test(txt)) return v;
  return 'normal';
}
// L24: alcance da percepção às cegas que a ficha dá ("Percepção às cegas (18 m)"); null se a ficha não diz
export function alcanceDaFicha(campos) {
  const txt = Object.values(campos || {}).filter((v) => typeof v === 'string').join(' ').toLowerCase();
  const m = txt.match(/percep[cç][aã]o [àa]s cegas[^0-9\n]{0,24}?(\d+(?:[.,]\d+)?)\s*m\b/);
  return m ? parseFloat(m[1].replace(',', '.')) : null;
}
// L9: o ponto está dentro do setor do cone? (sem ângulo ou 360 = círculo inteiro)
export function dentroCone(f, p) {
  if (!(f.ang > 0) || f.ang >= 360) return true;
  const a = Math.atan2(p.y - f.y, p.x - f.x);
  const d = Math.abs((((a - (f.dir || 0)) % (2 * Math.PI)) + 3 * Math.PI) % (2 * Math.PI) - Math.PI);
  return d <= (f.ang * Math.PI) / 360;
}
// L15: área de Luz (claro) que encosta numa área de Escuridão: a mesa avisa o mestre para ele decidir qual some
export function conflitosLuzEscuridao(fontes) {
  const out = [];
  const esc = (fontes || []).filter((f) => f.esc), luz = (fontes || []).filter((f) => !f.esc && f.claro > 0);
  for (const e of esc) for (const l of luz) if (Math.hypot(l.x - e.x, l.y - e.y) <= e.claro + l.claro) out.push({ luz: l, escuridao: e });
  return out;
}
const ORDEM = { escuro: 0, penumbra: 1, claro: 2 };
// L18 (opção B, "o maior"): a área pintada só clareia. Em cada quadrado vale o nível mais forte entre a
// luz ambiente e a área (penumbra ou claro); área escura não escurece a luz natural. As luzes somam por cima.
export const ambienteComArea = (ambiente, area) => (area !== 'escuro' && (ORDEM[area] ?? -1) > (ORDEM[ambiente] ?? 0) ? area : ambiente);
// quanta luz chega num ponto: 'claro', 'penumbra' ou 'escuro' (o ambiente é o mínimo)
// ambiente: nível fixo ('claro' | 'penumbra' | 'escuro') ou função p → nível (áreas pintadas, L17/L18)
export function nivelEm(p, fontes, segs, ambiente = 'escuro') {
  const amb = typeof ambiente === 'function' ? ambiente(p) : ambiente;
  let n = ORDEM[amb] ?? 0;
  for (const f of fontes) {
    if (f.esc || n === 2) continue;
    const d = Math.hypot(p.x - f.x, p.y - f.y);
    if (d > f.penumbra && d > f.claro) continue;
    if (!dentroCone(f, p)) continue; // L9: fora do setor do cone não chega luz
    if (!temLinha(f, p, segsDoAndar(segs, f.andar))) continue;
    n = Math.max(n, d <= f.claro ? 2 : 1);
  }
  // L14: escuridão dentro da sua área (com linha livre) apaga a luz de fora
  if (fontes.some((f) => f.esc && Math.hypot(p.x - f.x, p.y - f.y) <= f.claro && temLinha(f, p, segs))) return 'escuro';
  return ['escuro', 'penumbra', 'claro'][n];
}
// um observador (token) vê o ponto? linha livre e luz suficiente, ou visão no escuro / na penumbra em alcance curto
// segsLuz: paredes que bloqueiam a luz (sem cortina); segs: paredes que bloqueiam a visão
export function observadorVe(obs, p, fontes, segs, ambiente, gridSize, segsLuz = segs) {
  // L24: percepção às cegas: sem depender de luz; dentro de 9 m; cortinas/ilusões não atrapalham
  if (obs.visao === 'percepcao') return Math.hypot(p.x - obs.x, p.y - obs.y) <= mParaPx(obs.alcance > 0 ? obs.alcance : ALCANCE_CURTO_M, gridSize) && temLinha(obs, p, segsDoAndar(segsLuz, obs.andar));
  if (obs.visao === 'cego' || !temLinha(obs, p, segsDoAndar(segs, obs.andar))) return false;
  const nivel = nivelEm(p, fontes, segsLuz, ambiente);
  if (nivel === 'claro') return true;
  const curto = Math.hypot(p.x - obs.x, p.y - obs.y) <= mParaPx(ALCANCE_CURTO_M, gridSize);
  if (nivel === 'penumbra') return true; // na penumbra se vê (com camuflagem leve); visão na penumbra tira a camuflagem
  return obs.visao === 'escuro' && curto;
}
// camuflagem por escuridão para quem ataca de obs até p: null, 'leve' (20%) ou 'total' (50%)
export function camuflagemPorLuz(obs, p, fontes, segs, ambiente, gridSize) {
  const nivel = nivelEm(p, fontes, segs, ambiente);
  const curto = Math.hypot(p.x - obs.x, p.y - obs.y) <= mParaPx(ALCANCE_CURTO_M, gridSize);
  if (nivel === 'claro') return null;
  if (nivel === 'penumbra') return (obs.visao === 'penumbra' || obs.visao === 'escuro') && curto ? null : 'leve';
  return obs.visao === 'escuro' && curto ? null : 'total';
}

// "Revelar sala": a partir de uma célula, junta as vizinhas até bater numa parede (qualquer tipo, porta aberta ou fechada).
// centro(c, r) → {x, y}; paredes = { id: { a:[x,y], b:[x,y] } }. Passou de max células = a sala não está fechada → null.
export function salaDe(c0, r0, cols, rows, centro, paredes, max = 3000) {
  // cada parede é esticada meio pixel nas pontas: as emendas entre paredes ficam fechadas
  const segs = Object.values(paredes || {}).filter((w) => w && w.a && w.b).map((w) => {
    const dx = w.b[0] - w.a[0], dy = w.b[1] - w.a[1], k = 0.5 / (Math.hypot(dx, dy) || 1);
    return { a: { x: w.a[0] - dx * k, y: w.a[1] - dy * k }, b: { x: w.b[0] + dx * k, y: w.b[1] + dy * k } };
  });
  if (c0 < 0 || r0 < 0 || c0 >= cols || r0 >= rows) return null;
  const vis = new Uint8Array(cols * rows), fila = [[c0, r0]], out = [];
  vis[r0 * cols + c0] = 1;
  while (fila.length) {
    const [c, r] = fila.pop(); out.push(r * cols + c);
    if (out.length > max) return null;
    const a = centro(c, r);
    for (const [dc, dr] of [[1, 0], [-1, 0], [0, 1], [0, -1]]) {
      const nc = c + dc, nr = r + dr;
      if (nc < 0 || nr < 0 || nc >= cols || nr >= rows || vis[nr * cols + nc]) continue;
      if (!temLinha(a, centro(nc, nr), segs)) continue;
      vis[nr * cols + nc] = 1; fila.push([nc, nr]);
    }
  }
  return out;
}
