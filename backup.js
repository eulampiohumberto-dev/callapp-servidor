// Backup das campanhas: exportar/importar como .zip (feito aqui mesmo, sem biblioteca),
// backup diário guardado no banco (7 dias), backup antes de cada atualização do servidor e restauração.
'use strict';
const zlib = require('zlib');
const crypto = require('crypto');

// ------------------------------------------------------------------ .zip (formato padrão: abre no Windows)
const CRC = (() => { const t = new Uint32Array(256); for (let n = 0; n < 256; n++) { let c = n; for (let k = 0; k < 8; k++) c = c & 1 ? 0xedb88320 ^ (c >>> 1) : c >>> 1; t[n] = c >>> 0; } return t; })();
function crc32(buf) { let c = 0xffffffff; for (let i = 0; i < buf.length; i++) c = CRC[(c ^ buf[i]) & 0xff] ^ (c >>> 8); return (c ^ 0xffffffff) >>> 0; }
function dosTime(d) {
  return { time: (d.getHours() << 11) | (d.getMinutes() << 5) | (d.getSeconds() >> 1), date: ((d.getFullYear() - 1980) << 9) | ((d.getMonth() + 1) << 5) | d.getDate() };
}
// files: [{ name, data: Buffer|string }]
function zipWrite(files, when = new Date()) {
  const parts = [], central = []; let off = 0;
  const { time, date } = dosTime(when);
  for (const f of files) {
    const name = Buffer.from(f.name, 'utf8');
    const raw = Buffer.isBuffer(f.data) ? f.data : Buffer.from(String(f.data), 'utf8');
    const def = zlib.deflateRawSync(raw, { level: 6 });
    const useDef = def.length < raw.length;
    const body = useDef ? def : raw, crc = crc32(raw);
    const h = Buffer.alloc(30);
    h.writeUInt32LE(0x04034b50, 0); h.writeUInt16LE(20, 4); h.writeUInt16LE(0x0800, 6); h.writeUInt16LE(useDef ? 8 : 0, 8);
    h.writeUInt16LE(time, 10); h.writeUInt16LE(date, 12); h.writeUInt32LE(crc, 14); h.writeUInt32LE(body.length, 18); h.writeUInt32LE(raw.length, 22);
    h.writeUInt16LE(name.length, 26); h.writeUInt16LE(0, 28);
    parts.push(h, name, body);
    const c = Buffer.alloc(46);
    c.writeUInt32LE(0x02014b50, 0); c.writeUInt16LE(20, 4); c.writeUInt16LE(20, 6); c.writeUInt16LE(0x0800, 8); c.writeUInt16LE(useDef ? 8 : 0, 10);
    c.writeUInt16LE(time, 12); c.writeUInt16LE(date, 14); c.writeUInt32LE(crc, 16); c.writeUInt32LE(body.length, 20); c.writeUInt32LE(raw.length, 24);
    c.writeUInt16LE(name.length, 28); c.writeUInt32LE(off, 42);
    central.push(c, name);
    off += h.length + name.length + body.length;
  }
  const cd = Buffer.concat(central);
  const end = Buffer.alloc(22);
  end.writeUInt32LE(0x06054b50, 0); end.writeUInt16LE(files.length, 8); end.writeUInt16LE(files.length, 10);
  end.writeUInt32LE(cd.length, 12); end.writeUInt32LE(off, 16);
  return Buffer.concat([...parts, cd, end]);
}
// devolve { nome: Buffer }; recusa zip estranho ou grande demais
function zipRead(buf, maxTotal = 400 * 1024 * 1024) {
  if (!Buffer.isBuffer(buf) || buf.length < 22) throw new Error('O arquivo não é um .zip.');
  let e = -1;
  for (let i = buf.length - 22; i >= Math.max(0, buf.length - 65557); i--) if (buf.readUInt32LE(i) === 0x06054b50) { e = i; break; }
  if (e < 0) throw new Error('O arquivo não é um .zip.');
  const n = buf.readUInt16LE(e + 10), cdOff = buf.readUInt32LE(e + 16);
  const out = {}; let p = cdOff, total = 0;
  for (let k = 0; k < n; k++) {
    if (buf.readUInt32LE(p) !== 0x02014b50) throw new Error('O .zip está danificado.');
    const method = buf.readUInt16LE(p + 10), crc = buf.readUInt32LE(p + 16), csize = buf.readUInt32LE(p + 20), usize = buf.readUInt32LE(p + 24);
    const nl = buf.readUInt16LE(p + 28), xl = buf.readUInt16LE(p + 30), cl = buf.readUInt16LE(p + 32), lo = buf.readUInt32LE(p + 42);
    const name = buf.toString('utf8', p + 46, p + 46 + nl);
    p += 46 + nl + xl + cl;
    if (name.endsWith('/')) continue;
    total += usize; if (total > maxTotal) throw new Error('O .zip é grande demais.');
    if (buf.readUInt32LE(lo) !== 0x04034b50) throw new Error('O .zip está danificado.');
    const start = lo + 30 + buf.readUInt16LE(lo + 26) + buf.readUInt16LE(lo + 28);
    const body = buf.subarray(start, start + csize);
    const data = method === 0 ? Buffer.from(body) : method === 8 ? zlib.inflateRawSync(body, { maxOutputLength: Math.max(usize, 1) }) : null;
    if (!data) throw new Error('O .zip usa uma compressão que o OtterQuest não conhece. Use o .zip que o próprio OtterQuest gerou.');
    if (crc32(data) !== crc) throw new Error('O .zip está danificado (conferência falhou em ' + name + ').');
    out[name] = data;
  }
  return out;
}

// ------------------------------------------------------------------ campanha <-> .zip
const FORMATO = 1;
const CHUNK = 512 * 1024; // backups guardados no banco em pedaços (o Turso aceita linhas menores)

function makeBackup({ db, q, now, rpgFlush, rpgEvict }) {
  const parse = (s) => { try { return JSON.parse(s); } catch { return null; } };

  async function snapshot(gid) {
    await rpgFlush();
    const g = await q('SELECT * FROM guilds WHERE id = ?').get(gid);
    if (!g) throw new Error('Campanha não encontrada.');
    const channels = await q('SELECT * FROM channels WHERE guild_id = ? ORDER BY position, id').all(gid);
    const cids = channels.map((c) => c.id);
    const inC = (col) => (cids.length ? `${col} IN (${cids.map(() => '?').join(',')})` : '0');
    const whispers = await q('SELECT * FROM whispers WHERE guild_id = ?').all(gid);
    const wids = whispers.map((w) => w.id);
    const msgs = await q(`SELECT * FROM messages WHERE ${inC('channel_id')}${wids.length ? ` OR whisper_id IN (${wids.map(() => '?').join(',')})` : ''} ORDER BY id`).all(...cids, ...wids);
    const mids = msgs.map((m) => m.id);
    const reactions = [];
    for (let i = 0; i < mids.length; i += 400) { const s = mids.slice(i, i + 400); reactions.push(...await q(`SELECT * FROM reactions WHERE message_id IN (${s.map(() => '?').join(',')})`).all(...s)); }
    const members = await q('SELECT m.user_id, m.nick, m.joined, u.username, u.display FROM members m JOIN users u ON u.id = m.user_id WHERE m.guild_id = ?').all(gid);
    const users = new Map(members.map((m) => [m.user_id, m.username]));
    for (const m of msgs) if (!users.has(m.user_id)) { const u = await q('SELECT username FROM users WHERE id = ?').get(m.user_id); if (u) users.set(m.user_id, u.username); }
    return {
      campanha: {
        formato: FORMATO, app: 'OtterQuest',
        guild: { id: g.id, name: g.name, owner_id: g.owner_id, color: g.color, description: g.description, icon: g.icon, settings: g.settings },
        users: Object.fromEntries(users), members,
        roles: await q('SELECT * FROM roles WHERE guild_id = ?').all(gid),
        member_roles: await q('SELECT * FROM member_roles WHERE guild_id = ?').all(gid),
        channels, whispers, messages: msgs, reactions,
        modlog: await q('SELECT * FROM modlog WHERE guild_id = ? ORDER BY id DESC LIMIT 2000').all(gid),
      },
      mesa: await q(`SELECT channel_id, path, parent, data, v, updated FROM rpg_docs WHERE ${inC('channel_id')}`).all(...cids),
      arquivos: await q('SELECT * FROM files WHERE guild_id = ?').all(gid),
      emojis: await q('SELECT name, data, ts FROM emojis WHERE guild_id = ?').all(gid).catch(() => []),
    };
  }
  // conteúdo que muda quando a campanha muda (para não guardar dois backups iguais seguidos)
  const contentHash = (s) => crypto.createHash('sha256').update(JSON.stringify(s)).digest('hex');

  function toZip(s, when = new Date()) {
    const g = s.campanha.guild;
    const leia = `Backup da campanha "${g.name}" feito pelo OtterQuest em ${when.toLocaleString('pt-BR', { timeZone: 'America/Sao_Paulo' })}.\r\n\r\n` +
      'Para restaurar: no OtterQuest, menu da campanha > Backup > Importar campanha (.zip).\r\n' +
      'campanha.json: canais, cargos, mensagens e sussurros.  mesa.json: mapas, tokens, fichas e imagens da mesa.  arquivos.json: arquivos e fotos enviados no chat.\r\n';
    return zipWrite([
      { name: 'LEIA-ME.txt', data: leia },
      { name: 'campanha.json', data: JSON.stringify(s.campanha) },
      { name: 'mesa.json', data: JSON.stringify(s.mesa) },
      { name: 'arquivos.json', data: JSON.stringify(s.arquivos) },
    ], when);
  }
  async function exportZip(gid) { return toZip(await snapshot(gid)); }

  function fromZip(buf) {
    const z = zipRead(buf);
    if (!z['campanha.json']) throw new Error('Esse .zip não é um backup de campanha do OtterQuest.');
    const campanha = parse(z['campanha.json'].toString('utf8'));
    if (!campanha || !['OtterQuest', 'CallApp'].includes(campanha.app) || !campanha.guild) throw new Error('Esse .zip não é um backup de campanha do OtterQuest.');
    if (campanha.formato > FORMATO) throw new Error('Esse backup é de uma versão mais nova do OtterQuest. Atualize o servidor primeiro.');
    return { campanha, mesa: parse(z['mesa.json']?.toString('utf8') || '[]') || [], arquivos: parse(z['arquivos.json']?.toString('utf8') || '[]') || [] };
  }

  // apaga o conteúdo da campanha (mas não a campanha nem os membros); usado antes de restaurar
  async function wipeContent(gid) {
    const cids = (await q('SELECT id FROM channels WHERE guild_id = ?').all(gid)).map((c) => c.id);
    rpgEvict(cids);
    await db.batch([
      { sql: 'DELETE FROM reactions WHERE message_id IN (SELECT id FROM messages WHERE channel_id IN (SELECT id FROM channels WHERE guild_id = ?))', args: [gid] },
      { sql: 'DELETE FROM reactions WHERE message_id IN (SELECT id FROM messages WHERE whisper_id IN (SELECT id FROM whispers WHERE guild_id = ?))', args: [gid] },
      { sql: 'DELETE FROM messages WHERE channel_id IN (SELECT id FROM channels WHERE guild_id = ?)', args: [gid] },
      { sql: 'DELETE FROM messages WHERE whisper_id IN (SELECT id FROM whispers WHERE guild_id = ?)', args: [gid] },
      { sql: 'DELETE FROM whispers WHERE guild_id = ?', args: [gid] },
      { sql: 'DELETE FROM files WHERE guild_id = ?', args: [gid] },
      { sql: 'DELETE FROM rpg_docs WHERE channel_id IN (SELECT id FROM channels WHERE guild_id = ?)', args: [gid] },
      { sql: 'DELETE FROM channels WHERE guild_id = ?', args: [gid] },
      { sql: 'DELETE FROM member_roles WHERE guild_id = ?', args: [gid] },
      { sql: 'DELETE FROM roles WHERE guild_id = ?', args: [gid] },
      { sql: 'DELETE FROM emojis WHERE guild_id = ?', args: [gid] },
    ], 'write');
  }

  // coloca o conteúdo do backup dentro da campanha gid (ids novos; as ligações entre eles são refeitas)
  // userMap: id antigo -> id neste servidor (quem não existe aqui vira `fallbackUid`)
  async function load(gid, s, fallbackUid) {
    const C = s.campanha;
    const uMap = new Map();
    for (const [oldId, username] of Object.entries(C.users || {})) {
      const u = await q('SELECT id FROM users WHERE username = ?').get(username);
      uMap.set(String(oldId), u ? u.id : fallbackUid);
    }
    const U = (id) => uMap.get(String(id)) ?? fallbackUid;
    const ins = async (sql, args) => (await q(sql).run(...args)).lastInsertRowid;
    const roleMap = new Map(), chMap = new Map(), wMap = new Map(), mMap = new Map(), fMap = new Map();
    for (const r of C.roles || []) roleMap.set(r.id, await ins('INSERT INTO roles (guild_id, name, color, perms, position, hoist, created) VALUES (?, ?, ?, ?, ?, ?, ?)', [gid, r.name, r.color, r.perms, r.position, r.hoist, r.created]));
    const members = new Set((await q('SELECT user_id FROM members WHERE guild_id = ?').all(gid)).map((m) => m.user_id));
    for (const mr of C.member_roles || []) {
      const uid = U(mr.user_id), rid = roleMap.get(mr.role_id);
      if (rid && members.has(uid)) await q('INSERT OR IGNORE INTO member_roles (guild_id, user_id, role_id) VALUES (?, ?, ?)').run(gid, uid, rid);
    }
    // canal privado: os cargos que veem o canal viram os ids novos
    const allowOf = (c) => { try { const a = c.allow_roles ? JSON.parse(c.allow_roles).map((r) => roleMap.get(r)).filter(Boolean) : []; return a.length ? JSON.stringify(a) : null; } catch { return null; } };
    for (const c of C.channels || []) chMap.set(c.id, await ins('INSERT INTO channels (guild_id, name, type, position, created, category, announce, media, archived, allow_roles, forum, slowmode, space, tool_off, bastidores) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)', [gid, c.name, c.type, c.position, c.created, c.category ?? null, c.announce ?? null, c.media ?? null, c.archived ?? null, allowOf(c), c.forum ?? null, c.slowmode ?? null, c.space ?? null, c.tool_off ?? null, c.bastidores ?? null]));
    for (const w of C.whispers || []) {
      const us = (parse(w.users) || []).map(U);
      // canal privado jogador + mestre: guarda o dono (com o id novo) e o nome
      wMap.set(w.id, await ins('INSERT INTO whispers (guild_id, users, created, priv_owner, priv_name) VALUES (?, ?, ?, ?, ?)', [gid, JSON.stringify([...new Set(us)]), w.created, w.priv_owner != null ? U(w.priv_owner) : null, w.priv_name ?? null]));
    }
    for (const f of s.arquivos || []) {
      const id = crypto.randomBytes(12).toString('hex');
      fMap.set(f.id, id);
      await q('INSERT INTO files (id, guild_id, user_id, name, mime, size, data, created) VALUES (?, ?, ?, ?, ?, ?, ?, ?)').run(id, gid, U(f.user_id), f.name, f.mime, f.size, f.data, f.created);
    }
    for (const e of C.emojis || []) await q('INSERT OR IGNORE INTO emojis (guild_id, name, data, by_id, ts) VALUES (?, ?, ?, ?, ?)').run(gid, e.name, e.data, 0, e.ts || Date.now());
    const pending = [], pendingTh = [];
    for (const m of C.messages || []) {
      const cid = m.whisper_id ? null : chMap.get(m.channel_id);
      const wid = m.whisper_id ? wMap.get(m.whisper_id) : null;
      if (!cid && !wid) continue;
      const meta = parse(m.meta);
      if (meta?.files) meta.files = meta.files.map((f) => ({ ...f, id: fMap.get(f.id) || f.id }));
      if (meta?.mentions) meta.mentions = meta.mentions.map(U);
      const vis = parse(m.vis);
      const id = await ins('INSERT INTO messages (channel_id, user_id, content, ts, edited, reply_to, meta, pinned, vis, whisper_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
        [cid ?? m.channel_id ?? 0, U(m.user_id), m.content, m.ts, m.edited ?? null, null, meta ? JSON.stringify(meta) : null, m.pinned ?? null, vis ? JSON.stringify(vis.map(U)) : null, wid]);
      mMap.set(m.id, id);
      if (m.reply_to) pending.push([id, m.reply_to]);
      if (m.thread_of) pendingTh.push([id, m.thread_of]);
    }
    for (const [id, old] of pending) if (mMap.has(old)) await q('UPDATE messages SET reply_to = ? WHERE id = ?').run(mMap.get(old), id);
    for (const [id, old] of pendingTh) if (mMap.has(old)) await q('UPDATE messages SET thread_of = ? WHERE id = ?').run(mMap.get(old), id); // tópicos
    for (const r of C.reactions || []) if (mMap.has(r.message_id)) await q('INSERT OR IGNORE INTO reactions (message_id, user_id, emoji) VALUES (?, ?, ?)').run(mMap.get(r.message_id), U(r.user_id), r.emoji);
    // mesa: dono das fichas/tokens e quem rolou viram os ids deste servidor
    const stmts = [];
    for (const d of s.mesa || []) {
      const cid = chMap.get(d.channel_id); if (!cid) continue;
      const data = parse(d.data);
      if (data && typeof data === 'object') for (const k of ['owner', 'by', 'uid']) if (data[k] != null && uMap.has(String(data[k]))) data[k] = String(U(data[k]));
      stmts.push({ sql: 'INSERT OR REPLACE INTO rpg_docs (channel_id, path, parent, data, v, updated) VALUES (?, ?, ?, ?, ?, ?)', args: [cid, d.path, d.parent, JSON.stringify(data), d.v || 1, d.updated || now()] });
      if (stmts.length >= 200) await db.batch(stmts.splice(0), 'write');
    }
    if (stmts.length) await db.batch(stmts, 'write');
    // configurações: o canal do chat da mesa aponta para o canal novo
    const st = parse(C.guild.settings) || {};
    if (st.mesaChat != null && chMap.has(Number(st.mesaChat))) st.mesaChat = chMap.get(Number(st.mesaChat));
    // espaços: os cargos de "quem vê" viram os ids novos
    if (Array.isArray(st.espacos)) for (const e of st.espacos) { const r = (Array.isArray(e.roles) ? e.roles : []).map((x) => roleMap.get(x)).filter(Boolean); e.roles = r.length ? r : null; }
    await q('UPDATE guilds SET description = ?, icon = ?, color = ?, settings = ? WHERE id = ?').run(C.guild.description ?? null, C.guild.icon ?? null, C.guild.color, JSON.stringify(st), gid);
    return { channels: chMap.size, messages: mMap.size, mesa: (s.mesa || []).length, arquivos: fMap.size };
  }

  // ---------------------------------------------------------------- backups guardados no banco
  async function store(gid, kind, zip, hash) {
    const id = (await q('INSERT INTO backups (guild_id, kind, created, size, hash) VALUES (?, ?, ?, ?, ?)').run(gid, kind, now(), zip.length, hash || '')).lastInsertRowid;
    const b64 = zip.toString('base64');
    const stmts = [];
    for (let i = 0, n = 0; i < b64.length; i += CHUNK, n++) stmts.push({ sql: 'INSERT INTO backup_chunks (backup_id, n, data) VALUES (?, ?, ?)', args: [id, n, b64.slice(i, i + CHUNK)] });
    for (let i = 0; i < stmts.length; i += 20) await db.batch(stmts.slice(i, i + 20), 'write');
    return id;
  }
  async function readStored(id) {
    const rows = await q('SELECT data FROM backup_chunks WHERE backup_id = ? ORDER BY n').all(id);
    if (!rows.length) throw new Error('Backup não encontrado.');
    return Buffer.from(rows.map((r) => r.data).join(''), 'base64');
  }
  async function prune(gid, kind, keep) {
    const old = await q('SELECT id FROM backups WHERE guild_id = ? AND kind = ? ORDER BY created DESC LIMIT -1 OFFSET ?').all(gid, kind, keep);
    for (const r of old) await db.batch([{ sql: 'DELETE FROM backup_chunks WHERE backup_id = ?', args: [r.id] }, { sql: 'DELETE FROM backups WHERE id = ?', args: [r.id] }], 'write');
  }
  const KEEP = { diario: 7, atualizacao: 3, manual: 5, 'antes-de-restaurar': 3 };
  // faz o backup; se nada mudou desde o último do mesmo tipo, não guarda outro igual
  async function backupGuild(gid, kind) {
    const s = await snapshot(gid);
    const hash = contentHash(s);
    if (kind === 'diario') {
      const last = await q("SELECT hash FROM backups WHERE guild_id = ? AND kind = 'diario' ORDER BY created DESC LIMIT 1").get(gid);
      if (last && last.hash === hash) { await q("UPDATE backups SET created = ? WHERE guild_id = ? AND kind = 'diario' AND hash = ? AND id = (SELECT MAX(id) FROM backups WHERE guild_id = ? AND kind = 'diario')").run(now(), gid, hash, gid); return null; }
    }
    const id = await store(gid, kind, toZip(s), hash);
    await prune(gid, kind, KEEP[kind] ?? 5);
    return id;
  }
  async function list(gid) {
    return q('SELECT id, kind, created, size FROM backups WHERE guild_id = ? ORDER BY created DESC').all(gid);
  }
  async function deleteAllOf(gid) {
    await db.batch([{ sql: 'DELETE FROM backup_chunks WHERE backup_id IN (SELECT id FROM backups WHERE guild_id = ?)', args: [gid] }, { sql: 'DELETE FROM backups WHERE guild_id = ?', args: [gid] }], 'write');
  }
  // diário: a cada hora confere quem está há mais de 24 h sem backup (o servidor gratuito dorme; ao acordar, confere)
  let running = false;
  async function dailyTick() {
    if (running) return; running = true;
    try {
      for (const g of await q('SELECT id FROM guilds').all()) {
        const last = await q("SELECT MAX(created) AS t FROM backups WHERE guild_id = ? AND kind = 'diario'").get(g.id);
        if (!last?.t || now() - last.t > 23.5 * 3600000) { try { await backupGuild(g.id, 'diario'); } catch (e) { console.error('backup diário', g.id, e.message); } }
      }
    } finally { running = false; }
  }
  // antes de cada atualização: quando o servidor sobe com uma versão diferente da última que rodou
  async function beforeUpdate(version) {
    const row = await q("SELECT v FROM kv WHERE k = 'versao'").get();
    if (row?.v === version) return false;
    if (row) for (const g of await q('SELECT id FROM guilds').all()) { try { await backupGuild(g.id, 'atualizacao'); } catch (e) { console.error('backup da atualização', g.id, e.message); } }
    await q("INSERT INTO kv (k, v) VALUES ('versao', ?) ON CONFLICT(k) DO UPDATE SET v = excluded.v").run(version);
    return !!row;
  }
  async function lastTs(gid) {
    const r = gid == null ? await q('SELECT MAX(created) AS t FROM backups').get() : await q('SELECT MAX(created) AS t FROM backups WHERE guild_id = ?').get(gid);
    return r?.t || null;
  }
  // espaço que os backups ocupam no banco (o Turso grátis tem limite de espaço)
  async function totalBytes() {
    const r = await q('SELECT COALESCE(SUM(size), 0) AS s FROM backups').get();
    return Number(r?.s || 0);
  }
  return { exportZip, fromZip, wipeContent, load, backupGuild, readStored, list, deleteAllOf, dailyTick, beforeUpdate, lastTs, totalBytes, snapshot };
}

module.exports = { zipWrite, zipRead, crc32, makeBackup };
