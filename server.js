// Servidor central do OtterQuest.
// Guarda contas, servidores, canais e mensagens e faz a "apresentação" entre os PCs para a voz.
// Voz e vídeo vão direto de PC para PC (ou pelo TURN), não passam por aqui.
//
// Variáveis de ambiente:
//   PORT=8080                       porta HTTP/WebSocket
//   TURSO_DATABASE_URL=libsql://... banco na nuvem (Turso). Sem ela, usa um arquivo local:
//   DB_PATH=./callapp.db            arquivo do banco local
//   TURSO_AUTH_TOKEN=...            token do Turso
//   TURN_URLS=turn:host:3478,...    (opcional) servidores TURN, separados por vírgula
//   TURN_USERNAME / TURN_CREDENTIAL (opcional) credenciais do TURN
'use strict';
const http = require('http');
const crypto = require('crypto');
const path = require('path');
const { createClient } = require('@libsql/client');
const { WebSocketServer } = require('ws');
const { makeBackup, zipWrite, zipRead } = require('./backup.js');
const dns = require('dns').promises;
const TOTP = require('./totp.js');
const net = require('net');
const VERSION = process.env.CALLAPP_VERSION || require('./package.json').version; // (CALLAPP_VERSION só nos testes)
const STARTED = Date.now();
// build: 8 primeiros caracteres do SHA-256 deste server.js (calculado ao iniciar), para saber QUAL codigo esta no ar
const BUILD = (() => { try { return crypto.createHash('sha256').update(require('fs').readFileSync(__filename)).digest('hex').slice(0, 8); } catch { return null; } })();

const PORT = Number(process.env.PORT) || 8080;
const DB_PATH = process.env.DB_PATH || path.join(__dirname, 'callapp.db');
// limpa espaços, aspas e quebras de linha que às vezes vêm junto ao colar
const clean = (v) => String(v || '').replace(/\s+/g, '').replace(/^["']|["']$/g, '');
const TURSO_URL = clean(process.env.TURSO_DATABASE_URL).replace(/^libsql:\/\//, 'https://');
const TURSO_TOKEN = clean(process.env.TURSO_AUTH_TOKEN);
const REMOTE = !!TURSO_URL;
const LOG = process.env.CALLAPP_LOG ? (...a) => console.log('[srv]', ...a) : () => {};

// ------------------------------------------------------------------ banco de dados
const db = createClient(REMOTE
  ? { url: TURSO_URL, authToken: TURSO_TOKEN }
  : { url: 'file:' + DB_PATH.replace(/\\/g, '/') });

const SCHEMA = `
  CREATE TABLE IF NOT EXISTS users (
    id INTEGER PRIMARY KEY, username TEXT NOT NULL UNIQUE COLLATE NOCASE, display TEXT NOT NULL,
    color TEXT NOT NULL, pass TEXT NOT NULL, created INTEGER NOT NULL);
  CREATE TABLE IF NOT EXISTS sessions (token TEXT PRIMARY KEY, user_id INTEGER NOT NULL, created INTEGER NOT NULL);
  CREATE TABLE IF NOT EXISTS guilds (id INTEGER PRIMARY KEY, name TEXT NOT NULL, owner_id INTEGER NOT NULL, color TEXT NOT NULL, created INTEGER NOT NULL);
  CREATE TABLE IF NOT EXISTS members (guild_id INTEGER NOT NULL, user_id INTEGER NOT NULL, joined INTEGER NOT NULL, PRIMARY KEY (guild_id, user_id));
  CREATE INDEX IF NOT EXISTS members_user ON members(user_id);
  CREATE TABLE IF NOT EXISTS channels (
    id INTEGER PRIMARY KEY, guild_id INTEGER NOT NULL, name TEXT NOT NULL,
    type TEXT NOT NULL CHECK (type IN ('text','voice','rpg')), position INTEGER NOT NULL, created INTEGER NOT NULL);
  CREATE INDEX IF NOT EXISTS channels_guild ON channels(guild_id);
  CREATE TABLE IF NOT EXISTS rpg_docs (
    channel_id INTEGER NOT NULL, path TEXT NOT NULL, parent TEXT NOT NULL, data TEXT NOT NULL,
    v INTEGER NOT NULL DEFAULT 1, updated INTEGER NOT NULL, PRIMARY KEY (channel_id, path));
  CREATE INDEX IF NOT EXISTS rpg_docs_parent ON rpg_docs(channel_id, parent);
  CREATE TABLE IF NOT EXISTS messages (
    id INTEGER PRIMARY KEY, channel_id INTEGER NOT NULL, user_id INTEGER NOT NULL,
    content TEXT NOT NULL, ts INTEGER NOT NULL, edited INTEGER);
  CREATE INDEX IF NOT EXISTS messages_channel ON messages(channel_id, id);
  CREATE TABLE IF NOT EXISTS invites (code TEXT PRIMARY KEY, guild_id INTEGER NOT NULL, creator INTEGER NOT NULL, created INTEGER NOT NULL);
  CREATE TABLE IF NOT EXISTS roles (
    id INTEGER PRIMARY KEY, guild_id INTEGER NOT NULL, name TEXT NOT NULL, color TEXT NOT NULL,
    perms INTEGER NOT NULL DEFAULT 0, position INTEGER NOT NULL, hoist INTEGER NOT NULL DEFAULT 1, created INTEGER NOT NULL);
  CREATE INDEX IF NOT EXISTS roles_guild ON roles(guild_id);
  CREATE TABLE IF NOT EXISTS member_roles (guild_id INTEGER NOT NULL, user_id INTEGER NOT NULL, role_id INTEGER NOT NULL, PRIMARY KEY (user_id, role_id));
  CREATE INDEX IF NOT EXISTS member_roles_guild ON member_roles(guild_id);
  CREATE TABLE IF NOT EXISTS reactions (message_id INTEGER NOT NULL, user_id INTEGER NOT NULL, emoji TEXT NOT NULL, PRIMARY KEY (message_id, user_id, emoji));
  CREATE TABLE IF NOT EXISTS files (
    id TEXT PRIMARY KEY, guild_id INTEGER NOT NULL, user_id INTEGER NOT NULL, name TEXT NOT NULL, mime TEXT NOT NULL,
    size INTEGER NOT NULL, data TEXT NOT NULL, created INTEGER NOT NULL);
  CREATE INDEX IF NOT EXISTS files_guild ON files(guild_id);
  CREATE TABLE IF NOT EXISTS whispers (id INTEGER PRIMARY KEY, guild_id INTEGER NOT NULL, users TEXT NOT NULL, created INTEGER NOT NULL);
  CREATE INDEX IF NOT EXISTS whispers_guild ON whispers(guild_id);
  CREATE TABLE IF NOT EXISTS resets (code TEXT PRIMARY KEY, user_id INTEGER NOT NULL, by_id INTEGER NOT NULL, created INTEGER NOT NULL, expires INTEGER NOT NULL, used INTEGER);
  CREATE TABLE IF NOT EXISTS backups (id INTEGER PRIMARY KEY, guild_id INTEGER NOT NULL, kind TEXT NOT NULL, created INTEGER NOT NULL, size INTEGER NOT NULL, hash TEXT NOT NULL);
  CREATE TABLE IF NOT EXISTS backup_chunks (backup_id INTEGER NOT NULL, n INTEGER NOT NULL, data TEXT NOT NULL, PRIMARY KEY (backup_id, n));
  CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v TEXT);
  CREATE TABLE IF NOT EXISTS agenda (id INTEGER PRIMARY KEY, guild_id INTEGER NOT NULL, start INTEGER NOT NULL, repeat TEXT, title TEXT NOT NULL, description TEXT, created_by INTEGER NOT NULL, created INTEGER NOT NULL);
  CREATE INDEX IF NOT EXISTS agenda_guild ON agenda(guild_id);
  CREATE TABLE IF NOT EXISTS poll_votes (message_id INTEGER NOT NULL, user_id INTEGER NOT NULL, opt INTEGER NOT NULL, PRIMARY KEY (message_id, user_id, opt));
  CREATE TABLE IF NOT EXISTS agenda_rsvp (agenda_id INTEGER NOT NULL, occ INTEGER NOT NULL, user_id INTEGER NOT NULL, answer TEXT NOT NULL, PRIMARY KEY (agenda_id, occ, user_id));
  CREATE INDEX IF NOT EXISTS backups_guild ON backups(guild_id, created);
  CREATE TABLE IF NOT EXISTS emojis (id INTEGER PRIMARY KEY, guild_id INTEGER NOT NULL, name TEXT NOT NULL, data TEXT NOT NULL, by_id INTEGER NOT NULL, ts INTEGER NOT NULL, UNIQUE (guild_id, name));
  CREATE TABLE IF NOT EXISTS friends (a INTEGER NOT NULL, b INTEGER NOT NULL, status TEXT NOT NULL, by_id INTEGER NOT NULL, ts INTEGER NOT NULL, PRIMARY KEY (a, b));
  CREATE TABLE IF NOT EXISTS bans (guild_id INTEGER NOT NULL, user_id INTEGER NOT NULL, by_id INTEGER NOT NULL, ts INTEGER NOT NULL, reason TEXT, PRIMARY KEY (guild_id, user_id));
  CREATE TABLE IF NOT EXISTS modlog (id INTEGER PRIMARY KEY, guild_id INTEGER NOT NULL, user_id INTEGER NOT NULL, action TEXT NOT NULL, detail TEXT, ts INTEGER NOT NULL);
`;

const rowsOf = (rs) => rs.rows.map((r) => Object.fromEntries(rs.columns.map((c, i) => [c, typeof r[i] === 'bigint' ? Number(r[i]) : r[i]])));
const q = (sql) => ({
  all: async (...args) => rowsOf(await db.execute({ sql, args })),
  get: async (...args) => rowsOf(await db.execute({ sql, args }))[0],
  run: async (...args) => { const r = await db.execute({ sql, args }); return { lastInsertRowid: Number(r.lastInsertRowid) }; },
});
const SQL = {
  userByName: q('SELECT * FROM users WHERE username = ?'),
  userById: q('SELECT id, username, display, color, avatar FROM users WHERE id = ?'),
  insertUser: q('INSERT INTO users (username, display, color, pass, created) VALUES (?, ?, ?, ?, ?)'),
  updateProfile: q('UPDATE users SET display = ?, color = ? WHERE id = ?'),
  insertSession: q('INSERT INTO sessions (token, user_id, created) VALUES (?, ?, ?)'),
  sessionUser: q('SELECT user_id FROM sessions WHERE token = ?'),
  deleteSession: q('DELETE FROM sessions WHERE token = ?'),
  guildsOf: q('SELECT g.* FROM guilds g JOIN members m ON m.guild_id = g.id WHERE m.user_id = ? ORDER BY m.joined'),
  guild: q('SELECT * FROM guilds WHERE id = ?'),
  insertGuild: q('INSERT INTO guilds (name, owner_id, color, created) VALUES (?, ?, ?, ?)'),
  renameGuild: q('UPDATE guilds SET name = ? WHERE id = ?'),
  insertMember: q('INSERT OR IGNORE INTO members (guild_id, user_id, joined) VALUES (?, ?, ?)'),
  deleteMember: q('DELETE FROM members WHERE guild_id = ? AND user_id = ?'),
  membersOf: q('SELECT u.id, u.username, u.display, u.color, u.avatar, u.status, u.custom_status, u.custom_until, m.nick, m.timeout_until FROM users u JOIN members m ON m.user_id = u.id WHERE m.guild_id = ? ORDER BY m.joined'),
  updateGuild: q('UPDATE guilds SET name = ?, description = ?, icon = ?, color = ? WHERE id = ?'),
  setNick: q('UPDATE members SET nick = ? WHERE guild_id = ? AND user_id = ?'),
  nicksOf: q('SELECT user_id, nick FROM members WHERE guild_id = ? AND nick IS NOT NULL'),
  rolesOf: q('SELECT id, name, color, perms, position, hoist FROM roles WHERE guild_id = ? ORDER BY position DESC'),
  memberRolesOf: q('SELECT user_id, role_id FROM member_roles WHERE guild_id = ?'),
  insertRole: q('INSERT INTO roles (guild_id, name, color, perms, position, hoist, created) VALUES (?, ?, ?, ?, ?, ?, ?)'),
  updateRole: q('UPDATE roles SET name = ?, color = ?, perms = ?, hoist = ?, position = ? WHERE id = ?'),
  maxRolePos: q('SELECT COALESCE(MAX(position), 0) AS p FROM roles WHERE guild_id = ?'),
  memberIds: q('SELECT user_id FROM members WHERE guild_id = ?'),
  channelsOf: q('SELECT id, guild_id, name, type, position, category, announce, media, archived, allow_roles, forum, slowmode, space, tool_off, bastidores FROM channels WHERE guild_id = ? ORDER BY position, id'),
  channel: q('SELECT * FROM channels WHERE id = ?'),
  insertChannel: q('INSERT INTO channels (guild_id, name, type, position, created) VALUES (?, ?, ?, ?, ?)'),
  maxPos: q('SELECT COALESCE(MAX(position), 0) AS p FROM channels WHERE guild_id = ?'),
  renameChannel: q('UPDATE channels SET name = ? WHERE id = ?'),
  insertMessage: q('INSERT INTO messages (channel_id, user_id, content, ts, reply_to, meta, vis, whisper_id, thread_of) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)'),
  message: q('SELECT * FROM messages WHERE id = ?'),
  editMessage: q('UPDATE messages SET content = ?, edited = ? WHERE id = ?'),
  deleteMessage: q('DELETE FROM messages WHERE id = ?'),
  history: q('SELECT * FROM messages WHERE channel_id = ? AND whisper_id IS NULL AND thread_of IS NULL AND id < ? ORDER BY id DESC LIMIT 50'),
  threadHistory: q('SELECT * FROM messages WHERE thread_of = ? AND id < ? ORDER BY id DESC LIMIT 50'),
  whisperHistory: q('SELECT * FROM messages WHERE whisper_id = ? AND id < ? ORDER BY id DESC LIMIT 50'),
  reactionsOf: (ids) => q(`SELECT message_id, user_id, emoji FROM reactions WHERE message_id IN (${ids.map(() => '?').join(',')})`),
  insertInvite: q('INSERT INTO invites (code, guild_id, creator, created, expires, max_uses, uses) VALUES (?, ?, ?, ?, ?, ?, 0)'),
  invite: q('SELECT * FROM invites WHERE code = ?'),
  inviteOf: q('SELECT code FROM invites WHERE guild_id = ? AND expires IS NULL AND max_uses IS NULL ORDER BY created DESC LIMIT 1'),
};
// apagar em cascata (feito à mão: funciona igual no arquivo local e no Turso)
const deleteChannelAll = (cid) => db.batch([
  { sql: 'DELETE FROM reactions WHERE message_id IN (SELECT id FROM messages WHERE channel_id = ?)', args: [cid] },
  { sql: 'DELETE FROM messages WHERE channel_id = ?', args: [cid] },
  { sql: 'DELETE FROM rpg_docs WHERE channel_id = ?', args: [cid] },
  { sql: 'DELETE FROM channels WHERE id = ?', args: [cid] },
], 'write');
const deleteGuildAll = (gid) => db.batch([
  { sql: 'DELETE FROM reactions WHERE message_id IN (SELECT id FROM messages WHERE channel_id IN (SELECT id FROM channels WHERE guild_id = ?))', args: [gid] },
  { sql: 'DELETE FROM messages WHERE channel_id IN (SELECT id FROM channels WHERE guild_id = ?)', args: [gid] },
  { sql: 'DELETE FROM messages WHERE whisper_id IN (SELECT id FROM whispers WHERE guild_id = ?)', args: [gid] },
  { sql: 'DELETE FROM whispers WHERE guild_id = ?', args: [gid] },
  { sql: 'DELETE FROM files WHERE guild_id = ?', args: [gid] },
  { sql: 'DELETE FROM modlog WHERE guild_id = ?', args: [gid] },
  { sql: 'DELETE FROM bans WHERE guild_id = ?', args: [gid] },
  { sql: 'DELETE FROM emojis WHERE guild_id = ?', args: [gid] },
  { sql: 'DELETE FROM notebook WHERE guild_id = ?', args: [gid] },
  { sql: 'DELETE FROM sounds WHERE guild_id = ?', args: [gid] },
  { sql: 'DELETE FROM music_recent WHERE guild_id = ?', args: [gid] },
  { sql: 'DELETE FROM rpg_docs WHERE channel_id IN (SELECT id FROM channels WHERE guild_id = ?)', args: [gid] },
  { sql: 'DELETE FROM channels WHERE guild_id = ?', args: [gid] },
  { sql: 'DELETE FROM members WHERE guild_id = ?', args: [gid] },
  { sql: 'DELETE FROM invites WHERE guild_id = ?', args: [gid] },
  { sql: 'DELETE FROM member_roles WHERE guild_id = ?', args: [gid] },
  { sql: 'DELETE FROM roles WHERE guild_id = ?', args: [gid] },
  { sql: 'DELETE FROM guilds WHERE id = ?', args: [gid] },
], 'write');
const now = () => Date.now();

// quem é membro de cada servidor fica em memória (usado em toda mensagem enviada)
const memberCache = new Map(); // guildId -> Set<userId>
// castigo: até quando (ms) a pessoa só lê nesta campanha; null = livre
async function castigoAte(gid, uid) {
  const r = await q('SELECT timeout_until FROM members WHERE guild_id = ? AND user_id = ?').get(gid, uid);
  return r?.timeout_until && r.timeout_until > now() ? r.timeout_until : null;
}
const horaBR = (ms) => new Date(ms).toLocaleString('pt-BR', { timeZone: 'America/Sao_Paulo', hour: '2-digit', minute: '2-digit', day: '2-digit', month: '2-digit' });
async function semCastigo(gid, uid) { const t = await castigoAte(gid, uid); if (t) fail(`Você está de castigo até ${horaBR(t)}: pode ler, mas não escrever nem falar.`); }
async function memberSet(gid) {
  gid = Number(gid);
  if (!memberCache.has(gid)) memberCache.set(gid, new Set((await SQL.memberIds.all(gid)).map((r) => r.user_id)));
  return memberCache.get(gid);
}

// ------------------------------------------------------------------ senhas
function hashPassword(pw) {
  const salt = crypto.randomBytes(16);
  return salt.toString('hex') + ':' + crypto.scryptSync(pw, salt, 64).toString('hex');
}
function checkPassword(pw, stored) {
  const [salt, hash] = stored.split(':');
  const test = crypto.scryptSync(pw, Buffer.from(salt, 'hex'), 64);
  return crypto.timingSafeEqual(test, Buffer.from(hash, 'hex'));
}

// ------------------------------------------------------------------ sessões e tentativas de login
const DAY = 86400000;
const SESSION_DAYS = 30;
async function newSession(uid) {
  const token = crypto.randomBytes(32).toString('hex');
  await q('INSERT INTO sessions (token, user_id, created, last_used) VALUES (?, ?, ?, ?)').run(token, uid, now(), now());
  return token;
}
// apaga as sessões da conta (menos keepToken) e desconecta os aparelhos ligados com elas
async function endAllSessions(uid, except, keepToken = null) {
  if (keepToken) await q('DELETE FROM sessions WHERE user_id = ? AND token <> ?').run(uid, keepToken);
  else await q('DELETE FROM sessions WHERE user_id = ?').run(uid);
  for (const c of [...(userConns.get(uid) || [])]) {
    if (c === except || (keepToken && c.token === keepToken)) continue;
    send(c, { t: 'ev', ev: 'loggedOut', d: { reason: 'A conta saiu de todos os aparelhos. Entre de novo.' } });
    setTimeout(() => { try { c.ws.close(); } catch {} }, 200);
  }
}
// tentativas erradas: por usuário (protege a conta) e por endereço (protege contra quem tenta muitas contas)
const LOGIN_FAILS = new Map(); // 'u:nome' | 'ip:endereço' -> { n, first }
const FAIL_WINDOW = 15 * 60000, FAIL_USER = 8, FAIL_IP = 25;
function failCount(key) {
  const x = LOGIN_FAILS.get(key);
  if (!x || now() - x.first > FAIL_WINDOW) { LOGIN_FAILS.delete(key); return 0; }
  return x.n;
}
function loginBlocked(name, ip) {
  if (failCount('u:' + name.toLowerCase()) >= FAIL_USER) fail('Muitas senhas erradas para esse usuário. Espere 15 minutos e tente de novo.');
  if (ip && failCount('ip:' + ip) >= FAIL_IP) fail('Muitas tentativas erradas deste endereço. Espere 15 minutos e tente de novo.');
}
function loginFailed(name, ip) {
  for (const key of ['u:' + name.toLowerCase(), ip && 'ip:' + ip].filter(Boolean)) {
    const n = failCount(key);
    LOGIN_FAILS.set(key, n ? { ...LOGIN_FAILS.get(key), n: n + 1 } : { n: 1, first: now() });
  }
}
setInterval(() => { for (const k of LOGIN_FAILS.keys()) failCount(k); }, 5 * 60000).unref();
// login com o Discord (a chave fica só nas variáveis do Render; nunca no app)
const DISCORD = {
  id: (process.env.DISCORD_CLIENT_ID || '').trim(),
  secret: (process.env.DISCORD_CLIENT_SECRET || '').trim(),
  api: (process.env.DISCORD_API || 'https://discord.com/api').replace(/\/+$/, ''),
  authorize: process.env.DISCORD_AUTHORIZE || 'https://discord.com/oauth2/authorize',
};
const DISCORD_PENDING = new Map(); // state -> { mode, uid, created, base, result }
const discordRedirect = (base) => `${base}/discord/callback`;
setInterval(() => { for (const [k, v] of DISCORD_PENDING) if (now() - v.created > 10 * 60000) DISCORD_PENDING.delete(k); }, 60000).unref();
async function discordCallback(url) {
  const state = url.searchParams.get('state') || '';
  const x = DISCORD_PENDING.get(state);
  if (!x || x.result) return 'Esse pedido de login venceu. Volte ao OtterQuest e clique de novo em "Entrar com o Discord".';
  if (url.searchParams.get('error')) { x.result = { error: 'Você cancelou o login no Discord.' }; return 'Login cancelado. Pode fechar esta aba.'; }
  try {
    const tr = await fetch(`${DISCORD.api}/oauth2/token`, { method: 'POST', headers: { 'content-type': 'application/x-www-form-urlencoded' },
      body: new URLSearchParams({ grant_type: 'authorization_code', code: url.searchParams.get('code') || '', redirect_uri: discordRedirect(x.base), client_id: DISCORD.id, client_secret: DISCORD.secret }) });
    if (!tr.ok) throw new Error('o Discord recusou o código (' + tr.status + ')');
    const { access_token: at } = await tr.json();
    const ur = await fetch(`${DISCORD.api}/users/@me`, { headers: { authorization: 'Bearer ' + at } });
    if (!ur.ok) throw new Error('não deu para ler a conta do Discord (' + ur.status + ')');
    const du = await ur.json();
    const did = String(du.id || '');
    if (!/^\d{5,25}$/.test(did)) throw new Error('resposta estranha do Discord');
    const dono = await q('SELECT id FROM users WHERE discord_id = ?').get(did);
    if (x.mode === 'link') {
      if (dono && dono.id !== x.uid) { x.result = { error: 'Essa conta do Discord já está ligada a outra conta do OtterQuest.' }; return 'Essa conta do Discord já está ligada a outra conta do OtterQuest.'; }
      await q('UPDATE users SET discord_id = ? WHERE id = ?').run(did, x.uid);
      x.result = { linked: true };
      return 'Pronto! Sua conta do Discord ficou ligada ao OtterQuest. Pode fechar esta aba e voltar ao app.';
    }
    let uid = dono?.id;
    if (!uid) {
      // primeira vez: cria a conta com o nome do Discord (a senha fica aleatória; dá para criar uma depois)
      let base = String(du.username || 'jogador').replace(/[^a-zA-Z0-9_.]/g, '').slice(0, 16);
      if (base.length < 3) base = ('jog' + base).slice(0, 16);
      let username = base;
      for (let i = 2; await SQL.userByName.get(username); i++) username = (base.slice(0, 16) + i).slice(0, 20);
      const display = String(du.global_name || du.username || username).trim().slice(0, 32) || username;
      uid = (await q('INSERT INTO users (username, display, color, pass, created, discord_id) VALUES (?, ?, ?, ?, ?, ?)').run(username, display, pick(), hashPassword(crypto.randomBytes(24).toString('hex')), now(), did)).lastInsertRowid;
    }
    x.result = { token: await newSession(uid) };
    return 'Pronto! Você entrou com o Discord. Pode fechar esta aba e voltar ao OtterQuest.';
  } catch (e) {
    console.error('discord', e.message);
    x.result = { error: 'Não deu para entrar com o Discord: ' + e.message };
    return 'Não deu para entrar com o Discord. Volte ao OtterQuest e tente de novo.';
  }
}
// página simples de troca de senha (abre no navegador pelo link que o mestre gerou)
const page = (title, body) => `<!DOCTYPE html><html lang="pt-BR"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>${title}</title>
<style>body{font-family:system-ui,sans-serif;background:#313338;color:#dbdee1;display:grid;place-items:center;min-height:100vh;margin:0}main{background:#2b2d31;padding:28px;border-radius:10px;width:min(360px,90vw)}h1{font-size:20px;margin:0 0 12px;color:#fff}input{width:100%;box-sizing:border-box;padding:10px;margin:6px 0 12px;border-radius:6px;border:0;background:#1e1f22;color:#fff;font-size:15px}button{width:100%;padding:11px;border:0;border-radius:6px;background:#5865f2;color:#fff;font-size:15px;cursor:pointer}p{line-height:1.45}.err{color:#f38688}</style></head><body><main>${body}</main></body></html>`;
const escHtml = (s) => String(s).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[c]);
const RESET_IP = new Map(); // ip -> [tempos]
async function resetPage(req, url, res) {
  const out = (code, html) => { res.writeHead(code, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-store', 'referrer-policy': 'no-referrer' }); res.end(html); };
  const ip = clientIp(req), t = now(), tries = (RESET_IP.get(ip) || []).filter((x) => t - x < 15 * 60000);
  RESET_IP.set(ip, tries);
  let c = url.searchParams.get('c') || '', msg = '';
  if (req.method === 'POST') {
    tries.push(t);
    if (tries.length > 20) return out(429, page('Calma', '<h1>Muitas tentativas</h1><p>Espere 15 minutos.</p>'));
    let body = ''; for await (const ch of req) { body += ch; if (body.length > 4000) break; }
    const f = new URLSearchParams(body); c = f.get('c') || '';
    const p1 = f.get('p1') || '', p2 = f.get('p2') || '';
    const r = await q('SELECT * FROM resets WHERE code = ?').get(c);
    if (!r || r.used || r.expires < now()) return out(400, page('Link vencido', '<h1>Link vencido</h1><p>Este link já foi usado ou passou de 24 horas. Peça um novo ao mestre.</p>'));
    if (p1.length < 6) msg = 'A senha precisa ter pelo menos 6 caracteres.';
    else if (p1 !== p2) msg = 'As duas senhas estão diferentes.';
    else {
      await q('UPDATE users SET pass = ? WHERE id = ?').run(hashPassword(p1), r.user_id);
      await q('UPDATE resets SET used = ? WHERE code = ?').run(now(), c);
      await endAllSessions(r.user_id, null);
      return out(200, page('Senha trocada', '<h1>Senha trocada!</h1><p>Volte ao OtterQuest e entre com a senha nova. Os aparelhos que estavam conectados saíram da conta.</p>'));
    }
  }
  const r = await q('SELECT r.*, u.username FROM resets r JOIN users u ON u.id = r.user_id WHERE r.code = ?').get(c);
  if (!r || r.used || r.expires < now()) return out(400, page('Link vencido', '<h1>Link vencido</h1><p>Este link já foi usado ou passou de 24 horas. Peça um novo ao mestre.</p>'));
  out(200, page('Trocar senha', `<h1>Nova senha para ${escHtml(r.username)}</h1>${msg ? `<p class="err">${escHtml(msg)}</p>` : ''}
<form method="post" action="/senha"><input type="hidden" name="c" value="${escHtml(c)}"><label>Senha nova</label><input name="p1" type="password" minlength="6" required autocomplete="new-password"><label>Repita a senha</label><input name="p2" type="password" minlength="6" required autocomplete="new-password"><button>Trocar senha</button></form>`));
}

// endereço de quem conectou (no Render vem pelo proxy) e o endereço público do servidor (para links)
function clientIp(req) {
  const h = req.headers || {};
  const xff = String(h['x-forwarded-for'] || '').split(',').map((s) => s.trim()).filter(Boolean);
  return String(h['true-client-ip'] || h['cf-connecting-ip'] || xff[0] || req.socket?.remoteAddress || '').slice(0, 64);
}
function publicBase(req) {
  if (process.env.PUBLIC_URL) return process.env.PUBLIC_URL.replace(/\/+$/, '');
  const h = req.headers || {};
  const host = String(h['x-forwarded-host'] || h.host || 'localhost');
  const proto = String(h['x-forwarded-proto'] || (/^(localhost|127\.|\[::1\])/.test(host) ? 'http' : 'https')).split(',')[0];
  return `${proto}://${host}`;
}

// ------------------------------------------------------------------ estado em memória
const userConns = new Map(); // userId -> Set<conn>
const voice = new Map();     // userId -> { conn, guildId, channelId, state }

const send = (conn, obj) => { if (conn.ws.readyState === 1) conn.ws.send(JSON.stringify(obj, semMarcaVazia)); };
// Bastidores: canal comum vai sem o campo "bastidores" (quem não entra não vê nem o nome dele)
const semMarcaVazia = (k, v) => (k === 'bastidores' && !v ? undefined : v);
const toUser = (uid, ev, d) => { for (const c of userConns.get(uid) || []) send(c, { t: 'ev', ev, d }); };
const toGuild = async (gid, ev, d) => { for (const uid of await memberSet(gid)) toUser(uid, ev, d); };
const isOnline = (uid) => (userConns.get(uid)?.size || 0) > 0;
const isMember = async (gid, uid) => (await memberSet(gid)).has(uid);

// ------------------------------------------------------------------ cargos e permissões (como no Discord)
const P = { MANAGE_GUILD: 1, MANAGE_CHANNELS: 2, MANAGE_ROLES: 4, KICK: 8, MANAGE_MESSAGES: 16, MANAGE_NICKS: 32, RPG_MASTER: 64, CO_MASTER: 128, SPECTATOR: 256, VIEW_SHEETS: 512, MAP_CONTROL: 1024 };
const P_ALL = 255 | P.VIEW_SHEETS | P.MAP_CONTROL;
const P_ROLE = 2047; // bits que um cargo pode ter (inclui Espectador, que só tira poderes: qualquer mestre pode dar)
// cargos prontos de toda campanha. Jogador não tem bits: o dia a dia já é de todos e a própria ficha já é só do dono.
const CARGOS_PRONTOS = [
  { nome: 'Mestre', cor: '#e67e22', perms: P.MANAGE_CHANNELS | P.MANAGE_ROLES | P.KICK | P.MANAGE_MESSAGES | P.MANAGE_NICKS | P.RPG_MASTER | P.CO_MASTER | P.VIEW_SHEETS | P.MAP_CONTROL },
  { nome: 'Jogador', cor: '#3498db', perms: 0 },
  { nome: 'Espectador', cor: '#95a5a6', perms: P.SPECTATOR },
];
// cria o que falta (por nome; Espectador também pelo bit) sem mexer em cargo que já existe. Devolve os ids dos 3.
async function garantirCargosProntos(gid) {
  const rs = await q('SELECT id, name, perms, position FROM roles WHERE guild_id = ?').all(gid);
  let topo = rs.reduce((m, r) => Math.max(m, r.position || 0), 0);
  const ids = {};
  for (const c of CARGOS_PRONTOS) {
    let r = rs.find((x) => String(x.name).toLowerCase() === c.nome.toLowerCase());
    if (!r && c.perms === P.SPECTATOR) r = rs.find((x) => (x.perms & P.SPECTATOR) === P.SPECTATOR);
    if (!r) {
      const pos = c.nome === 'Mestre' ? ++topo : 0;
      const id = (await q('INSERT INTO roles (guild_id, name, color, perms, position, hoist, created) VALUES (?, ?, ?, ?, ?, ?, ?)').run(gid, c.nome, c.cor, c.perms, pos, 1, now())).lastInsertRowid;
      r = { id: Number(id) };
      roleCache.delete(Number(gid));
    }
    ids[c.nome] = r.id;
  }
  return ids;
}
const ehCampanha = (g) => { try { return !!JSON.parse(g?.settings || '{}').campanha; } catch { return false; } };
const roleCache = new Map(); // guildId -> { roles: Map(id -> cargo), mr: Map(userId -> Set(roleId)) }
async function guildRoles(gid) {
  gid = Number(gid);
  if (!roleCache.has(gid)) {
    const [roles, mr] = await Promise.all([SQL.rolesOf.all(gid), SQL.memberRolesOf.all(gid)]);
    const c = { roles: new Map(roles.map((r) => [r.id, r])), mr: new Map() };
    for (const x of mr) { if (!c.mr.has(x.user_id)) c.mr.set(x.user_id, new Set()); c.mr.get(x.user_id).add(x.role_id); }
    roleCache.set(gid, c);
  }
  return roleCache.get(gid);
}
// permissões já carregadas (o dono do servidor pode tudo)
function permsSync(g, uid) {
  if (g.owner_id === uid) return P_ALL;
  const c = roleCache.get(g.id); if (!c) return 0;
  let p = 0; for (const rid of c.mr.get(uid) || []) p |= c.roles.get(rid)?.perms || 0;
  return p;
}
const perms = async (g, uid) => { await guildRoles(g.id); return permsSync(g, uid); };
// Espectador: cargo que só assiste (lê, vê a mesa, ouve a voz). Quem também é mestre/co-mestre não fica preso.
const ehEspectador = (p) => !!(p & P.SPECTATOR) && !(p & (P.RPG_MASTER | P.CO_MASTER | P.MANAGE_GUILD));
// acha (ou cria) o cargo Espectador da campanha e põe na pessoa
async function darEspectador(gid, uid) {
  let r = await q('SELECT id FROM roles WHERE guild_id = ? AND (perms & ?) = ? ORDER BY position LIMIT 1').get(gid, P.SPECTATOR, P.SPECTATOR);
  if (!r) r = { id: (await q('INSERT INTO roles (guild_id, name, color, perms, position, hoist, created) VALUES (?, ?, ?, ?, ?, ?, ?)').run(gid, 'Espectador', '#95a5a6', P.SPECTATOR, 0, 1, now())).lastInsertRowid };
  await q('INSERT OR IGNORE INTO member_roles (guild_id, user_id, role_id) VALUES (?, ?, ?)').run(gid, uid, r.id);
  roleCache.delete(Number(gid));
}
async function semEspectador(g, uid, oQue) { if (!g.dm && ehEspectador(await perms(g, uid))) fail(`Espectador só assiste: não ${oQue}.`); }
// posição do cargo mais alto (quem está mais alto manda em quem está mais baixo)
function topPos(g, uid) {
  if (g.owner_id === uid) return Infinity;
  const c = roleCache.get(g.id); let t = 0;
  for (const rid of c?.mr.get(uid) || []) t = Math.max(t, c.roles.get(rid)?.position || 0);
  return t;
}
const rolesPayload = (c) => [...c.roles.values()].sort((a, b) => b.position - a.position);
async function needPerm(conn, gid, bit) {
  const g = await needGuild(conn, gid);
  if (!((await perms(g, conn.uid)) & bit)) fail('Você não tem permissão para isso neste servidor.');
  return g;
}

async function dropMemberRoles(gid, uid) {
  await db.execute({ sql: 'DELETE FROM member_roles WHERE guild_id = ? AND user_id = ?', args: [gid, uid] });
  roleCache.get(Number(gid))?.mr.delete(uid);
}
// cargo que eu posso editar: preciso de "Gerenciar cargos" e o cargo precisa estar abaixo do meu
async function editableRole(conn, d) {
  const g = await needPerm(conn, d.guildId, P.MANAGE_ROLES);
  const c = await guildRoles(g.id), r = c.roles.get(Number(d.roleId));
  if (!r) fail('Cargo não encontrado.');
  if (g.owner_id !== conn.uid && r.position >= topPos(g, conn.uid)) fail('Você só pode mexer em cargos abaixo do seu.');
  return { g, c, r };
}
// deixa as posições como 1, 2, 3… (sem buracos nem números quebrados)
async function normalizeRoles(gid) {
  const c = await guildRoles(gid);
  const list = [...c.roles.values()].sort((a, b) => a.position - b.position);
  const stmts = [];
  list.forEach((r, i) => { if (r.position !== i + 1) { r.position = i + 1; stmts.push({ sql: 'UPDATE roles SET position = ? WHERE id = ?', args: [i + 1, r.id] }); } });
  if (stmts.length) await db.batch(stmts, 'write');
}

// ------------------------------------------------------------------ canais privados
// allow_roles = cargos que veem o canal (null = todos). O dono e quem é mestre ou gerencia canais sempre veem.
// Bastidores (categoria só do mestre): sempre "restrito", para que listas, avisos e busca nunca o mandem a ninguém por engano.
// Quem vê de verdade é decidido só em canSeeChannelSync (dono, Mestre ou Co-mestre; nem "Gerenciar canais" dá acesso).
const chanRoles = (c) => { if (c && c.bastidores) return [-1]; try { const a = c && c.allow_roles ? JSON.parse(c.allow_roles) : null; return Array.isArray(a) && a.length ? a.map(Number) : null; } catch { return null; } };
function canSeeChannelSync(g, c, uid) {
  if (c && c.bastidores) return g.owner_id === uid || !!(permsSync(g, uid) & (P.RPG_MASTER | P.CO_MASTER));
  const allow = chanRoles(c); if (!allow) return true;
  if (g.owner_id === uid || (permsSync(g, uid) & (P.MANAGE_CHANNELS | P.RPG_MASTER))) return true;
  const mine = roleCache.get(g.id)?.mr.get(uid);
  return !!mine && allow.some((r) => mine.has(r));
}
const privCache = new Map(); // channelId -> { gid, allow_roles } (só o que importa para saber quem vê)
async function chanPriv(cid) {
  cid = Number(cid);
  if (!privCache.has(cid)) { const c = await SQL.channel.get(cid); privCache.set(cid, c ? { id: c.id, guild_id: c.guild_id, allow_roles: c.allow_roles || null, bastidores: c.bastidores ? 1 : 0 } : null); }
  return privCache.get(cid);
}
// quem recebe os eventos de um canal: null = todos os membros
async function channelAudience(cid) {
  const c = await chanPriv(cid); if (!c || !chanRoles(c)) return null;
  const g = await SQL.guild.get(c.guild_id); if (!g) return [];
  await guildRoles(g.id);
  return [...(await memberSet(g.id))].filter((u) => canSeeChannelSync(g, c, u));
}
// alguém ganhou ou perdeu cargo (ou o cargo mudou): manda de novo a lista de canais que cada um vê
async function refreshChannelsFor(g, uids, force) {
  const chs = await SQL.channelsOf.all(g.id);
  if (!force && !chs.some(chanRoles)) return;
  await guildRoles(g.id);
  for (const uid of uids) {
    const mine = chs.filter((c) => canSeeChannelSync(g, c, uid));
    toUser(uid, 'channelsRefresh', { guildId: g.id, channels: mine });
    // saiu da lista (cargo) ou a ferramenta de chamada foi desligada: sai da voz
    const v = voice.get(uid); if (v && v.guildId === g.id && (!mine.some((c) => c.id === v.channelId) || mine.some((c) => c.id === v.channelId && c.tool_off))) await kickFromVoice(uid);
    for (const c of chs) if (!mine.includes(c)) { const t = rpgTables.get(c.id); if (t) for (const cn of t.subs) if (cn.uid === uid) { t.subs.delete(cn); cn.rpg?.delete(c.id); } }
  }
}
// ------------------------------------------------------------------ canal privado jogador + mestre (Bloco 7)
// Cada jogador de campanha tem um canal só com o mestre. Fica na tabela de sussurros (colunas priv_owner e priv_name),
// assim as mensagens, rolagens e sussurros do mestre reaproveitam tudo o que já existe.
// Quem vê não é uma lista gravada: é sempre o dono do canal + quem é mestre agora.
const privAllowed = async (g, w, uid) => uid === w.priv_owner || (await isMaster(g, uid));
async function privUsers(g, w) { return [...new Set([w.priv_owner, ...(await mastersOf(g))])].sort((a, b) => a - b); }
async function privPayload(g, w) {
  const sh = (await guildSheets(g.id)).find((s) => s.owner === w.priv_owner);
  return { id: w.id, guild_id: g.id, users: await privUsers(g, w), priv: true, owner: w.priv_owner, name: w.priv_name,
    retrato: sh && sh.imageId ? { cid: sh.cid, imageId: sh.imageId, color: sh.color } : null };
}
async function privAvisar(g, w) {
  const p = await privPayload(g, w);
  for (const u of p.users) toUser(u, 'whisper', p);
}
// cria o canal do jogador (se faltar) e ajusta o nome ao primeiro personagem dele; nunca apaga nada
async function ensurePrivado(g, uid, avisar = true) {
  if (!g || !ehCampanha(g) || !(await isMember(g.id, uid)) || (await isMaster(g, uid))) return null;
  if (ehEspectador(await perms(g, uid))) return null; // quem só assiste não tem personagem nem canal
  let w = await q('SELECT * FROM whispers WHERE guild_id = ? AND priv_owner = ?').get(g.id, uid);
  const sh = (await guildSheets(g.id)).find((s) => s.owner === uid);
  const base = sh?.name || (await SQL.userById.get(uid))?.display || 'Jogador';
  const nome = `🔒 ${base} · Mestre`;
  if (!w) {
    const id = (await q('INSERT INTO whispers (guild_id, users, created, priv_owner, priv_name) VALUES (?, ?, ?, ?, ?)').run(g.id, '[]', now(), uid, nome)).lastInsertRowid;
    w = { id, guild_id: g.id, users: '[]', created: now(), priv_owner: uid, priv_name: nome };
  } else if (w.priv_name !== nome) {
    await q('UPDATE whispers SET priv_name = ? WHERE id = ?').run(nome, w.id); w.priv_name = nome;
  } else return w;
  if (avisar) await privAvisar(g, w);
  return w;
}
async function ensurePrivados(g) {
  for (const uid of await memberSet(g.id)) await ensurePrivado(g, uid, false);
}
const CAT_BASTIDORES = 'Bastidores';
const veBastidores = (g, uid) => canSeeChannelSync(g, { bastidores: 1 }, uid);
// Bastidores: categoria secreta com 4 canais (só mestre e co-mestre veem). Campanha nova ganha na criação;
// campanha antiga ganha ao subir o servidor. Só cria: se já tem algum canal de Bastidores, não mexe em nada.
const BASTIDORES_CANAIS = ['rolador', 'anotações', 'preparo', 'npcs'];
async function ensureBastidores(g) {
  if (!ehCampanha(g)) return;
  const chs = await SQL.channelsOf.all(g.id);
  if (chs.some((c) => c.bastidores)) return;
  const pos = (await SQL.maxPos.get(g.id)).p + 1;
  await db.batch(BASTIDORES_CANAIS.map((n, i) => ({ sql: 'INSERT INTO channels (guild_id, name, type, position, created, category, bastidores) VALUES (?, ?, ?, ?, ?, ?, 1)', args: [g.id, n, 'text', pos + i, now(), CAT_BASTIDORES] })), 'write');
}
// o que cada pessoa pode ver da lista de privados (o jogador só o dele; o mestre, todos)
async function privListaPara(g, uid) {
  const out = [];
  for (const w of await q('SELECT * FROM whispers WHERE guild_id = ? AND priv_owner IS NOT NULL').all(g.id)) if (await privAllowed(g, w, uid)) out.push(await privPayload(g, w));
  return out;
}
// mudou quem é mestre: cada um recebe de novo a lista que pode ver
async function refreshPrivFor(g, uids) {
  if (!ehCampanha(g)) return;
  for (const uid of uids) toUser(uid, 'privRefresh', { guildId: g.id, list: await privListaPara(g, uid) });
}
const privSeen = new Map(); // "gid:caminho da ficha" -> último nome visto (para não refazer a conta a cada letra digitada)
// ------------------------------------------------------------------ espaços (grupos de abas)
// Um espaço junta canais como abas (chat, chamada, mesa, páginas) e ferramentas sem canal (agenda, fichas).
// A lista fica em guilds.settings.espacos: [{ id, name, desc, color, icon, slow, roles, extras }].
// Cada canal guarda o id do espaço em channels.space; ferramenta desligada = channels.tool_off.
// "Quem vê o espaço" (roles) é gravado em allow_roles dos canais dele, então o filtro dos canais privados já cuida do resto.
const ESP_ICONES = ['taverna', 'sessao', 'campanha', 'dados', 'caderno', 'cinema'];
const ESP_EXTRAS = ['agenda', 'fichas'];
const MODELO_RPG = [
  { name: 'Taverna', icon: 'taverna', color: '#d9a24e', desc: 'Conversa e voz do grupo, fora do jogo.', chans: ['geral', 'fora-de-jogo', 'Chamada', 'Taverna'], extras: {} },
  { name: 'Sessão', icon: 'sessao', color: '#8b6cf6', desc: 'A mesa de jogo e as sessões marcadas.', chans: ['em-personagem', 'Mesa', 'Voz da mesa'], extras: { agenda: true } },
  { name: 'Campanha', icon: 'campanha', color: '#4aa3e0', desc: 'Diário, aparências e fichas dos personagens.', chans: ['diário', 'aparências'], extras: { fichas: true } },
  { name: 'Rolagem de dados', icon: 'dados', color: '#e0584f', desc: 'Role dados no chat com /r 1d20+5.', chans: ['rolagens'], extras: {} },
  { name: 'Informações', icon: 'caderno', color: '#3bbf8f', desc: 'Avisos e regras da casa.', chans: ['avisos', 'regras-da-casa'], extras: {} },
];
function espacosDe(g) { const l = settingsOf(g).espacos; return Array.isArray(l) ? l : []; }
async function gravarEspacos(g, lista) {
  const s = { ...settingsOf(g), espacos: lista };
  await q('UPDATE guilds SET settings = ? WHERE id = ?').run(JSON.stringify(s), g.id);
  g.settings = JSON.stringify(s);
  await toGuild(g.id, 'guildUpdate', { guildId: g.id, settings: s });
}
// cada pessoa recebe de novo a lista dos canais que vê (espaço, ferramenta ligada ou desligada, quem vê)
async function espacosEnviar(g) { await refreshChannelsFor(g, [...(await memberSet(g.id))], true); }
function limparEspaco(d, base, rc) {
  const e = { ...base };
  if (d.name !== undefined) e.name = str(d.name, 1, 40, 'O nome do espaço');
  if (d.desc !== undefined) e.desc = String(d.desc || '').replace(/\s+/g, ' ').trim().slice(0, 200);
  if (d.color !== undefined) e.color = color(d.color);
  if (d.icon !== undefined) e.icon = ESP_ICONES.includes(d.icon) ? d.icon : 'taverna';
  if (d.slow !== undefined) { const n = Number(d.slow) || 0; if (!LENTOS.includes(n)) fail('Tempo do modo lento inválido.'); e.slow = n; }
  if (d.roles !== undefined) {
    const ids = [...new Set((Array.isArray(d.roles) ? d.roles : []).map(Number))].filter((id) => rc.roles.has(id));
    e.roles = ids.length ? ids : null;
  }
  return e;
}
// onde o canal "mora" na lateral: no espaço dele (solto = "Outros canais"); sem espaços, na categoria; sem categorias, na seção do tipo
function grupoDaLateral(g, todos) {
  const esps = espacosDe(g), vivos = todos.filter((c) => !c.archived);
  const modo = esps.length ? 'espaco' : vivos.some((c) => c.category) ? 'categoria' : 'tipo';
  const chave = (c) => (modo === 'espaco' ? (c.space && esps.some((e) => e.id === c.space) ? c.space : '') : modo === 'categoria' ? (c.category || '') : c.type);
  return { modo, chave, vivos };
}
// põe um canal no espaço: herda quem vê (se o espaço for restrito) e o modo lento
async function colocarNoEspaco(g, ch, esp) {
  const allow = esp.roles && esp.roles.length ? JSON.stringify(esp.roles) : (ch.allow_roles ?? null);
  const slow = ch.type === 'text' && !ch.announce && esp.slow ? esp.slow : null;
  await q('UPDATE channels SET space = ?, allow_roles = ?, slowmode = COALESCE(?, slowmode) WHERE id = ?').run(esp.id, allow, slow, ch.id);
  privCache.delete(ch.id);
  Object.assign(ch, { space: esp.id, allow_roles: allow }, slow ? { slowmode: slow } : {});
}
// modelo de campanha de RPG: Taverna, Sessão, Campanha, Rolagem de dados e Informações, com os canais que já existem
async function aplicarModelo(g, criarVoz) {
  if (espacosDe(g).length) fail('Esta campanha já tem espaços.');
  let chs = await SQL.channelsOf.all(g.id);
  if (criarVoz && !chs.some((c) => ['chamada', 'taverna'].includes(c.name.toLowerCase()) && c.type === 'voice')) {
    await SQL.insertChannel.run(g.id, 'Chamada', 'voice', (await SQL.maxPos.get(g.id)).p + 1, now());
    chs = await SQL.channelsOf.all(g.id);
  }
  const usados = new Set(), lista = [], stmts = [];
  for (const m of MODELO_RPG) {
    const meus = m.chans.map((n) => chs.find((c) => c.name.toLowerCase() === n.toLowerCase() && !usados.has(c.id))).filter(Boolean);
    if (!meus.length) continue;
    const id = 'e' + (lista.length + 1);
    lista.push({ id, name: m.name, desc: m.desc, color: m.color, icon: m.icon, slow: 0, roles: null, extras: { ...m.extras } });
    for (const c of meus) { usados.add(c.id); stmts.push({ sql: 'UPDATE channels SET space = ? WHERE id = ?', args: [id, c.id] }); }
  }
  if (!lista.length) fail('Não achei os canais do modelo nesta campanha. Crie os espaços à mão.');
  // a voz da Taverna se chama Chamada (nome igual ao do espaço confunde); só renomeia se não houver outra Chamada
  const velha = chs.find((c) => c.type === 'voice' && c.name === 'Taverna' && usados.has(c.id));
  if (velha && !chs.some((c) => c.name.toLowerCase() === 'chamada')) stmts.push({ sql: 'UPDATE channels SET name = ? WHERE id = ?', args: ['Chamada', velha.id] });
  if (stmts.length) await db.batch(stmts, 'write');
  await gravarEspacos(g, lista);
}
async function guildPayload(g, uid) {
  const [all, members, rc, emojis, sounds] = await Promise.all([SQL.channelsOf.all(g.id), SQL.membersOf.all(g.id), guildRoles(g.id), q('SELECT id, name, data FROM emojis WHERE guild_id = ? ORDER BY name').all(g.id), soundsDe(g.id)]);
  const channels = uid == null ? all : all.filter((c) => canSeeChannelSync(g, c, uid));
  return {
    id: g.id, name: g.name, owner_id: g.owner_id, color: g.color, icon: g.icon || null, description: g.description || '', channels, settings: settingsOf(g),
    roles: rolesPayload(rc), emojis, sounds,
    members: members.map((u) => ({ ...u, status: u.status === 'invisible' ? 'offline' : u.status || 'online', nick: u.nick || null, roles: [...(rc.mr.get(u.id) || [])], online: visibleOnline(u.id, u.status), activity: activities.get(u.id) || null, custom: customOf(u), custom_status: undefined, custom_until: undefined })),
    voice: [...voice.entries()].filter(([, v]) => v.guildId === g.id).map(([uid, v]) => ({ userId: uid, channelId: v.channelId, state: v.state })),
    narracao: all.filter((c) => NARRA.has(c.id)).map((c) => narraPayload(c.id)),
  };
}
function iceServers() {
  const ice = [{ urls: ['stun:stun.l.google.com:19302', 'stun:stun.cloudflare.com:3478'] }];
  if (process.env.TURN_URLS) ice.push({ urls: process.env.TURN_URLS.split(',').map((s) => s.trim()), username: process.env.TURN_USERNAME, credential: process.env.TURN_CREDENTIAL });
  return ice;
}

// código do app autenticador, ou um código de recuperação (que deixa de valer depois de usado)
async function segundaEtapaOk(u, code) {
  if (TOTP.confere(u.totp_secret, code)) return true;
  const h = TOTP.hashRec(code), lista = JSON.parse(u.totp_rec || '[]');
  if (String(code || '').replace(/[^A-Za-z0-9]/g, '').length !== 10 || !lista.includes(h)) return false;
  await q('UPDATE users SET totp_rec = ? WHERE id = ?').run(JSON.stringify(lista.filter((x) => x !== h)), u.id);
  return true;
}
// ------------------------------------------------------------------ prévia de links
// Só http(s) público: endereços da rede local, do próprio servidor e de nuvem interna são recusados (a cada redirecionamento).
const PREVIAS = new Map(); // url -> { at, v }
function ipPrivado(ip) {
  if (net.isIPv6(ip)) {
    const x = ip.toLowerCase();
    if (x.startsWith('::ffff:')) return ipPrivado(x.slice(7));
    return x === '::1' || x === '::' || /^f[cd]/.test(x) || /^fe[89ab]/.test(x);
  }
  const [a, b] = ip.split('.').map(Number);
  return a === 10 || a === 127 || a === 0 || (a === 169 && b === 254) || (a === 172 && b >= 16 && b <= 31) || (a === 192 && b === 168) || (a === 100 && b >= 64 && b <= 127) || a >= 224;
}
async function urlSegura(u) {
  let x; try { x = new URL(u); } catch { return null; }
  if (!/^https?:$/.test(x.protocol) || x.username || x.password) return null;
  if (x.port && !['80', '443', '8080'].includes(x.port)) return null;
  const host = x.hostname.replace(/^\[|\]$/g, '');
  if (/^(localhost|.*\.local|.*\.internal)$/i.test(host)) return null;
  const ips = net.isIP(host) ? [host] : (await dns.lookup(host, { all: true }).catch(() => [])).map((r) => r.address);
  if (!ips.length || ips.some(ipPrivado)) return null;
  return x;
}
async function buscar(u, maxBytes, aceitar) {
  let url = u;
  for (let i = 0; i < 4; i++) {
    const x = await urlSegura(url); if (!x) return null;
    const r = await fetch(x, { redirect: 'manual', signal: AbortSignal.timeout(5000), headers: { 'user-agent': 'OtterQuest-Previa/1.0', accept: aceitar } }).catch(() => null);
    if (!r) return null;
    if (r.status >= 300 && r.status < 400 && r.headers.get('location')) { url = new URL(r.headers.get('location'), x).href; continue; }
    if (!r.ok || !r.body) return null;
    const tipo = (r.headers.get('content-type') || '').split(';')[0].trim().toLowerCase();
    if (Number(r.headers.get('content-length') || 0) > maxBytes) return null;
    const partes = []; let n = 0;
    for await (const ch of r.body) { n += ch.length; if (n > maxBytes) { if (!tipo.startsWith('text/html')) return null; break; } partes.push(ch); }
    return { tipo, buf: Buffer.concat(partes), url: x.href };
  }
  return null;
}
const comoImagem = (r) => (r && /^image\/(png|jpeg|gif|webp)$/.test(r.tipo) ? `data:${r.tipo};base64,${r.buf.toString('base64')}` : null);
function metaDe(html, nomes) {
  for (const n of nomes) {
    const re = new RegExp(`<meta[^>]+(?:property|name)=["']${n}["'][^>]*>`, 'i'), m = html.match(re);
    const c = m && m[0].match(/content=["']([^"']*)["']/i);
    if (c && c[1].trim()) return c[1].trim();
  }
  return null;
}
const desEscapar = (s) => s && s.replace(/&amp;/g, '&').replace(/&quot;/g, '"').replace(/&#39;|&#x27;/g, "'").replace(/&lt;/g, '<').replace(/&gt;/g, '>').slice(0, 300);
async function previaDeLink(url) {
  const c = PREVIAS.get(url); if (c && now() - c.at < 6 * 3600e3) return c.v;
  let v = null;
  const r = await buscar(url, 1500000, 'text/html,image/*;q=0.9');
  if (r && r.tipo.startsWith('image/')) { const img = comoImagem(r); if (img) v = { tipo: 'imagem', img }; }
  else if (r && r.tipo.startsWith('text/html')) {
    const html = r.buf.toString('utf8');
    const titulo = desEscapar(metaDe(html, ['og:title', 'twitter:title']) || (html.match(/<title[^>]*>([^<]{1,300})<\/title>/i) || [])[1]?.trim());
    const desc = desEscapar(metaDe(html, ['og:description', 'twitter:description', 'description']));
    const site = desEscapar(metaDe(html, ['og:site_name'])) || new URL(r.url).hostname;
    const imgUrl = metaDe(html, ['og:image', 'og:image:url', 'twitter:image']);
    const img = imgUrl ? comoImagem(await buscar(new URL(desEscapar(imgUrl), r.url).href, 400000, 'image/*')) : null;
    if (titulo || desc) v = { tipo: 'pagina', titulo, desc, site, img };
  }
  PREVIAS.set(url, { at: now(), v });
  if (PREVIAS.size > 300) PREVIAS.delete(PREVIAS.keys().next().value);
  return v;
}

// ------------------------------------------------------------------ validação
class UserError extends Error {}
const fail = (m) => { throw new UserError(m); };
const str = (v, min, max, label) => {
  v = String(v ?? '').trim();
  if (v.length < min || v.length > max) fail(`${label} precisa ter de ${min} a ${max} caracteres.`);
  return v;
};
const color = (v) => (/^#[0-9a-f]{6}$/i.test(v) ? v : '#5865f2');
const COLORS = ['#5865f2', '#eb459e', '#57f287', '#fee75c', '#ed4245', '#3ba55c', '#faa61a', '#9b59b6', '#1abc9c', '#e67e22'];
const pick = () => COLORS[Math.floor(Math.random() * COLORS.length)];
const inviteCode = () => { const a = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789'; let s = ''; for (const b of crypto.randomBytes(8)) s += a[b % a.length]; return s; };

async function needGuild(conn, gid, ownerOnly) {
  const g = await SQL.guild.get(Number(gid));
  if (!g || !(await isMember(g.id, conn.uid))) fail('Servidor não encontrado.');
  if (ownerOnly && g.owner_id !== conn.uid) fail('Só o dono do servidor pode fazer isso.');
  return g;
}
// ------------------------------------------------------------------ agenda (sessões marcadas)
const AGENDA_RUN = 4 * 3600000; // uma sessão conta como "acontecendo" até 4 h depois do início
const isAgendaMaster = async (g, uid) => !!((await perms(g, uid)) & (P.MANAGE_GUILD | P.RPG_MASTER | P.CO_MASTER));
// a próxima vez que a sessão acontece (sessão semanal anda de 7 em 7 dias); null se já passou
function agendaOcc(a, t = now()) {
  if (a.start + AGENDA_RUN > t) return a.start;
  if (a.repeat !== 'semanal') return null;
  const W = 7 * DAY;
  return a.start + Math.ceil((t - AGENDA_RUN - a.start) / W) * W;
}
async function agendaItems(gid) {
  const out = [];
  for (const a of await q('SELECT * FROM agenda WHERE guild_id = ? ORDER BY start').all(gid)) {
    const occ = agendaOcc(a);
    if (occ == null) continue;
    const rsvp = {};
    for (const r of await q('SELECT user_id, answer FROM agenda_rsvp WHERE agenda_id = ? AND occ = ?').all(a.id, occ)) rsvp[r.user_id] = r.answer;
    out.push({ id: a.id, guildId: gid, title: a.title, description: a.description, start: occ, repeat: a.repeat, by: a.created_by, rsvp });
  }
  return out.sort((x, y) => x.start - y.start);
}
// sessões que já passaram (as últimas 20), com as respostas guardadas só para consulta
async function agendaPast(gid) {
  const out = [], t = now(), W = 7 * DAY;
  for (const a of await q('SELECT * FROM agenda WHERE guild_id = ? ORDER BY start DESC').all(gid)) {
    const occ = agendaOcc(a, t);
    // sessão única que passou, ou a última vez de uma semanal (a anterior à próxima)
    const last = occ == null ? a.start : a.repeat === 'semanal' && occ - W >= a.start ? occ - W : null;
    if (last == null || last + AGENDA_RUN > t) continue;
    const rsvp = {};
    for (const r of await q('SELECT user_id, answer FROM agenda_rsvp WHERE agenda_id = ? AND occ = ?').all(a.id, last)) rsvp[r.user_id] = r.answer;
    out.push({ id: a.id, guildId: gid, title: a.title, description: a.description, start: last, repeat: a.repeat, by: a.created_by, rsvp, past: true });
  }
  return out.sort((x, y) => y.start - x.start).slice(0, 20);
}
async function needChannel(conn, cid, ownerOnly) {
  const c = await SQL.channel.get(Number(cid));
  if (!c) fail('Canal não encontrado.');
  const g = await needGuild(conn, c.guild_id, ownerOnly);
  // canal privado: para quem não tem o cargo, é como se não existisse
  if (chanRoles(c)) { await guildRoles(g.id); if (!canSeeChannelSync(g, c, conn.uid)) fail('Canal não encontrado.'); }
  return { c, g };
}
function rate(conn, key, max, ms) {
  const t = now(), r = (conn.rate[key] ||= []);
  while (r.length && t - r[0] > ms) r.shift();
  if (r.length >= max) fail('Calma! Você está indo rápido demais.');
  r.push(t);
}

// ------------------------------------------------------------------ voz
async function leaveVoice(uid, conn) {
  const v = voice.get(uid);
  if (!v || (conn && v.conn !== conn)) return;
  voice.delete(uid);
  if (![...voice.values()].some((x) => x.channelId === v.channelId)) MUSICA.delete(v.channelId); // chamada vazia: some a fila
  await toGuild(v.guildId, 'voice', { userId: uid, guildId: v.guildId, channelId: null });
  await transmSaiu(uid, v);
  const n = NARRA.get(v.channelId);
  if (n) { // narração: some a mão de quem saiu; a voz vazia desliga o modo
    n.maos.delete(uid); n.voz.delete(uid);
    if (![...voice.values()].some((x) => x.channelId === v.channelId)) NARRA.delete(v.channelId);
    await toGuild(v.guildId, 'narracao', { guildId: v.guildId, ...narraPayload(v.channelId) });
  }
  LOG('voice leave', uid);
}
async function kickFromVoice(uid) {
  const v = voice.get(uid);
  if (!v) return;
  await leaveVoice(uid);
  send(v.conn, { t: 'ev', ev: 'voiceKicked', d: {} });
}

// ------------------------------------------------------------------ mesa de RPG (canais do tipo 'rpg')
// Cada mesa é um conjunto de documentos JSON ("state/map", "tokens/abc", "sheets/xyz"…).
// Ficam em memória enquanto alguém usa a mesa e são gravados no banco em lote, a cada segundo.
// Imagens ("images/…") vão direto para o banco e são lidas sob demanda.
const RPG_MAX_DOC = 200 * 1024;
const rpgTables = new Map(); // channelId -> { cid, gid, ownerId, docs: Map, subs: Set, dirty: Set, ready: Promise }
const parentOf = (p) => p.split('/').slice(0, -1).join('/');
const isImagePath = (p) => p.startsWith('images/');
const validPath = (p) => typeof p === 'string' && p.length < 200 && /^[\w-]+(\/[\w-]+)*$/.test(p) && p.split('/').length % 2 === 0;

async function rpgTable(conn, cid) {
  cid = Number(cid);
  let t = rpgTables.get(cid);
  if (!t) {
    const c = await SQL.channel.get(cid);
    if (!c || c.type !== 'rpg') fail('Mesa não encontrada.');
    const g = await SQL.guild.get(c.guild_id);
    t = { cid, gid: c.guild_id, ownerId: g.owner_id, docs: new Map(), subs: new Set(), dirty: new Set(), idleSince: 0, mestreEdita: settingsOf(g).mestreEditaFichas !== false };
    t.ready = (async () => {
      await guildRoles(c.guild_id); // para saber quem tem o cargo de mestre
      const rows = await q("SELECT path, data, v FROM rpg_docs WHERE channel_id = ? AND path NOT LIKE 'images/%'").all(cid);
      for (const r of rows) { try { t.docs.set(r.path, { data: JSON.parse(r.data), v: r.v }); } catch {} }
    })();
    rpgTables.set(cid, t);
    t.ready.catch(() => rpgTables.delete(cid));
  }
  await t.ready;
  if (!(await isMember(t.gid, conn.uid))) fail('Você não está nesse servidor.');
  const pc = await chanPriv(cid);
  if (chanRoles(pc) && !canSeeChannelSync({ id: t.gid, owner_id: t.ownerId }, pc, conn.uid)) fail('Mesa não encontrada.');
  return t;
}
// mestre da mesa: o dono do servidor ou quem tem um cargo com "Mestre das mesas"
const rpgMaster = (t, conn) => t.ownerId === conn.uid || !!(permsSync({ id: t.gid, owner_id: t.ownerId }, conn.uid) & P.RPG_MASTER);

// quem entra nos Bastidores (dono, Mestre, Co-mestre): lê e grava o preparo, mas não vira mestre do mapa
const rpgBastidor = (t, conn) => veBastidores({ id: t.gid, owner_id: t.ownerId }, conn.uid);

// C69: a névoa vale no servidor. Token ou desenho que está sob névoa coberta não sai para o jogador.
// Mesma conta do app (fogCellAt): célula = floor((x - x0) / size), linha e coluna dentro de cols/rows.
function fogEscondeNoServidor(t, data, path) {
  const f = t.docs.get('state/fog')?.data;
  if (!f || !f.on || typeof f.cells !== 'string' || !f.size) return false;
  let x, y;
  if (path.startsWith('tokens/')) { x = data.x; y = data.y; }
  else if (data.a) { x = data.a.x; y = data.a.y; }
  else if (Array.isArray(data.pts) && data.pts.length >= 2) { x = data.pts[0]; y = data.pts[1]; }
  if (typeof x !== 'number' || typeof y !== 'number') return false;
  const c = Math.floor((x - f.x0) / f.size), r = Math.floor((y - f.y0) / f.size);
  if (c < 0 || r < 0 || c >= f.cols || r >= f.rows) return false;
  return f.cells[r * f.cols + c] === '1';
}

// L39: o servidor também não manda ao jogador o token que a luz deixa fora da visão dele.
// A conta é a mesma do app: backend/shared/luz.mjs é cópia de renderer/rpg/luz.js (um teste confere que são iguais).
const LUZ = {};
const luzReady = (async () => {
  const { pathToFileURL } = require('url');
  Object.assign(LUZ, await import(pathToFileURL(path.join(__dirname, 'shared', 'luz.mjs')).href));
})();
const centroServidor = (t, gsz) => { const h = ((t.size || 1) * gsz) / 2; return { x: t.x + h, y: t.y + h }; };
// a cena de luz vista pelo jogador; fica guardada até algum token ou state/* mudar (t.visV)
function cenaLuzServidor(t) {
  if (t.visCache && t.visCache.v === (t.visV || 0)) return t.visCache.val;
  const lz = t.docs.get('state/luz')?.data || {};
  const val = { on: !!lz.on };
  if (val.on) {
    const gsz = t.docs.get('state/map')?.data?.grid?.size || 70;
    const toks = [];
    for (const [p, x] of t.docs) if (p.startsWith('tokens/') && x.data) toks.push({ ...x.data, id: p.slice(7) });
    const segs = LUZ.bloqueios(lz.paredes);
    const f = t.docs.get('state/fog')?.data;
    if (lz.nevoaParede) segs.push(...LUZ.bordasDaGrade(f)); // L1: a borda da névoa vira parede (mesmo cálculo do app)
    let fontes = LUZ.fontesDeLuz(lz.luzes, toks, gsz);
    const segsLuz = LUZ.semCortina(segs);
    // luz secundária só vale onde uma luz primária alcança (espelha cena() em luz-mesa.js)
    const prim = fontes.filter((q) => !q.sec);
    fontes = fontes.filter((q) => !q.sec || prim.some((p0) => Math.hypot(p0.x - q.x, p0.y - q.y) <= p0.penumbra && LUZ.temLinha(p0, q, LUZ.segsDoAndar(segsLuz, p0.andar))));
    const A = lz.area && lz.area.cells ? lz.area : null, amb = lz.ambiente || 'claro';
    const ambienteEm = (p) => {
      let a = null;
      if (A && A.size === gsz) {
        const c = Math.floor(p.x / A.size), r = Math.floor(p.y / A.size);
        if (c >= 0 && r >= 0 && c < A.cols && r < A.rows) { const v = A.cells.charCodeAt(r * A.cols + c) - 48; a = v === 1 ? 'penumbra' : v === 2 ? 'claro' : v === 3 ? 'escuro' : null; }
      }
      return LUZ.ambienteComArea(amb, a); // L18 (opção B): a área só clareia; mesmo critério do app (luz.js)
    };
    Object.assign(val, { toks, segs, segsLuz, fontes, gsz, ambienteEm, individual: lz.visao === 'individual' });
  }
  t.visCache = { v: t.visV || 0, val };
  return val;
}
// o jogador enxerga este token? (espelha tokenVisivel() em luz-mesa.js: os tokens dele sempre; os outros, se algum dele enxerga)
// Visão individual: aqui entram todos os tokens do jogador (o app mostra um de cada vez). Ver mais nunca esconde o que ele deve ver.
function tokenVisivelNoServidor(t, conn, id, data) {
  if (!LUZ.nivelEm) return false; // o módulo de luz ainda não carregou: esconde por segurança
  if (typeof data.x !== 'number' || typeof data.y !== 'number') return true;
  const c = cenaLuzServidor(t);
  if (!c.on) return true;
  const me = String(conn.uid);
  let meus = c.toks.filter((x) => !x.hidden && (tokenMine(t, x, me) || (x.olhos || []).map(String).includes(me)));
  // visão individual: só o token que o jogador selecionou (ou o primeiro dele), igual ao app
  if (c.individual && meus.length > 1) { const sel = t.docs.get('vis/' + me)?.data?.sel; meus = [meus.find((x) => x.id === sel) || meus[0]]; }
  const obs = meus.map((x) => ({ ...centroServidor(x, c.gsz), visao: (x.conds || []).includes('Cego') ? 'cego' : x.visao || x.visaoFicha || 'normal', alcance: x.alcanceFicha || 0, id: x.id, andar: x.andar || 0 })); // L24: alcance da ficha. L20: Cego (condição) manda; senão o sentido
  if (obs.some((o) => o.id === id)) return true;
  const p = centroServidor(data, c.gsz);
  if (!obs.length) return LUZ.nivelEm(p, c.fontes, c.segsLuz, c.ambienteEm) !== 'escuro';
  return obs.some((o) => LUZ.observadorVe(o, p, c.fontes, c.segs, c.ambienteEm, c.gsz, c.segsLuz));
}

function rpgCanRead(t, conn, path, data) {
  const col = path.split('/')[0];
  if (col === 'mestre') return rpgBastidor(t, conn); // Bastidores: rascunhos, tabelas e preparo (nem o aviso de apagado vai a jogador)
  if (!data) return true;
  if (col === 'secretRolls') return rpgMaster(t, conn);
  if (col === 'sheets' && data.modelo) return rpgBastidor(t, conn); // biblioteca de NPCs (com os segredos): nem quem a criou e deixou de ser co-mestre
  if (col === 'rolls' && data.stub) return rpgMaster(t, conn); // aviso antigo "rolou em segredo": só o mestre recebe (nenhum jogador vê)
  if (col === 'rolls' && Array.isArray(data.para)) return data.para.includes(conn.uid); // rolagem de conversa privada
  // fichas: o jogador recebe as dele, e as de outros só se estiverem na iniciativa (não ocultas); o mestre recebe todas
  if (col === 'sheets') {
    if (rpgMaster(t, conn) || data.owner === String(conn.uid)) return true;
    const init = t.docs.get?.('state/init')?.data?.list || [];
    return !data.hidden && init.some((e) => e && e.sheetId === path.split('/')[1]);
  }
  // T25: coleção pessoal (colecao/<uid>): só o mestre e o próprio jogador
  if (col === 'colecao') return rpgMaster(t, conn) || path.split('/')[1] === String(conn.uid);
  // oculto (token, desenho, forma): o jogador nem recebe; só o mestre e quem criou
  if (data.hidden === true && col !== 'state') return rpgMaster(t, conn) || data.owner === String(conn.uid) || data.by === String(conn.uid);
  if (col === 'vis') return rpgMaster(t, conn) || path.split('/')[1] === String(conn.uid); // seleção de cada jogador é só dele
  if ((col === 'tokens' || col === 'drawings') && !rpgMaster(t, conn)) {
    const meu = col === 'tokens' ? tokenMine(t, data, String(conn.uid)) : data.by === String(conn.uid);
    if (!meu && fogEscondeNoServidor(t, data, path)) return false;
    if (!meu && col === 'tokens' && !tokenVisivelNoServidor(t, conn, path.slice(7), data)) return false;
  }
  return true;
}
// L6: porta secreta não sai do servidor para o jogador (ele nem sabe que existe); o mestre recebe tudo
function dadoParaQuem(t, conn, path, data) {
  if (!data || path !== 'state/luz' || !data.paredes || rpgMaster(t, conn)) return data;
  const paredes = {};
  for (const [id, w] of Object.entries(data.paredes)) {
    if (w && w.secreta) continue;
    // a cor da parede é do mestre: só vai para o jogador se a parede estiver marcada "Mostrar para jogadores" (cj)
    if (w && w.cor != null && !(w.cj === 1 || w.cj === true)) { const { cor: _cor, ...resto } = w; paredes[id] = resto; } else paredes[id] = w;
  }
  return { ...data, paredes };
}
// o token é meu: pelo campo owner ou por estar ligado a uma ficha minha
// campos de token que só o mestre muda (no token do jogador o valor pode ficar igual, mas não pode mudar)
const TOKEN_SO_MESTRE = ['tam', 'size', 'aura', 'luz', 'visao', 'sensLuz', 'olhos', 'bando', 'pai', 'locked'];
const TOKEN_SO_MESTRE_NOVO = ['hidden', 'locked', 'nomeModo', 'olhos', 'bando', 'aura', 'pai'];
// escrever num token: se ele tem dono, só o dono; sem dono, vale a ficha ligada
function tokenEscrevivel(t, data, me) {
  if (!data) return false;
  if (data.owner != null && data.owner !== '') return String(data.owner) === me;
  return tokenMine(t, data, me);
}
function tokenMine(t, data, me) {
  if (!data) return false;
  if (data.owner != null && String(data.owner) === me) return true;
  const sh = data.sheetId && t.docs.get('sheets/' + data.sheetId);
  return !!sh && String(sh.data?.owner) === me;
}

// regras de quem pode escrever o quê (iguais às do Firestore da versão web)
// L6: a única mudança é o estado aberto/fechado de portas liberadas para jogadores (jog, sem trancada)
function soAbrirPortaDeJogador(old, data) {
  if (!data || typeof data !== 'object') return false;
  const o = old || {};
  const chaves = new Set([...Object.keys(o), ...Object.keys(data)]);
  for (const k of chaves) if (k !== 'paredes' && JSON.stringify(o[k] ?? null) !== JSON.stringify(data[k] ?? null)) return false;
  const pa = o.paredes || {}, pd = data.paredes || {};
  for (const id of new Set([...Object.keys(pa), ...Object.keys(pd)])) {
    const a = pa[id], b = pd[id];
    if (JSON.stringify(a ?? null) === JSON.stringify(b ?? null)) continue;
    if (!a || !b || !a.d || !a.jog || a.trancada) return false;
    const { o: _oa, ...ra } = a, { o: _ob, ...rb } = b; // o mesmo, exceto o estado aberto
    if (JSON.stringify(ra) !== JSON.stringify(rb)) return false;
  }
  return true;
}
// Tabuleiro: "state/assentos" = { s: { "<id da pessoa>": vaga } }. vaga = número de 0 até (vagas - 1), ou -1 = na Fila (por escolha).
// Regras (valem aqui, mesmo mexendo direto nos dados): cada um muda só o próprio lugar (o mestre muda o de todos);
// vaga ocupada por outra pessoa é recusada; o dono (mestre) não senta em vaga de jogador; só gente da campanha.
function vagasDaMesa(t) { const n = Number(t.docs.get('state/mesa')?.data?.vagas); return [3, 4, 5, 6].includes(n) ? n : 5; }
function assentosCheck(t, conn, old, data, master) {
  const me = String(conn.uid), deny = () => fail('Sem permissão para sentar aí.');
  const ruim = (x) => !x || typeof x !== 'object' || Array.isArray(x);
  if (data && (ruim(data) || Object.keys(data).some((k) => k !== 's') || (data.s != null && ruim(data.s)))) deny();
  const novo = (data && data.s) || {}, velho = (old && !ruim(old) && old.s) || {};
  if (Object.keys(novo).length > 60) deny();
  const vagas = vagasDaMesa(t), donos = new Set();
  for (const u of new Set([...Object.keys(novo), ...Object.keys(velho)])) {
    if (novo[u] === velho[u]) continue;
    if (!master && u !== me) deny(); // ninguém mexe no lugar de outro
    if (novo[u] === undefined) continue; // saiu da lista: ok (a própria pessoa ou o mestre)
    const v = novo[u];
    if (!Number.isInteger(v) || v < -1 || v >= vagas) deny();
    if (String(t.ownerId) === u || !memberCache.get(t.gid)?.has(Number(u))) deny();
  }
  for (const v of Object.values(novo)) { if (v < 0) continue; if (donos.has(v)) fail('Essa vaga já está ocupada.'); donos.add(v); }
}
// diminuiu as vagas: quem estava em vaga que não existe mais vai para a Fila
function podarAssentos(t) {
  const a = t.docs.get('state/assentos'); if (!a || !a.data || !a.data.s) return null;
  const vagas = vagasDaMesa(t), s = { ...a.data.s }; let mudou = false;
  for (const [u, v] of Object.entries(s)) if (v >= vagas) { s[u] = -1; mudou = true; }
  if (!mudou) return null;
  const data = { s }, v = a.v + 1;
  t.docs.set('state/assentos', { data, v }); t.dirty.add('state/assentos');
  return { path: 'state/assentos', data, v };
}
// Vaga automática (Tabuleiro ligado): quem está na mesa e ainda não tem lugar recebe a primeira vaga livre, na ordem de chegada.
// Se não couber, fica sem registro (Fila) e é sentado assim que uma vaga liberar. O servidor decide e avisa todos: as telas não divergem.
// `tirar` = id de quem acabou de sair (perde o lugar). Devolve a mudança para transmitir, ou null.
function assentosAuto(t, tirar) {
  if (!t.docs.get('state/mesa')?.data?.on) return null;
  const a = t.docs.get('state/assentos'), s = { ...((a && a.data && a.data.s) || {}) };
  let mudou = false;
  if (tirar != null && s[String(tirar)] !== undefined) { delete s[String(tirar)]; mudou = true; }
  const vagas = vagasDaMesa(t), usados = new Set(Object.values(s).filter((v) => Number.isInteger(v) && v >= 0)), vistos = new Set();
  for (const c of t.subs) { // ordem de chegada na mesa
    if (c.ws.readyState !== 1 || !memberCache.get(t.gid)?.has(c.uid)) continue;
    const k = String(c.uid);
    if (k === String(t.ownerId) || vistos.has(k)) continue;
    vistos.add(k);
    if (s[k] !== undefined) continue;
    let i = 0; while (i < vagas && usados.has(i)) i++;
    if (i >= vagas) continue; // sem vaga: Fila
    s[k] = i; usados.add(i); mudou = true;
  }
  if (!mudou) return null;
  const data = { s }, v = (a ? a.v : 0) + 1;
  t.docs.set('state/assentos', { data, v }); t.dirty.add('state/assentos');
  return { path: 'state/assentos', data, v };
}
// Pedido C: o caminho do centro do token (do lugar antigo ao novo) cruza parede, janela, cortina ou porta fechada?
// Vale com a luz ligada na cena, a não ser que o mestre desligue "Parede bloqueia jogadores" (bloqMov === false).
// Paredes invisíveis e secretas contam (o servidor tem todas). Mesma conta do app (luz-mesa.js, movimentoBloqueado).
function paredeNoCaminho(t, old, data) {
  if (!LUZ.temLinha || typeof data.x !== 'number' || typeof data.y !== 'number' || typeof old.x !== 'number' || typeof old.y !== 'number') return false;
  if (data.x === old.x && data.y === old.y) return false;
  const lz = t.docs.get('state/luz')?.data;
  if (!lz || !lz.on || lz.bloqMov === false || !lz.paredes) return false;
  const segs = Object.values(lz.paredes).filter((w) => w && !(w.d && w.o) && Array.isArray(w.a) && Array.isArray(w.b)).map((w) => ({ a: { x: w.a[0], y: w.a[1] }, b: { x: w.b[0], y: w.b[1] } }));
  if (!segs.length) return false;
  const gsz = t.docs.get('state/map')?.data?.grid?.size || 70, tam = data.size ?? old.size;
  return !LUZ.temLinha(centroServidor({ ...old, size: tam }, gsz), centroServidor({ x: data.x, y: data.y, size: tam }, gsz), segs);
}
function rpgCheck(t, conn, path, old, data) {
  const me = String(conn.uid), master = rpgMaster(t, conn);
  const [col, id] = path.split('/');
  const deny = () => fail('Sem permissão para alterar isso na mesa.');
  // biblioteca de NPCs: o co-mestre também cria, edita e tira (só o que é e continua sendo modelo)
  if (col === 'sheets' && (old ? old.modelo : data?.modelo) && (!data || data.modelo) && rpgBastidor(t, conn)) return;
  if (col === 'sheets' && (old?.modelo || data?.modelo) && !rpgBastidor(t, conn)) deny();
  switch (col) {
    case 'mestre': // Bastidores: só mestre e co-mestre
      if (!rpgBastidor(t, conn)) deny();
      return;
    case 'state':
      // L6: jogador só mexe no estado da luz para abrir/fechar uma porta que o mestre liberou
      if (!master && id === 'luz' && soAbrirPortaDeJogador(old, data)) return;
      // cor e invisível das paredes: só o mestre grava (jogador cai na regra de permissão abaixo); a cor tem de ser #rrggbb (ou vazia = padrão)
      if (id === 'luz' && data && data.paredes && typeof data.paredes === 'object') {
        for (const w of Object.values(data.paredes)) {
          if (w && w.cor != null && w.cor !== '' && !/^#[0-9a-f]{6}$/i.test(String(w.cor))) fail('Cor de parede inválida.');
          if (w && w.inv != null && ![0, 1, true, false].includes(w.inv)) fail('Valor de parede invisível inválido.');
          if (w && w.cj != null && ![0, 1, true, false].includes(w.cj)) fail('Valor de "mostrar cor para jogadores" inválido.');
        }
      }
      if (id === 'assentos') { assentosCheck(t, conn, old, data, master); return; } // tabuleiro: quem senta em qual vaga
      // iniciativa: jogador rola e tira a propria entrada, mas so passa o turno (ou muda a rodada) se for a vez dele
      if (!master && id === 'init') {
        const o = old || {}, n = data || {};
        if ((o.turnId ?? null) !== (n.turnId ?? null) || (o.round ?? 1) !== (n.round ?? 1)) {
          const vez = (o.list || []).find((x) => x && x.id === o.turnId);
          if (!vez || String(vez.uid) !== me) deny();
        }
        return;
      }
      if (!master && id !== 'init') deny(); return;
    case 'tokens': {
      if (master) return;
      // jogador: cria tokens que ficam dele; só mexe nos seus (pelo campo dono ou pela ficha dele);
      // não troca o dono, a ficha ligada nem a visibilidade; token travado só o mestre move
      if (!old) {
        if (!data) deny();
        data.owner = me;
        // token novo de jogador nasce sem poderes de mestre (oculto, travado, luz de visão alheia, bando, nome no mapa)
        for (const k of TOKEN_SO_MESTRE_NOVO) delete data[k];
        if (data.sheetId && String(t.docs.get('sheets/' + data.sheetId)?.data?.owner) !== me) deny();
        return;
      }
      // só é "dele" se o dono do token é ele (token sem dono: vale a ficha dele). Token de dono mestre/outro jogador nunca vale pela ficha.
      if (!tokenEscrevivel(t, old, me)) deny();
      if (old.locked && (!data || data.x !== old.x || data.y !== old.y || !data.locked)) deny();
      // Pedido C: jogador não atravessa parede nem porta fechada (o mestre passou direto, acima)
      if (data && paredeNoCaminho(t, old, data)) fail('Parede no caminho: o token não atravessa.');
      if (data && (String(data.owner ?? '') !== String(old.owner ?? '') || !!data.hidden !== !!old.hidden)) deny();
      // Bloco 2: o modo do nome no mapa ("nunca", "ao passar o mouse", "sempre") é só do mestre
      if (data && (data.nomeModo ?? null) !== (old.nomeModo ?? null)) deny();
      // configurações do token (tamanho, aura, luz, visão, bando, anexo): só o mestre muda, mesmo no token do jogador
      // (exceção: Forma Selvagem, ação da ficha do próprio jogador, troca o tamanho junto com o campo "forma")
      if (data) {
        const formaMudou = JSON.stringify(data.forma ?? null) !== JSON.stringify(old.forma ?? null);
        for (const k of TOKEN_SO_MESTRE) if (!(formaMudou && (k === 'tam' || k === 'size')) && JSON.stringify(data[k] ?? null) !== JSON.stringify(old[k] ?? null)) deny();
      }
      // trocar a ficha ligada: só para nenhuma ou para uma ficha minha
      if (data && (data.sheetId ?? null) !== (old.sheetId ?? null) && data.sheetId && String(t.docs.get('sheets/' + data.sheetId)?.data?.owner) !== me) deny();
      return;
    }
    case 'drawings':
      if (!old && data) { data.by = me; return; }
      if (!master && old?.by !== me) deny(); return;
    case 'rolls': // registro de rolagens: ninguém edita; o mestre só apaga (limpar histórico)
      if (!old && data) {
        data.by = me; data.secret = false;
        if (data.stub || data.kind === 'chat') { for (const k of ['expr', 'total', 'detail', 'nat', 'multi', 'dmg', 'crit', 'fumble', 'rid']) delete data[k]; }
        else sealTableRoll(conn.uid, data);
        return;
      }
      if (!master || data) deny(); return;
    case 'secretRolls':
      if (!master) deny();
      if (!old && data) { data.by = me; data.secret = true; sealTableRoll(conn.uid, data); return; }
      if (data) deny(); return;
    case 'sheets':
      // "Mestre pode editar fichas" desligado: o mestre só mexe nas fichas dele (as dos jogadores ficam só com o dono)
      if (master) { if (t.mestreEdita === false && old && String(old.owner) !== me) deny(); return; }
      if (!old && data?.hidden && data.owner === me && rpgBastidor(t, conn)) return; // co-mestre: "Usar" da biblioteca cria ficha oculta
      if (!old) { if (!data || data.owner !== me || data.hidden) deny(); return; }
      if (old.owner !== me) deny();
      if (data && (data.owner !== old.owner || !!data.hidden !== !!old.hidden)) deny();
      return;
    case 'vistos': // L28: memória do mapa: cada jogador grava só a própria
      if (!master && id !== me) deny(); return;
    case 'vis': // L27: qual token o jogador selecionou (visão individual); só o próprio
      if (!master && id !== me) deny(); return;
    case 'images': if (old !== undefined && old !== null && !master) deny(); return;
    case 'colecao': if (!master && id !== me) deny(); return; // T25: cada jogador grava só a própria coleção
    case 'conteudo': if (!master) deny(); return; // T22–T27: conteúdo da mesa (uma entrada por documento); só o mestre grava
    case 'live': if (id !== me) deny(); return;
    default: deny();
  }
}

// valores especiais vindos do app: {"__sv":"ts"} = hora do servidor, {"__sv":"del"} = apagar o campo
const isSentinel = (v, k) => v && typeof v === 'object' && !Array.isArray(v) && v.__sv === k;
function resolveTs(v) {
  if (isSentinel(v, 'ts')) return now();
  if (Array.isArray(v)) return v.map(resolveTs);
  if (v && typeof v === 'object') { const o = {}; for (const [k, x] of Object.entries(v)) if (!isSentinel(x, 'del')) o[k] = resolveTs(x); return o; }
  return v;
}
function deepMerge(base, patch) {
  const out = { ...(base && typeof base === 'object' && !Array.isArray(base) ? base : {}) };
  for (const [k, v] of Object.entries(patch)) {
    if (isSentinel(v, 'del')) delete out[k];
    else if (v && typeof v === 'object' && !Array.isArray(v) && !isSentinel(v, 'ts')) out[k] = deepMerge(out[k], v);
    else out[k] = resolveTs(v);
  }
  return out;
}
function applyUpdate(base, patch) {
  const out = JSON.parse(JSON.stringify(base || {}));
  for (const [key, v] of Object.entries(patch)) {
    const ks = key.split('.'); let o = out;
    for (let i = 0; i < ks.length - 1; i++) { if (!o[ks[i]] || typeof o[ks[i]] !== 'object' || Array.isArray(o[ks[i]])) o[ks[i]] = {}; o = o[ks[i]]; }
    const last = ks[ks.length - 1];
    if (isSentinel(v, 'del')) delete o[last]; else o[last] = resolveTs(v);
  }
  return out;
}

function rpgBroadcast(t, changes, from, tag) {
  // névoa ou grade mudou: tokens e desenhos podem ter entrado ou saído da área vista; reenvia todos para o jogador
  const fogMudou = changes.some((ch) => ch.path === 'state/fog' || ch.path === 'state/map');
  // L39: luz mudou (ou um token andou com a luz ligada): tokens podem ter entrado ou saído da visão do jogador
  const luzMudou = changes.some((ch) => ch.path === 'state/luz' || ch.path === 'state/map' || ch.path === 'state/fog');
  const luzLigada = !!t.docs.get('state/luz')?.data?.on;
  const visMudou = luzMudou || (luzLigada && changes.some((ch) => ch.path.startsWith('tokens/') || ch.path.startsWith('vis/')));
  for (const c of [...t.subs]) {
    if (c.ws.readyState !== 1 || !memberCache.get(t.gid)?.has(c.uid)) { t.subs.delete(c); continue; }
    let base = changes;
    if ((fogMudou || visMudou) && !rpgMaster(t, c)) {
      const vistos = new Set(changes.map((ch) => ch.path)); base = [...changes];
      for (const [p, x] of t.docs) if ((p.startsWith('tokens/') || (fogMudou && p.startsWith('drawings/'))) && !vistos.has(p)) base.push({ path: p, data: x.data, v: x.v, antes: x.data });
    }
    // rastro: o que já era escondido (token oculto, ficha oculta, modelo) e continua assim não manda nem o caminho a quem não lê
    const oculto = (d) => !!d && (d.hidden === true || !!d.modelo);
    base = base.filter((ch) => { const doc = ch.data || ch.antes; return !(oculto(doc) && (!ch.antes || oculto(ch.antes)) && !rpgCanRead(t, c, ch.path, doc)); });
    if (!base.length) continue;
    // rastro: o que é só do mestre (Bastidores, rolagem secreta, rolagem de conversa restrita) não manda nem o caminho ao jogador
    const SO_MESTRE = (p) => ['mestre', 'secretRolls', 'rolls'].includes(String(p).split('/')[0]);
    const list = base.filter((ch) => rpgMaster(t, c) || !SO_MESTRE(ch.path) || rpgCanRead(t, c, ch.path, ch.data)).map(({ antes: _a, ...ch }) => (rpgCanRead(t, c, ch.path, ch.data) ? { ...ch, data: dadoParaQuem(t, c, ch.path, ch.data) } : { path: ch.path, data: null, v: ch.v }));
    if (!list.length) continue;
    send(c, { t: 'ev', ev: 'rpg', d: { cid: t.cid, changes: list, ...(c === from ? { tag } : {}) } });
  }
}

async function rpgFlush() {
  for (const t of rpgTables.values()) {
    if (t.dirty.size) {
      const stmts = [];
      for (const p of t.dirty) {
        const d = t.docs.get(p);
        if (d) stmts.push({ sql: 'INSERT INTO rpg_docs (channel_id, path, parent, data, v, updated) VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT(channel_id, path) DO UPDATE SET data = excluded.data, v = excluded.v, updated = excluded.updated', args: [t.cid, p, parentOf(p), JSON.stringify(d.data), d.v, now()] });
        else stmts.push({ sql: 'DELETE FROM rpg_docs WHERE channel_id = ? AND path = ?', args: [t.cid, p] });
      }
      t.dirty.clear();
      try { await db.batch(stmts, 'write'); } catch (e) { console.error('rpg flush', e.message); for (const s of stmts) t.dirty.add(s.args[1]); }
    }
    // ninguém usando há 10 min: libera a memória
    if (!t.subs.size && !t.dirty.size) { t.idleSince ||= now(); if (now() - t.idleSince > 600000) rpgTables.delete(t.cid); }
    else t.idleSince = 0;
  }
}
// tira mesas da memória (usado ao apagar ou restaurar uma campanha), sem gravar o que estava nelas
function rpgEvict(cids) {
  for (const cid of cids) { const tb = rpgTables.get(Number(cid)); if (!tb) continue; tb.dirty.clear(); for (const c of tb.subs) c.rpg?.delete?.(tb.cid); rpgTables.delete(Number(cid)); }
}
const BK = makeBackup({ db, q, now: () => Date.now(), rpgFlush: () => rpgFlush(), rpgEvict });
const lastBackupTs = () => BK.lastTs(null).catch(() => null);
let flushing = false;
setInterval(async () => { if (flushing) return; flushing = true; try { await rpgFlush(); } finally { flushing = false; } }, 1000);
async function flushAndExit() { try { await rpgFlush(); } catch {} process.exit(0); }
process.on('SIGTERM', flushAndExit); process.on('SIGINT', flushAndExit);

// mantém só as últimas rolagens
function rpgPrune(t, col, keep) {
  const list = [...t.docs.entries()].filter(([p]) => p.startsWith(col + '/'));
  if (list.length <= keep + 50) return;
  list.sort((a, b) => (a[1].data.n || 0) - (b[1].data.n || 0));
  for (const [p] of list.slice(0, list.length - keep)) { t.docs.delete(p); t.dirty.add(p); }
}

// ------------------------------------------------------------------ dados rolados no servidor
// O app pede a rolagem; o servidor rola (gerador seguro), guarda o resultado com um código (rid)
// e só aceita gravar na mesa ou no chat resultados que ele mesmo emitiu, uma vez em cada lugar.
const DICE = {};
const diceReady = (async () => {
  const { pathToFileURL } = require('url');
  Object.assign(DICE, await import(pathToFileURL(path.join(__dirname, 'shared', 'diceengine.mjs')).href));
  Object.assign(DICE, await import(pathToFileURL(path.join(__dirname, 'shared', 'cartao.mjs')).href));
})();
const ISSUED = new Map(); // rid -> { uid, res, ts, used: Set('mesa' | 'chat') }
const ISSUED_TTL = 15 * 60000;
function issueRoll(uid, res) {
  if (ISSUED.size > 20000) for (const [k, v] of ISSUED) { if (now() - v.ts > ISSUED_TTL) ISSUED.delete(k); }
  const rid = crypto.randomBytes(9).toString('base64url');
  ISSUED.set(rid, { uid, res, ts: now(), used: new Set() });
  return { ...res, rid };
}
setInterval(() => { for (const [k, v] of ISSUED) if (now() - v.ts > ISSUED_TTL) ISSUED.delete(k); }, 60000).unref();
function takeIssued(uid, rid, where) {
  const x = rid && ISSUED.get(String(rid));
  if (!x || x.uid !== uid) fail('Essa rolagem não veio do servidor. Atualize o app e role de novo.');
  if (x.used.has(where)) fail('Essa rolagem já foi usada.');
  x.used.add(where);
  return x.res;
}
const cleanMulti = (m) => (Array.isArray(m) ? m.map((x) => ({ expr: x.expr, total: x.total, detail: String(x.detail), nat: x.nat ?? null })) : null);
// rolagem da mesa (rolls/ e secretRolls/): os números vêm do que o servidor rolou
function sealTableRoll(uid, data) {
  const r = takeIssued(uid, data.rid, 'mesa');
  Object.assign(data, { expr: r.expr, total: r.total, detail: String(r.detail), nat: r.nat ?? null, multi: cleanMulti(r.multi), srv: true });
  const margem = Math.min(20, Math.max(2, Number(data.margem) || 20));
  if (data.crit && !(r.nat != null && r.nat >= margem)) data.crit = false;
  if (data.fumble && r.nat !== 1) data.fumble = false;
  if (data.dmg && typeof data.dmg === 'object') {
    const d = takeIssued(uid, data.dmg.rid, 'mesa');
    Object.assign(data.dmg, { expr: d.expr, total: d.total, detail: String(d.detail) });
    if (data.dmg.normal && typeof data.dmg.normal === 'object') { const n = takeIssued(uid, data.dmg.normal.rid, 'mesa'); Object.assign(data.dmg.normal, { total: n.total, detail: String(n.detail) }); }
  }
}
// cartão de rolagem no chat: refeito pelo servidor a partir do que ele rolou
function sealChatCard(uid, c) {
  if (!c || typeof c !== 'object') fail('Rolagem inválida.');
  const r = takeIssued(uid, c.rid, 'chat');
  const out = { expr: r.expr, label: String(c.label ?? r.label ?? '').slice(0, 80), total: r.total, detail: String(r.detail), nat: r.nat ?? null, srv: true };
  if (c.who) out.who = String(c.who).slice(0, 60);
  const idOk = (x) => typeof x === 'string' && /^[\w-]{1,60}$/.test(x);
  if (idOk(c.sheetId)) out.sheetId = c.sheetId; // cartão → token no mapa
  if (idOk(c.alvoTk)) out.alvoTk = c.alvoTk;
  if (r.multi) out.multi = r.multi.map((x) => ({ total: x.total, detail: String(x.detail), nat: x.nat ?? null }));
  const alvo = c.alvo && ['def', 'cd'].includes(c.alvo.tipo) && Number.isFinite(+c.alvo.valor) ? { tipo: c.alvo.tipo, valor: Math.round(+c.alvo.valor) } : null;
  if (alvo) {
    out.alvo = alvo;
    const nat = c.natAuto !== false;
    if (out.multi) out.multi.forEach((x) => (x.ok = DICE.acertou(x, alvo.valor, nat))); else out.ok = DICE.acertou(out, alvo.valor, nat);
  }
  if (c.critico && r.nat != null) out.critico = true;
  if (c.dmg && typeof c.dmg === 'object') {
    const d = takeIssued(uid, c.dmg.rid, 'chat');
    out.dmg = { total: d.total, detail: String(d.detail), tipo: String(c.dmg.tipo || '').slice(0, 30) };
  }
  return out;
}
// dados "viciados" SÓ para os testes automáticos (servidor iniciado com CALLAPP_TEST_DICE=1)
const RIG = new Map(); // uid -> valor que todo dado sorteia
function rigged(uid, fn) {
  const v = RIG.get(uid);
  if (v == null) return fn();
  const orig = globalThis.crypto.getRandomValues;
  globalThis.crypto.getRandomValues = (a) => { a.fill(v); return a; };
  try { return fn(); } finally { globalThis.crypto.getRandomValues = orig; }
}
async function rollFor(conn, d) {
  rate(conn, 'roll', 40, 10000);
  await diceReady;
  if (RIG.has(conn.uid)) return rigged(conn.uid, () => rollNow(conn, d));
  return rollNow(conn, d);
}
function rollNow(conn, d) {
  try {
    if (d.card) return issueRoll(conn.uid, DICE.cartaoRolagem(String(d.line || '').slice(0, 300)));
    if (d.line != null) return issueRoll(conn.uid, DICE.rollLine(String(d.line).slice(0, 300)));
    const mult = Math.min(10, Math.max(1, Math.round(+d.mult || 1)));
    return issueRoll(conn.uid, DICE.roll(String(d.expr || '').slice(0, 200), { mult }));
  } catch (e) { if (e instanceof UserError) throw e; fail(e.message); }
}

// quantos dados uma expressão já conferida pelo motor rola ("3#2d6, 1d20" = 7)
function totalDeDados(expr) {
  return String(expr).split(',').reduce((soma, parte) => {
    const rep = Number(/^\s*(\d+)\s*#/.exec(parte)?.[1] || 1);
    return soma + rep * [...parte.matchAll(/(\d*)d(?:\d+|%)(?:(?:kh|kl|dh|dl|k|d)\d+)?/gi)].reduce((s, m) => s + Number(m[1] || 1), 0);
  }, 0);
}
// Rolagem feita no chat também entra na aba Rolagens da mesa. Se a mensagem não é de todos (canal privado, sussurro,
// canal restrito), a rolagem leva a lista de quem pode ver ("para") e o rpgCanRead não a entrega a mais ninguém.
async function rolagemNaAba(conn, messageId) {
  const row = await SQL.message.get(messageId);
  let gid, para = parseVis(row), canal = null;
  if (row.whisper_id) gid = (await q('SELECT guild_id FROM whispers WHERE id = ?').get(row.whisper_id))?.guild_id;
  else { canal = await SQL.channel.get(row.channel_id); gid = canal?.guild_id; }
  if (!gid) return; // conversa entre amigos: não tem mesa
  const g = await SQL.guild.get(gid);
  if (!para && canal && chanRoles(canal)) para = [...memberCache.get(gid)].filter((u) => canSeeChannelSync(g, canal, u));
  const r = JSON.parse(row.meta).roll, eu = await SQL.userById.get(conn.uid);
  const data = {
    by: String(conn.uid), player: eu.display, who: eu.display, color: eu.color, label: r.label || '',
    expr: r.expr, total: r.total, detail: r.detail, nat: r.nat ?? null, multi: r.multi ? r.multi.map((x) => ({ expr: r.expr, total: x.total, detail: x.detail, nat: x.nat ?? null })) : null,
    crit: r.nat === 20, fumble: r.nat === 1, secret: false, srv: true, n: row.ts, ts: row.ts, ...(para ? { para } : {}),
  };
  for (const c of (await SQL.channelsOf.all(gid)).filter((x) => x.type === 'rpg')) {
    let t;
    try { t = await rpgTable(conn, c.id); } catch (e) { if (e instanceof UserError) continue; throw e; } // mesa que a pessoa não vê
    const path = 'rolls/chat' + messageId;
    t.docs.set(path, { data, v: 1 }); t.dirty.add(path);
    rpgBroadcast(t, [{ path, data, v: 1 }]);
  }
}

const RPG_OPS = {
  // rolagem pedida pela mesa (mesmo motor, rolado aqui)
  async rpgRoll(conn, d) { await rpgTable(conn, d.channelId); return rollFor(conn, d); },
  async rpgSub(conn, d) {
    const t = await rpgTable(conn, d.channelId);
    t.subs.add(conn); (conn.rpg ||= new Set()).add(t.cid);
    const vaga = assentosAuto(t); if (vaga) rpgBroadcast(t, [vaga]);
    rpgPrune(t, 'rolls', 150); rpgPrune(t, 'secretRolls', 80);
    const docs = [];
    for (const [path, x] of t.docs) if (rpgCanRead(t, conn, path, x.data)) docs.push({ path, data: dadoParaQuem(t, conn, path, x.data), v: x.v });
    return { docs, now: now(), master: rpgMaster(t, conn) };
  },
  async rpgUnsub(conn, d) {
    const t = rpgTables.get(Number(d.channelId));
    if (t) {
      t.subs.delete(conn); conn.rpg?.delete(t.cid);
      if (![...t.subs].some((c) => c.uid === conn.uid)) { const vaga = assentosAuto(t, conn.uid); if (vaga) rpgBroadcast(t, [vaga]); }
    }
    return {};
  },
  async rpgWrite(conn, d) {
    rate(conn, 'rpg', 120, 1000);
    const t = await rpgTable(conn, d.channelId);
    const writes = Array.isArray(d.writes) ? d.writes.slice(0, 500) : [];
    if (!rpgMaster(t, conn) && ehEspectador(permsSync({ id: t.gid, owner_id: t.ownerId }, conn.uid)) && writes.some((w) => !String(w.path || '').startsWith('live/'))) fail('Espectador só assiste: não mexe na mesa.');
    const changes = []; const live = [];
    for (const w of writes) {
      const path = w.path;
      if (!validPath(path)) fail('Caminho inválido.');
      // Bastidores: quem não entra é recusado antes de qualquer resposta (nem "não existe", nem conflito de versão)
      if (path.startsWith('mestre/') && !rpgBastidor(t, conn)) fail('Sem permissão para alterar isso na mesa.');
      if (isImagePath(path)) {
        const row = await q('SELECT v FROM rpg_docs WHERE channel_id = ? AND path = ?').get(t.cid, path);
        rpgCheck(t, conn, path, row ? {} : null, w.data);
        if (w.kind === 'delete') { await q('DELETE FROM rpg_docs WHERE channel_id = ? AND path = ?').run(t.cid, path); continue; }
        const json = JSON.stringify(resolveTs(w.data || {}));
        if (json.length > RPG_MAX_DOC) fail('Imagem grande demais.');
        await q('INSERT INTO rpg_docs (channel_id, path, parent, data, v, updated) VALUES (?, ?, ?, ?, 1, ?) ON CONFLICT(channel_id, path) DO UPDATE SET data = excluded.data, v = rpg_docs.v + 1, updated = excluded.updated').run(t.cid, path, parentOf(path), json, now());
        continue;
      }
      if (path.startsWith('live/')) {
        rpgCheck(t, conn, path, null, w.data);
        live.push({ path, data: w.kind === 'delete' ? null : resolveTs(w.data || {}), v: 0 });
        continue;
      }
      const cur = t.docs.get(path);
      // conflito de versão só devolve o que a pessoa poderia ler (antes devolvia qualquer documento escondido)
      if (w.ifV != null && (cur ? cur.v : 0) !== w.ifV) {
        const le = !!cur && rpgCanRead(t, conn, path, cur.data);
        return { conflict: true, path, data: le ? dadoParaQuem(t, conn, path, cur.data) : null, v: le ? cur.v : 0 };
      }
      let data;
      if (w.kind === 'delete') data = null;
      else if (w.kind === 'update') { if (!cur) fail('Documento não existe.'); data = applyUpdate(cur.data, w.data || {}); }
      else if (w.kind === 'merge') data = deepMerge(cur ? cur.data : {}, w.data || {});
      else data = resolveTs(w.data || {});
      rpgCheck(t, conn, path, cur ? cur.data : null, data);
      if (data && JSON.stringify(data).length > RPG_MAX_DOC) fail('Dados grandes demais.');
      if (!cur && data && t.docs.size > 20000) fail('A mesa está cheia.');
      const v = (cur ? cur.v : 0) + 1;
      if (path.startsWith('tokens/') || path.startsWith('state/')) t.visV = (t.visV || 0) + 1; // L39: a cena de luz do jogador muda
      if (data) t.docs.set(path, { data, v }); else t.docs.delete(path);
      t.dirty.add(path);
      changes.push({ path, data, v, antes: cur ? cur.data : null });
    }
    if (changes.some((c) => c.path === 'state/mesa')) { const p = podarAssentos(t); if (p) changes.push(p); }
    if (changes.some((c) => c.path === 'state/mesa' || c.path === 'state/assentos')) { const p = assentosAuto(t); if (p) changes.push(p); }
    const all = [...changes, ...live];
    if (all.length) rpgBroadcast(t, all, conn, d.tag);
    // personagem novo (ou com nome novo): o canal privado do dono nasce ou troca de nome
    for (const c of changes) {
      if (!c.data || c.data.modelo || !/^sheets\/[\w-]+$/.test(c.path) || !c.data.owner) continue; // NPC da biblioteca não é personagem de ninguém
      const nm = String(c.data.f?.['NOME DO PERSONAGEM'] || '').trim(), k = t.gid + ':' + c.path;
      if (!nm || privSeen.get(k) === nm) continue;
      privSeen.set(k, nm);
      SQL.guild.get(t.gid).then((g) => ensurePrivado(g, Number(c.data.owner))).catch((e) => console.error('canal privado', e.message));
    }
    return { ok: true, v: changes.map((c) => c.v) };
  },
  async rpgGet(conn, d) {
    const t = await rpgTable(conn, d.channelId);
    const path = String(d.path || '');
    if (isImagePath(path)) {
      const row = await q('SELECT data, v FROM rpg_docs WHERE channel_id = ? AND path = ?').get(t.cid, path);
      return row ? { data: JSON.parse(row.data), v: row.v } : { data: null, v: 0 };
    }
    const x = t.docs.get(path);
    return x && rpgCanRead(t, conn, path, x.data) ? { data: dadoParaQuem(t, conn, path, x.data), v: x.v } : { data: null, v: 0 };
  },
  async rpgList(conn, d) {
    const t = await rpgTable(conn, d.channelId);
    const parent = String(d.parent || '');
    if (!isImagePath(parent + '/')) fail('Só para imagens.');
    const rows = await q('SELECT path, data, v FROM rpg_docs WHERE channel_id = ? AND parent = ?').all(t.cid, parent);
    return rows.map((r) => ({ path: r.path, data: JSON.parse(r.data), v: r.v }));
  },
};

// ------------------------------------------------------------------ chat de RPG (Fase 9)
const activities = new Map(); // userId -> "na mesa como Lexus"
const SETTINGS_DEFAULT = { fileMaxMB: 2, totalMaxMB: 100, playerWhispers: true, mesaChat: null, mestreEditaFichas: true, soundLimit: 10, soundWho: 'all', musicWho: 'all' };

// ------------------------------------------------------------------ música da chamada (sem bot; o servidor guarda só link, título e quem pediu)
// Cada pessoa toca o player oficial do YouTube no próprio app. O servidor só diz "toque este vídeo a partir do segundo X".
const MUSICA = new Map(); // channelId -> { fila: [{ id, title, by }], atual, tocando, pos (s), at (ms do servidor) }
const MUSICA_FILA_MAX = 50, MUSICA_RECENTES_MAX = 30, MUSICA_FAV_MAX = 100;
function ytId(s) {
  s = String(s || '').trim();
  const m = s.match(/(?:youtu\.be\/|[?&]v=|\/embed\/|\/shorts\/|\/live\/)([\w-]{11})(?![\w-])/) || s.match(/^([\w-]{11})$/);
  return m ? m[1] : null;
}
// confere no serviço público de incorporação do YouTube (grátis, sem chave): título e se o vídeo pode tocar fora do YouTube
async function ytTitulo(id) {
  if (process.env.CALLAPP_YT_FAKE) { // só nos testes automáticos (sem internet)
    if (id.startsWith('BLOQUEADO')) fail('O dono deste vídeo não deixa ele tocar fora do YouTube. Escolha outro.');
    return 'Vídeo ' + id;
  }
  const r = await fetch('https://www.youtube.com/oembed?format=json&url=' + encodeURIComponent('https://www.youtube.com/watch?v=' + id), { signal: AbortSignal.timeout(6000) }).catch(() => null);
  if (!r) fail('Não consegui falar com o YouTube agora. Tente de novo daqui a pouco.');
  if (r.status === 401 || r.status === 403) fail('O dono deste vídeo não deixa ele tocar fora do YouTube. Escolha outro.');
  if (r.status === 404) fail('Não achei esse vídeo (foi apagado ou está privado).');
  if (!r.ok) fail('O YouTube não respondeu direito. Tente de novo.');
  const j = await r.json().catch(() => null);
  return String(j?.title || 'Vídeo do YouTube').replace(/\s+/g, ' ').trim().slice(0, 120);
}
const musicaPos = (m) => (m.tocando ? m.pos + (now() - m.at) / 1000 : m.pos);
const musicaPayload = (cid) => {
  const m = MUSICA.get(cid);
  return { channelId: cid, agora: now(), fila: m ? m.fila : [], atual: m ? m.atual : null, tocando: !!(m && m.tocando), pos: m ? m.pos : 0, at: m ? m.at : 0 };
};
function musicaEnviar(cid, ev = 'musica', d = musicaPayload(cid)) { for (const [uid, x] of voice) if (x.channelId === cid) toUser(uid, ev, d); }
function musicaAvancar(m) { m.atual = m.fila.shift() || null; m.tocando = !!m.atual; m.pos = 0; m.at = now(); }
async function musicaQuem(conn, controle) { // quem está numa chamada e pode mexer na música
  const v = voice.get(conn.uid);
  if (!v || v.conn !== conn) fail('Entre numa chamada para usar a música.');
  const g = await SQL.guild.get(v.guildId);
  if (controle) {
    const perm = await perms(g, conn.uid);
    if (conn.guest || ehEspectador(perm)) fail('Quem só assiste não pode mexer na música.');
    await semCastigo(g.id, conn.uid);
    if (settingsOf(g).musicWho === 'mestres' && g.owner_id !== conn.uid && !(perm & (P.RPG_MASTER | P.CO_MASTER | P.MANAGE_GUILD))) fail('Nesta campanha só o mestre mexe na música da chamada.');
  }
  return { v, g };
}

// ------------------------------------------------------------------ soundboard (sons da chamada)
const SOUND_MAX_MS = 5000, SOUND_TOTAL_MAX = 150, SOUND_MAX_BYTES = 320000;
// sons prontos: o próprio app gera em código (renderer/sons.js); aqui só vale a lista de nomes
const SONS_PRONTOS = ['b:sino', 'b:passos', 'b:trovao', 'b:porta', 'b:moedas', 'b:fanfarra'];
const soundsDe = (gid) => q('SELECT id, name, dur_ms, by_id FROM sounds WHERE guild_id = ? ORDER BY name').all(gid);
// lê o cabeçalho de um WAV (data:audio/wav;base64,...) e devolve a duração em ms; recusa o que não for WAV ou for grande demais
function wavDuracaoMs(data) {
  const m = /^data:audio\/(?:x-)?wav;base64,([A-Za-z0-9+/=]+)$/.exec(String(data || ''));
  if (!m) fail('O som precisa ser um áudio (mp3, wav ou ogg); o app converte antes de enviar.');
  const b = Buffer.from(m[1], 'base64');
  if (b.length > SOUND_MAX_BYTES) fail('Esse som é pesado demais. Use um som de até 5 segundos.');
  if (b.length < 44 || b.toString('ascii', 0, 4) !== 'RIFF' || b.toString('ascii', 8, 12) !== 'WAVE') fail('O arquivo de som não é válido.');
  let pos = 12, byteRate = 0, bytes = -1;
  while (pos + 8 <= b.length) {
    const id = b.toString('ascii', pos, pos + 4), size = b.readUInt32LE(pos + 4);
    if (id === 'fmt ' && pos + 20 <= b.length) { if (b.readUInt16LE(pos + 8) !== 1) fail('O arquivo de som não é válido.'); byteRate = b.readUInt32LE(pos + 16); }
    if (id === 'data') { bytes = Math.min(size, b.length - pos - 8); break; }
    pos += 8 + size + (size % 2);
  }
  if (!byteRate || bytes <= 0) fail('O arquivo de som não é válido.');
  return Math.round((bytes / byteRate) * 1000);
}
function settingsOf(g) { try { return { ...SETTINGS_DEFAULT, ...JSON.parse(g.settings || '{}') }; } catch { return { ...SETTINGS_DEFAULT }; } }
function cleanSettings(s) {
  const o = {};
  if (s.fileMaxMB != null) o.fileMaxMB = Math.max(1, Math.min(8, Math.round(+s.fileMaxMB || 2)));
  if (s.totalMaxMB != null) o.totalMaxMB = Math.max(10, Math.min(1000, Math.round(+s.totalMaxMB || 100)));
  if (s.playerWhispers != null) o.playerWhispers = !!s.playerWhispers;
  if (s.mestreEditaFichas != null) o.mestreEditaFichas = !!s.mestreEditaFichas; // "Mestre pode editar fichas" (padrão: ligada)
  if (s.soundLimit != null) o.soundLimit = Math.max(1, Math.min(30, Math.round(+s.soundLimit || 10))); // sons por pessoa (padrão 10)
  if (s.soundWho != null) o.soundWho = s.soundWho === 'mestres' ? 'mestres' : 'all'; // quem toca na chamada (padrão: todos)
  if (s.musicWho != null) o.musicWho = s.musicWho === 'mestres' ? 'mestres' : 'all'; // quem põe, pausa e pula música (padrão: todos)
  if (s.mesaChat !== undefined) o.mesaChat = s.mesaChat == null ? null : Number(s.mesaChat) || null;
  if (s.welcome !== undefined) o.welcome = String(s.welcome || '').trim().slice(0, 1500) || null; // boas-vindas de quem entra pelo convite
  return o;
}
// mestres: o dono e quem tem um cargo com "Mestre das mesas"
async function mastersOf(g) {
  await guildRoles(g.id);
  return [...(await memberSet(g.id))].filter((u) => permsSync(g, u) & P.RPG_MASTER);
}
const isMaster = async (g, uid) => !!((await perms(g, uid)) & P.RPG_MASTER);
const parseVis = (m) => { try { return m.vis ? JSON.parse(m.vis) : null; } catch { return null; } };
const canSee = (m, uid) => { const v = parseVis(m); return !v || v.includes(uid); };
const GUEST_IP = new Map();
// Webhook do Discord: o mestre cola o link de webhook de um canal do Discord e o app repassa para lá avisos, sessões marcadas e resumos.
// O link é segredo: fica numa coluna própria e nunca vai para o app dos jogadores.
const WH_RE = process.env.WEBHOOK_TESTE ? /^http:\/\/127\.0\.0\.1:\d+\/api\/webhooks\/\d+\/[\w-]+$/ : /^https:\/\/(discord|discordapp)\.com\/api\/webhooks\/\d+\/[\w-]+$/;
const WH_FILA = new Map(); // guildId -> último envio (Discord aceita ~30 por minuto por webhook)
function webhookDe(g) { try { const w = JSON.parse(g.webhook || 'null'); return w && WH_RE.test(w.url) ? w : null; } catch { return null; } }
const textoDiscord = (s) => String(s || '').replace(/@(everyone|here)/g, '@​$1').replace(/<@[!&]?\d+>/g, '').slice(0, 1900);
async function webhookEnviar(g, tipo, conteudo, forcar) {
  const w = webhookDe(g); if (!w || (!forcar && !w[tipo])) return false;
  const espera = (WH_FILA.get(g.id) || 0) + 2100 - now(); WH_FILA.set(g.id, Math.max(now(), (WH_FILA.get(g.id) || 0) + 2100));
  if (espera > 0) await new Promise((r) => setTimeout(r, Math.min(espera, 60000)));
  try {
    const r = await fetch(w.url, { method: 'POST', headers: { 'content-type': 'application/json' }, signal: AbortSignal.timeout(8000),
      body: JSON.stringify({ username: ('OtterQuest · ' + g.name).slice(0, 80), content: textoDiscord(conteudo), allowed_mentions: { parse: [] } }) });
    if (!r.ok) LOG('webhook', g.id, r.status);
    return r.ok;
  } catch (e) { LOG('webhook erro', g.id, e.message); return false; }
}
const LENTOS = [0, 5, 10, 30, 60, 300, 900], LENTO = new Map(); // modo lento: canal:usuário -> última mensagem
// Modo narração (palco): na voz só o mestre e quem ele chamar falam; os outros ouvem e levantam a mão
const NARRA = new Map(); // channelId -> { voz: Set(uid), maos: Set(uid) }
const narraPayload = (cid) => { const n = NARRA.get(cid); return { channelId: cid, on: !!n, voz: n ? [...n.voz] : [], maos: n ? [...n.maos] : [] }; };
const mestreOuCo = async (g, uid) => !!((await perms(g, uid)) & (P.RPG_MASTER | P.CO_MASTER));
async function podeFalar(g, cid, uid) { const n = NARRA.get(cid); return !n || n.voz.has(uid) || (await mestreOuCo(g, uid)); }
// aplica as travas de voz (espectador, narração) no estado que a pessoa mandou
async function travarVoz(g, cid, uid, state) {
  if (ehEspectador(await perms(g, uid))) Object.assign(state, { muted: true, espectador: true, streams: { mic: state.streams.mic, screen: null, camera: null } });
  else if (!(await podeFalar(g, cid, uid))) Object.assign(state, { muted: true, narra: true });
  return state;
}
async function narraAnunciar(g, cid) {
  await toGuild(g.id, 'narracao', { guildId: g.id, ...narraPayload(cid) });
  for (const [uid, v] of voice) if (v.channelId === cid) {
    const antes = JSON.stringify(v.state); delete v.state.narra; await travarVoz(g, cid, uid, v.state);
    if (JSON.stringify(v.state) !== antes) await toGuild(g.id, 'voice', { userId: uid, guildId: g.id, channelId: cid, state: v.state });
  }
}
// Transmissão de tela na mesa (só vale com o TABULEIRO LIGADO): só UMA pessoa por vez. O mestre começa direto;
// o jogador pede, e só pode transmitir depois que o mestre aceitar. Vale aqui no servidor: mexer nos dados não adianta.
const TRANSM = new Map(); // channelId -> { uid, ativo, desde, pedidos: Map(uid -> quando pediu) }
const TRANSM_PREPARO = 90000; // aceitou mas não começou: a vaga da transmissão volta a ficar livre
async function tabuleiroLigado(cid) {
  const t = rpgTables.get(cid);
  if (t && t.docs.size) return !!t.docs.get('state/mesa')?.data?.on;
  try { const r = await q("SELECT data FROM rpg_docs WHERE channel_id = ? AND path = 'state/mesa'").get(cid); return !!(r && JSON.parse(r.data).on); } catch { return false; }
}
function transmDe(cid) {
  let x = TRANSM.get(cid);
  if (!x) { x = { uid: null, ativo: false, desde: 0, pedidos: new Map() }; TRANSM.set(cid, x); }
  if (x.uid != null && !x.ativo && Date.now() - x.desde > TRANSM_PREPARO) x.uid = null;
  return x;
}
const transmPayload = (cid, mestre) => { const x = transmDe(cid); return { channelId: cid, uid: x.uid, ativo: x.ativo, pedidos: mestre ? [...x.pedidos.keys()] : [] }; };
async function transmAnunciar(g, cid) {
  for (const [uid, v] of voice) if (v.channelId === cid) toUser(uid, 'transmissao', transmPayload(cid, await mestreOuCo(g, uid)));
}
// aplica a regra no estado que a pessoa mandou; devolve true se mudou quem transmite
async function travarTransm(g, cid, uid, state) {
  if (!(await tabuleiroLigado(cid))) { const tinha = TRANSM.delete(cid); return tinha; }
  const t = transmDe(cid), antes = t.uid + ':' + t.ativo;
  if (state.streams.screen) {
    if (t.uid === uid) t.ativo = true;
    else if (t.uid == null && (await mestreOuCo(g, uid))) { Object.assign(t, { uid, ativo: true, desde: Date.now() }); t.pedidos.delete(uid); }
    else state.streams.screen = null; // já há outra transmissão, ou o jogador não foi aceito
  } else if (t.uid === uid && t.ativo) { t.uid = null; t.ativo = false; }
  return antes !== t.uid + ':' + t.ativo;
}
async function transmSaiu(uid, v) {
  const t = TRANSM.get(v.channelId); if (!t) return;
  const tinha = t.pedidos.delete(uid) || t.uid === uid;
  if (t.uid === uid) { t.uid = null; t.ativo = false; }
  if (![...voice.values()].some((x) => x.channelId === v.channelId)) { TRANSM.delete(v.channelId); return; }
  if (tinha) await transmAnunciar(await SQL.guild.get(v.guildId), v.channelId);
}
const FORUM_TAGS = ['Sessão','NPC', 'Lugar', 'Item', 'Regra da casa', 'Lore'];
const MESA_AVISO = new Map(); // "mesa:<id>" -> quando avisou (aviso "o mestre abriu a mesa")
// mensagens diretas (fora das campanhas) usam a tabela de sussurros com guild_id 0 e este "servidor" de mentira
const DMG = Object.freeze({ id: 0, dm: true });
async function toVisible(gid, vis, ev, d) {
  if (gid === 0) { for (const u of vis || []) toUser(u, ev, d); return; }
  // mensagem de canal privado: só quem vê o canal recebe
  if (!vis && d && d.channel_id && !d.whisper_id) vis = await channelAudience(d.channel_id);
  if (!vis) return toGuild(gid, ev, d);
  const ms = await memberSet(gid);
  for (const u of vis) if (ms.has(u)) toUser(u, ev, d);
}
function msgOut(m, gid) {
  let meta = null; try { meta = m.meta ? JSON.parse(m.meta) : null; } catch {}
  return { id: m.id, channel_id: m.channel_id, whisper_id: m.whisper_id || null, user_id: m.user_id, content: m.content, ts: m.ts, edited: m.edited,
    reply_to: m.reply_to || null, meta, pinned: m.pinned ? 1 : null, reactions: m.reactions || {}, ...(gid ? { guild_id: gid } : {}),
    ...(m.thread_of ? { thread_of: m.thread_of } : {}), ...(m.thread ? { thread: m.thread } : {}) };
}
// ------------------------------------------------------------------ enquetes
// poll = { q, opts[2..10], multi (várias respostas), hidden (resultado só quando encerrar), ends (ms ou null) }
function cleanPoll(p) {
  const qq = String(p?.q ?? '').replace(/[<>]/g, '').trim().slice(0, 300);
  if (!qq) fail('Escreva a pergunta da enquete.');
  const opts = (Array.isArray(p.opts) ? p.opts : []).map((o) => String(o ?? '').replace(/[<>]/g, '').trim().slice(0, 100)).filter(Boolean);
  if (new Set(opts.map((o) => o.toLowerCase())).size !== opts.length) fail('Há opções repetidas.');
  if (opts.length < 2 || opts.length > 8) fail('A enquete precisa de 2 a 8 opções.');
  const h = Number(p.hours) || 0;
  if (h < 0 || h > 24 * 14) fail('A enquete dura no máximo 14 dias.');
  return { q: qq, opts, multi: !!p.multi, hidden: !!p.hidden, anon: !!p.anon, ends: h ? now() + Math.round(h * 3600000) : null };
}
const pollEnded = (poll) => !!poll.ends && now() >= poll.ends;
async function pollMsg(conn, id) {
  const m = await SQL.message.get(Number(id));
  if (!m || !canSee(m, conn.uid)) fail('Enquete não encontrada.');
  const g = await guildOfMessage(conn, m);
  let meta = null; try { meta = JSON.parse(m.meta || 'null'); } catch {}
  if (!meta?.poll) fail('Essa mensagem não é uma enquete.');
  return { m, g, poll: meta.poll };
}
// o que cada pessoa vê: o próprio voto sempre; contagem e quem votou só quando o resultado está aberto
async function pollView(m, uid) {
  const poll = JSON.parse(m.meta).poll;
  const rows = await q('SELECT user_id, opt FROM poll_votes WHERE message_id = ?').all(m.id);
  const ended = pollEnded(poll), visible = !poll.hidden || ended;
  const voters = new Set(rows.map((r) => r.user_id));
  const out = { id: m.id, q: poll.q, opts: poll.opts, multi: poll.multi, hidden: poll.hidden, anon: !!poll.anon, ends: poll.ends, ended, visible,
    total: voters.size, mine: rows.filter((r) => r.user_id === uid).map((r) => r.opt), counts: null, who: null };
  if (visible) {
    out.counts = poll.opts.map((_, i) => rows.filter((r) => r.opt === i).length);
    // voto anônimo: os nomes nunca saem do servidor (nem para o mestre)
    if (!poll.anon) out.who = poll.opts.map((_, i) => rows.filter((r) => r.opt === i).map((r) => r.user_id));
  }
  return out;
}
async function withReactions(rows) {
  if (!rows.length) return [];
  const map = new Map();
  for (let i = 0; i < rows.length; i += 200) {
    const ids = rows.slice(i, i + 200).map((m) => m.id);
    for (const r of await SQL.reactionsOf(ids).all(...ids)) {
      const o = map.get(r.message_id) || {}; (o[r.emoji] ||= []).push(r.user_id); map.set(r.message_id, o);
    }
  }
  // tópicos: quantas respostas e a hora da última, para a mensagem que abriu o tópico
  const th = new Map();
  for (let i = 0; i < rows.length; i += 200) {
    const ids = rows.slice(i, i + 200).map((m) => m.id);
    for (const r of await q(`SELECT thread_of, COUNT(*) AS n, MAX(ts) AS last FROM messages WHERE thread_of IN (${ids.map(() => '?').join(',')}) GROUP BY thread_of`).all(...ids)) th.set(r.thread_of, { n: r.n, last: r.last });
  }
  return rows.map((m) => msgOut({ ...m, reactions: map.get(m.id) || {}, thread: th.get(m.id) || null }));
}
async function needWhisper(conn, id) {
  const w = await q('SELECT * FROM whispers WHERE id = ?').get(Number(id));
  if (w && w.priv_owner != null) { // canal privado: só o dono e o mestre
    const g = await SQL.guild.get(w.guild_id);
    if (!g || !(await isMember(g.id, conn.uid)) || !(await privAllowed(g, w, conn.uid))) fail('Sussurro não encontrado.');
    return w;
  }
  if (!w || !JSON.parse(w.users).includes(conn.uid) || (w.guild_id !== 0 && !(await isMember(w.guild_id, conn.uid)))) fail('Sussurro não encontrado.');
  return w;
}
async function guildOfMessage(conn, m) {
  // Bastidores: para quem não é mestre, a mensagem simplesmente não existe (mesma resposta de um número inventado)
  if (!m.whisper_id) { const pc = await chanPriv(m.channel_id); if (pc?.bastidores) { const g = await SQL.guild.get(pc.guild_id); await guildRoles(g.id); if (!canSeeChannelSync(g, pc, conn.uid)) fail('Mensagem não encontrada.'); } }
  if (m.whisper_id) { const w = await needWhisper(conn, m.whisper_id); return w.guild_id === 0 ? DMG : SQL.guild.get(w.guild_id); }
  return (await needChannel(conn, m.channel_id)).g;
}
// fichas de todas as mesas da campanha: { cid, id, owner, name, hidden, token }
const semAcento = (s) => String(s || '').normalize('NFD').replace(/[̀-ͯ]/g, '').toLowerCase();
async function guildSheets(gid) {
  const out = [];
  const mesas = (await SQL.channelsOf.all(gid)).filter((c) => c.type === 'rpg');
  for (const c of mesas) {
    let docs;
    const t = rpgTables.get(c.id);
    if (t) { await t.ready; docs = [...t.docs.entries()].map(([path, x]) => ({ path, data: x.data })); }
    else docs = (await q("SELECT path, data FROM rpg_docs WHERE channel_id = ? AND (path LIKE 'sheets/%' OR path LIKE 'tokens/%')").all(c.id)).map((r) => { try { return { path: r.path, data: JSON.parse(r.data) }; } catch { return null; } }).filter(Boolean);
    const tokens = docs.filter((x) => x.path.startsWith('tokens/') && x.path.split('/').length === 2);
    for (const x of docs) {
      const [col, id, more] = x.path.split('/');
      if (col !== 'sheets' || more) continue;
      const name = String(x.data?.f?.['NOME DO PERSONAGEM'] || '').trim();
      if (!name) continue;
      const tok = tokens.find((k) => k.data?.sheetId === id);
      out.push({ cid: c.id, id, owner: Number(x.data.owner), name, hidden: !!x.data.hidden, imageId: tok?.data?.imageId || null, color: tok?.data?.color || null });
    }
  }
  return out;
}
// quem fala: "personagem" (uma ficha minha) ou NPC (só o mestre)
async function checkSpeaker(conn, g, as) {
  const name = str(as.name, 1, 60, 'O nome de quem fala');
  if (as.npc) {
    if (!(await isMaster(g, conn.uid))) fail('Só o mestre fala como NPC.');
    return { npc: true, name, imageId: typeof as.imageId === 'string' ? as.imageId.slice(0, 40) : null, cid: Number(as.cid) || null };
  }
  const sh = (await guildSheets(g.id)).find((s) => s.owner === conn.uid && s.name === name);
  if (!sh) fail('Esse personagem não é seu.');
  return { name: sh.name, imageId: sh.imageId, cid: sh.cid, sheetId: sh.id, color: sh.color };
}
// menções: @usuario, @apelido, @todos, @Mestre, @Jogadores e @Personagem (quem joga com ele)
async function findMentions(g, text) {
  const words = [...String(text).matchAll(/@([\p{L}\p{N}_.]{2,32})/gu)].map((m) => semAcento(m[1]));
  if (!words.length) return [];
  const ms = [...(await memberSet(g.id))];
  const members = await SQL.membersOf.all(g.id);
  const masters = new Set(await mastersOf(g));
  const out = new Set();
  let sheets = null;
  for (const w of words) {
    if (w === 'todos' || w === 'everyone') { ms.forEach((u) => out.add(u)); continue; }
    if (w === 'mestre' || w === 'mestres') { masters.forEach((u) => out.add(u)); continue; }
    if (w === 'jogadores' || w === 'jogador') { ms.filter((u) => !masters.has(u)).forEach((u) => out.add(u)); continue; }
    const m = members.find((u) => semAcento(u.username) === w || semAcento(u.nick).replace(/\s+/g, '') === w || semAcento(u.display).replace(/\s+/g, '') === w);
    if (m) { out.add(m.id); continue; }
    sheets ||= await guildSheets(g.id);
    for (const s of sheets) {
      if (s.hidden) continue;
      const n = semAcento(s.name);
      if (n.replace(/\s+/g, '') === w || n.split(/\s+/)[0] === w) out.add(s.owner);
    }
  }
  return [...out].filter((u) => ms.includes(u));
}
// presença: invisível aparece como desconectado para os outros
const visibleOnline = (uid, status) => isOnline(uid) && status !== 'invisible';
// status com texto: vale até custom_until (ou para sempre)
const customOf = (u) => (u?.custom_status && (!u.custom_until || u.custom_until > now()) ? u.custom_status : null);
async function announcePresence(uid) {
  const u = await q('SELECT status, custom_status, custom_until FROM users WHERE id = ?').get(uid);
  const status = u?.status || 'online';
  const d = { userId: uid, online: visibleOnline(uid, status), status: status === 'invisible' ? 'offline' : status, activity: activities.get(uid) || null, custom: customOf(u) };
  for (const g of await SQL.guildsOf.all(uid)) await toGuild(g.id, 'presence', d);
  toUser(uid, 'presence', { ...d, online: isOnline(uid), status, self: true });
}

// envios em pedaços (importar/restaurar .zip)
const UPLOADS = new Map(); // id -> { uid, size, parts, got, created }
const UPLOAD_MAX = 200 * 1024 * 1024;
function takeUpload(conn, id) {
  const u = UPLOADS.get(String(id || ''));
  if (!u || u.uid !== conn.uid) fail('Envio não encontrado. Comece de novo.');
  UPLOADS.delete(String(id));
  if (u.got !== u.size) fail('O arquivo não chegou inteiro. Tente de novo.');
  return Buffer.concat(u.parts);
}
function readZip(buf) { try { return BK.fromZip(buf); } catch (e) { fail(e.message); } }
async function backupOf(gid, id) {
  const r = await q('SELECT id FROM backups WHERE id = ? AND guild_id = ?').get(Number(id), gid);
  if (!r) fail('Backup não encontrado.');
  return r.id;
}

// ------------------------------------------------------------------ caderno do jogador (Bloco 16)
// Cada jogador tem páginas em cada campanha. Quem vê cada página é UMA regra só (nbVe), usada em toda resposta e todo aviso:
//   'eu'     -> só o dono (nem o mestre, nem ninguém: o servidor não manda)
//   'mestre' -> o dono e quem é mestre
//   'grupo'  -> todos os membros da campanha
const NB_KINDS = ['anot', 'teoria', 'livre'];
const NB_VIS = ['eu', 'mestre', 'grupo'];
const NB_ESTADOS = ['aberta', 'confirmada', 'errada'];
const NB_BODY_MAX = 450000; // texto + imagens (as imagens ficam dentro da página, no banco)
const NB_MAX_PAGINAS = 200;
const nbVe = (row, uid, ehMestre) => row.owner_id === uid || (row.vis === 'grupo') || (row.vis === 'mestre' && !!ehMestre);
const nbPlain = (html) => String(html || '').replace(/<img[^>]*>/gi, ' ').replace(/<[^>]+>/g, ' ').replace(/&nbsp;/g, ' ').replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&amp;/g, '&').replace(/\s+/g, ' ').trim();
const nbMetaTags = (r) => { try { return JSON.parse(r.tags || '[]'); } catch { return []; } };
const nbMeta = (r) => ({ id: r.id, guildId: r.guild_id, owner: r.owner_id, kind: r.kind, title: r.title, vis: r.vis, state: r.state, pinned: !!r.pinned, tags: (() => { try { return JSON.parse(r.tags || '[]'); } catch { return []; } })(), created: r.created, updated: r.updated, from: r.src_name || null, plain: nbPlain(r.body).slice(0, 3000), hasImg: /<img/i.test(r.body || '') });
const nbFull = (r) => ({ ...nbMeta(r), body: r.body || '' });
// quem deve receber aviso de uma página com esta visibilidade
async function nbAudiencia(g, owner, vis) {
  if (vis === 'grupo') return [...(await memberSet(g.id))];
  if (vis === 'mestre') return [...new Set([owner, ...(await mastersOf(g))])];
  return [owner];
}
async function nbAvisar(g, antes, depois) {
  // antes/depois: linha do banco (ou null). Quem passou a ver recebe a página; quem deixou de ver recebe só "removida".
  const ref = depois || antes; if (!ref) return;
  const quemAntes = new Set(antes ? await nbAudiencia(g, antes.owner_id, antes.vis) : []);
  const quemDepois = new Set(depois ? await nbAudiencia(g, depois.owner_id, depois.vis) : []);
  for (const u of quemDepois) toUser(u, 'notebook', { guildId: g.id, page: nbMeta(depois) });
  for (const u of quemAntes) if (!quemDepois.has(u)) toUser(u, 'notebook', { guildId: g.id, removed: ref.id, owner: ref.owner_id });
}
const nbLimpaTags = (v) => [...new Set((Array.isArray(v) ? v : []).map((t) => String(t).toLowerCase().replace(/^#/, '').replace(/[^\p{L}\p{N}_-]/gu, '').slice(0, 30)).filter(Boolean))].slice(0, 20);

// ------------------------------------------------------------------ operações
const OPS = {
  ...RPG_OPS,
  async register(conn, d) {
    rate(conn, 'auth', 5, 60000);
    const username = str(d.username, 3, 20, 'O nome de usuário');
    if (!/^[a-zA-Z0-9_.]+$/.test(username)) fail('O nome de usuário só pode ter letras, números, _ e ponto.');
    const pw = String(d.password || '');
    if (pw.length < 6) fail('A senha precisa ter pelo menos 6 caracteres.');
    if (await SQL.userByName.get(username)) fail('Esse nome de usuário já existe.');
    const display = d.display ? str(d.display, 1, 32, 'O apelido') : username;
    let id;
    try { id = (await SQL.insertUser.run(username, display, pick(), hashPassword(pw), now())).lastInsertRowid; }
    catch (e) { if (/UNIQUE/i.test(e.message)) fail('Esse nome de usuário já existe.'); throw e; }
    return { token: await newSession(id) };
  },
  // espectador sem conta: com um convite de espectador, entra só com um nome (conta de convidado, sem senha)
  async guestJoin(conn, d) {
    rate(conn, 'auth', 5, 60000);
    const k = 'g:' + conn.ip, t = GUEST_IP.get(k) || []; const recentes = t.filter((x) => now() - x < 3600000);
    if (recentes.length >= 10) fail('Muitas entradas de convidado daqui. Tente mais tarde.');
    const code = String(d.code || '').trim().replace(/^.*\//, '').toUpperCase();
    const inv = await SQL.invite.get(code);
    if (!inv || !inv.espectador) fail('Esse código não é um convite de espectador. Peça ao mestre o link "só para assistir".');
    if (inv.expires && inv.expires < now()) fail('Esse convite venceu. Peça um novo ao mestre.');
    if (inv.max_uses && (inv.uses || 0) >= inv.max_uses) fail('Esse convite já foi usado o máximo de vezes. Peça um novo ao mestre.');
    const display = str(d.display, 2, 32, 'O seu nome');
    recentes.push(now()); GUEST_IP.set(k, recentes);
    let id;
    for (let i = 0; i < 5 && !id; i++) {
      const username = 'convidado_' + crypto.randomBytes(3).toString('hex');
      try { id = (await SQL.insertUser.run(username, display, pick(), hashPassword(crypto.randomBytes(24).toString('hex')), now())).lastInsertRowid; }
      catch (e) { if (!/UNIQUE/i.test(e.message)) throw e; }
    }
    await q('UPDATE users SET guest = 1 WHERE id = ?').run(id);
    return { token: await newSession(id), code };
  },
  async login(conn, d) {
    rate(conn, 'auth', 8, 60000);
    const name = String(d.username || '').trim().slice(0, 40);
    loginBlocked(name, conn.ip);
    const u = await SQL.userByName.get(name);
    if (!u || !checkPassword(String(d.password || ''), u.pass)) { loginFailed(name, conn.ip); fail('Usuário ou senha incorretos.'); }
    if (u.totp_on) {
      // senha certa; falta o código do app autenticador (ou um código de recuperação)
      if (!d.code) return { need2fa: true };
      if (!(await segundaEtapaOk(u, d.code))) { loginFailed(name, conn.ip); fail('Código incorreto. Use o código de 6 números que está no app agora (ou um código de recuperação).'); }
    }
    LOGIN_FAILS.delete('u:' + name.toLowerCase());
    return { token: await newSession(u.id) };
  },
  async auth(conn, d) {
    if (conn.uid) fail('Já autenticado.');
    const tok = String(d.token || '');
    const s = await q('SELECT user_id, created, last_used FROM sessions WHERE token = ?').get(tok);
    if (!s) fail('Sessão expirada. Entre de novo.');
    // a sessão vale SESSION_DAYS dias desde o último uso (quem usa sempre não precisa entrar de novo)
    if (now() - (s.last_used || s.created) > SESSION_DAYS * DAY) { await SQL.deleteSession.run(tok); fail('Sessão expirada. Entre de novo.'); }
    if (now() - (s.last_used || 0) > 3600000) await q('UPDATE sessions SET last_used = ? WHERE token = ?').run(now(), tok);
    if (conn.ws.readyState !== 1) return {};
    conn.uid = s.user_id; conn.token = d.token;
    conn.guest = !!(await q('SELECT guest FROM users WHERE id = ?').get(s.user_id))?.guest;
    const firstConn = !isOnline(conn.uid);
    if (!userConns.has(conn.uid)) userConns.set(conn.uid, new Set());
    userConns.get(conn.uid).add(conn);
    const guilds = await SQL.guildsOf.all(conn.uid);
    if (firstConn) await announcePresence(conn.uid);
    LOG('auth', conn.uid);
    const st = (await q('SELECT status FROM users WHERE id = ?').get(conn.uid))?.status || 'online';
    const priv = await q('SELECT email, discord_id, totp_on, custom_status, custom_until FROM users WHERE id = ?').get(conn.uid);
    return { me: { ...(await SQL.userById.get(conn.uid)), status: st, email: priv?.email || '', discord: !!priv?.discord_id, totp: !!priv?.totp_on, custom: customOf(priv), guest: !!conn.guest }, guilds: await Promise.all(guilds.map((g) => guildPayload(g, conn.uid))), ice: iceServers() };
  },
  async logout(conn) { await SQL.deleteSession.run(conn.token); return {}; },
  // "Sair de todos os aparelhos": apaga todas as sessões da conta e desconecta os outros aparelhos na hora
  async logoutAll(conn) {
    await endAllSessions(conn.uid, conn);
    await SQL.deleteSession.run(conn.token);
    return {};
  },
  // ---------- verificação em duas etapas
  async twofaSetup(conn) {
    const u = await q('SELECT username, totp_on FROM users WHERE id = ?').get(conn.uid);
    if (u.totp_on) fail('A verificação em duas etapas já está ligada.');
    const secret = TOTP.novoSegredo();
    await q('UPDATE users SET totp_secret = ? WHERE id = ?').run(secret, conn.uid);
    return { secret: secret.match(/.{1,4}/g).join(' '), uri: `otpauth://totp/OtterQuest:${encodeURIComponent(u.username)}?secret=${secret}&issuer=OtterQuest` };
  },
  async twofaEnable(conn, d) {
    rate(conn, 'auth', 8, 60000);
    const u = await q('SELECT totp_secret, totp_on FROM users WHERE id = ?').get(conn.uid);
    if (u.totp_on) fail('A verificação em duas etapas já está ligada.');
    if (!u.totp_secret) fail('Comece de novo: clique em Ligar.');
    if (!TOTP.confere(u.totp_secret, d.code)) fail('Código incorreto. Confira se a chave foi digitada certa e se o relógio do celular está certo.');
    const { codes, hashes } = TOTP.novosCodigosRec();
    await q('UPDATE users SET totp_on = 1, totp_rec = ? WHERE id = ?').run(JSON.stringify(hashes), conn.uid);
    return { codes };
  },
  async twofaDisable(conn, d) {
    rate(conn, 'auth', 8, 60000);
    const u = await q('SELECT * FROM users WHERE id = ?').get(conn.uid);
    if (!u.totp_on) return {};
    if (!checkPassword(String(d.password || ''), u.pass)) fail('Senha incorreta.');
    if (!(await segundaEtapaOk(u, d.code))) fail('Código incorreto.');
    await q('UPDATE users SET totp_on = NULL, totp_secret = NULL, totp_rec = NULL WHERE id = ?').run(conn.uid);
    return {};
  },
  async changePassword(conn, d) {
    rate(conn, 'auth', 8, 60000);
    const u = await q('SELECT pass FROM users WHERE id = ?').get(conn.uid);
    if (!checkPassword(String(d.old || ''), u.pass)) fail('A senha atual está errada.');
    const pw = String(d.password || '');
    if (pw.length < 6) fail('A senha nova precisa ter pelo menos 6 caracteres.');
    await q('UPDATE users SET pass = ? WHERE id = ?').run(hashPassword(pw), conn.uid);
    await endAllSessions(conn.uid, conn, conn.token); // os outros aparelhos saem; este continua
    return {};
  },
  // e-mail opcional (só a própria pessoa vê; o servidor gratuito não manda e-mail, então serve de contato)
  async setEmail(conn, d) {
    const e = String(d.email ?? '').trim().slice(0, 120);
    if (e && !/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(e)) fail('Esse e-mail não parece certo.');
    await q('UPDATE users SET email = ? WHERE id = ?').run(e || null, conn.uid);
    return { email: e };
  },
  // o mestre gera um link de troca de senha para um jogador da campanha (vale 24 h, uma vez)
  async createResetLink(conn, d) {
    rate(conn, 'reset', 10, 3600000);
    const g = await needGuild(conn, d.guildId);
    await guildRoles(g.id);
    if (!(permsSync(g, conn.uid) & P.MANAGE_GUILD)) fail('Só o mestre (ou quem gerencia o servidor) gera esse link.');
    const uid = Number(d.userId);
    if (uid === conn.uid) fail('Para a sua própria senha use Configurações → Minha conta → Trocar senha.');
    if (!(await isMember(g.id, uid))) fail('Essa pessoa não é desta campanha.');
    if (uid === g.owner_id) fail('Não dá para gerar link para o dono do servidor.');
    // quem é dono de outra campanha com gente dentro só troca a senha pela própria conta
    const owns = await q('SELECT COUNT(*) AS n FROM guilds gg WHERE gg.owner_id = ? AND (SELECT COUNT(*) FROM members m WHERE m.guild_id = gg.id) > 1').get(uid);
    if (owns?.n) fail('Essa pessoa é mestre de outra campanha: ela troca a senha pela própria conta.');
    const code = crypto.randomBytes(18).toString('base64url');
    const exp = now() + DAY;
    await q('DELETE FROM resets WHERE user_id = ?').run(uid);
    await q('INSERT INTO resets (code, user_id, by_id, created, expires) VALUES (?, ?, ?, ?, ?)').run(code, uid, conn.uid, now(), exp);
    await q('INSERT INTO modlog (guild_id, user_id, action, detail, ts) VALUES (?, ?, ?, ?, ?)').run(g.id, conn.uid, 'resetLink', JSON.stringify({ target: uid }), now());
    const u = await SQL.userById.get(uid);
    return { url: `${conn.base}/senha?c=${code}`, expires: exp, username: u.username };
  },
  // login com o Discord: o app abre o navegador; o Discord devolve para este servidor; o app pergunta se terminou
  async discordStart(conn, d) {
    rate(conn, 'discord', 10, 60000);
    if (!DISCORD.id || !DISCORD.secret) fail('O login com o Discord ainda não foi ligado neste servidor (falta DISCORD_CLIENT_ID e DISCORD_CLIENT_SECRET no Render).');
    const link = d.mode === 'link';
    if (link && !conn.uid) fail('Entre na sua conta primeiro.');
    const state = crypto.randomBytes(18).toString('base64url');
    DISCORD_PENDING.set(state, { mode: link ? 'link' : 'login', uid: link ? conn.uid : null, created: now(), base: conn.base, result: null });
    const p = new URLSearchParams({ client_id: DISCORD.id, response_type: 'code', redirect_uri: discordRedirect(conn.base), scope: 'identify', state, prompt: 'consent' });
    return { url: `${DISCORD.authorize}?${p}`, state };
  },
  async discordPoll(conn, d) {
    const x = DISCORD_PENDING.get(String(d.state || ''));
    if (!x || now() - x.created > 10 * 60000) { DISCORD_PENDING.delete(String(d.state || '')); fail('O pedido de login com o Discord venceu. Tente de novo.'); }
    if (!x.result) return { pending: true };
    DISCORD_PENDING.delete(String(d.state));
    if (x.result.error) fail(x.result.error);
    return x.result;
  },
  async discordUnlink(conn) {
    await q('UPDATE users SET discord_id = NULL WHERE id = ?').run(conn.uid);
    return {};
  },
  async updateProfile(conn, d) {
    const cur = await SQL.userById.get(conn.uid);
    const display = d.display === undefined ? cur.display : str(d.display, 1, 32, 'O apelido');
    await SQL.updateProfile.run(display, d.color === undefined ? cur.color : color(d.color), conn.uid);
    if (d.avatar !== undefined) {
      const a = d.avatar || null;
      if (a && (typeof a !== 'string' || !/^data:image\/(png|jpeg|webp|gif);base64,/.test(a) || a.length > 120000)) fail('A foto precisa ser uma imagem pequena (até ~90 KB).');
      await q('UPDATE users SET avatar = ? WHERE id = ?').run(a, conn.uid);
    }
    const me = await SQL.userById.get(conn.uid);
    for (const g of await SQL.guildsOf.all(conn.uid)) await toGuild(g.id, 'user', me);
    toUser(conn.uid, 'user', me);
    return me;
  },

  async createGuild(conn, d) {
    if (conn.guest) fail('Quem entrou só para assistir não tem conta. Crie uma conta para isso.');
    rate(conn, 'guild', 5, 60000);
    const name = str(d.name, 2, 50, 'O nome do servidor');
    const gid = (await SQL.insertGuild.run(name, conn.uid, color(d.color || pick()), now())).lastInsertRowid;
    await db.batch([
      { sql: 'INSERT INTO members (guild_id, user_id, joined) VALUES (?, ?, ?)', args: [gid, conn.uid, now()] },
      { sql: 'INSERT INTO channels (guild_id, name, type, position, created) VALUES (?, ?, ?, ?, ?)', args: [gid, 'geral', 'text', 1, now()] },
      { sql: 'INSERT INTO channels (guild_id, name, type, position, created) VALUES (?, ?, ?, ?, ?)', args: [gid, 'Geral', 'voice', 2, now()] },
    ], 'write');
    memberCache.delete(gid);
    const g = await guildPayload(await SQL.guild.get(gid), conn.uid);
    toUser(conn.uid, 'guildAdd', g);
    return g;
  },
  // criar grupo: o padrão é "Campanha de RPG" (espaços, mesa, cargos Mestre/Jogador/Espectador; quem cria vira Mestre).
  // modelo 'comum' = servidor comum (só #geral e uma voz). Sem modelo, ou com 'campanha', vem como campanha.
  async createGroup(conn, d) {
    const modelo = d.modelo == null || d.modelo === '' ? 'campanha' : String(d.modelo);
    if (modelo === 'comum') return OPS.createGuild(conn, d);
    if (modelo === 'campanha') return OPS.createCampaign(conn, { ...d, espacos: true });
    fail('Esse modelo de grupo não existe.');
  },
  // campanha: um servidor já com a mesa, a voz e os canais de uma mesa de RPG
  async createCampaign(conn, d) {
    if (conn.guest) fail('Quem entrou só para assistir não tem conta. Crie uma conta para isso.');
    rate(conn, 'guild', 5, 60000);
    const name = str(d.name, 2, 50, 'O nome da campanha');
    const gid = (await SQL.insertGuild.run(name, conn.uid, color(d.color || pick()), now())).lastInsertRowid;
    const ch = (n, type, pos, cat, ann, media, forum) => ({ sql: 'INSERT INTO channels (guild_id, name, type, position, created, category, announce, media, forum) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)', args: [gid, n, type, pos, now(), cat, ann ? 1 : null, media ? 1 : null, forum ? 1 : null] });
    await db.batch([
      { sql: 'INSERT INTO members (guild_id, user_id, joined) VALUES (?, ?, ?)', args: [gid, conn.uid, now()] },
      ch('avisos', 'text', 1, 'Informações', true), ch('regras-da-casa', 'text', 2, 'Informações', true), ch('diário', 'text', 2, 'Informações', false, false, true),
      ch('geral', 'text', 3, 'Conversa', false), ch('em-personagem', 'text', 4, 'Conversa', false), ch('aparências', 'text', 5, 'Conversa', false, true), ch('fora-de-jogo', 'text', 6, 'Conversa', false),
      ch('rolagens', 'text', 7, 'Jogo', false), ch('Mesa', 'rpg', 8, 'Jogo', false), ch('Voz da mesa', 'voice', 9, 'Jogo', false),
      { sql: 'UPDATE guilds SET settings = ? WHERE id = ?', args: [JSON.stringify({ ...SETTINGS_DEFAULT, campanha: true }), gid] },
      // cargo pronto: Co-mestre (escreve nos avisos, fixa, marca sessões; não tem os poderes de mestre da mesa)
      { sql: 'INSERT INTO roles (guild_id, name, color, perms, position, hoist, created) VALUES (?, ?, ?, ?, ?, ?, ?)', args: [gid, 'Co-mestre', '#1abc9c', P.CO_MASTER, 1, 1, now()] },
    ], 'write');
    // cargos prontos Mestre, Jogador e Espectador; quem cria a campanha vira Mestre
    const prontos = await garantirCargosProntos(gid);
    await q('INSERT OR IGNORE INTO member_roles (guild_id, user_id, role_id) VALUES (?, ?, ?)').run(gid, conn.uid, prontos.Mestre);
    roleCache.delete(Number(gid));
    // o app pede o modelo de espaços (Taverna, Sessão, Campanha, Rolagem de dados, Informações); sem pedir, fica como antes
    if (d.espacos) await aplicarModelo(await SQL.guild.get(gid), true);
    await ensureBastidores(await SQL.guild.get(gid)); // Bastidores: só mestre e co-mestre (categoria secreta)
    memberCache.delete(gid);
    const g = await guildPayload(await SQL.guild.get(gid), conn.uid);
    toUser(conn.uid, 'guildAdd', g);
    return g;
  },
  async joinGuild(conn, d) {
    const code = String(d.code || '').trim().replace(/^.*\//, '').toUpperCase();
    const inv = await SQL.invite.get(code);
    if (!inv) fail('Convite inválido.');
    if (await isMember(inv.guild_id, conn.uid)) fail('Você já está nesse servidor.');
    if (await q('SELECT 1 AS x FROM bans WHERE guild_id = ? AND user_id = ?').get(inv.guild_id, conn.uid)) fail('Você foi banido(a) desta campanha. Só o mestre pode desfazer.');
    if (inv.expires && inv.expires < now()) fail('Esse convite venceu. Peça um novo ao mestre.');
    if (inv.max_uses && (inv.uses || 0) >= inv.max_uses) fail('Esse convite já foi usado o máximo de vezes. Peça um novo ao mestre.');
    await q('UPDATE invites SET uses = COALESCE(uses, 0) + 1 WHERE code = ?').run(inv.code);
    await SQL.insertMember.run(inv.guild_id, conn.uid, now());
    (await memberSet(inv.guild_id)).add(conn.uid);
    const u = await SQL.userById.get(conn.uid);
    if (inv.espectador) { await darEspectador(inv.guild_id, conn.uid); await toGuild(inv.guild_id, 'rolesUpdate', { guildId: inv.guild_id, roles: rolesPayload(await guildRoles(inv.guild_id)) }); }
    else if (ehCampanha(await SQL.guild.get(inv.guild_id))) { // convite comum numa campanha: entra como Jogador
      const prontos = await garantirCargosProntos(inv.guild_id);
      await q('INSERT OR IGNORE INTO member_roles (guild_id, user_id, role_id) VALUES (?, ?, ?)').run(inv.guild_id, conn.uid, prontos.Jogador);
      roleCache.delete(Number(inv.guild_id));
      await toGuild(inv.guild_id, 'rolesUpdate', { guildId: inv.guild_id, roles: rolesPayload(await guildRoles(inv.guild_id)) });
    }
    await toGuild(inv.guild_id, 'memberAdd', { guildId: inv.guild_id, member: { ...u, nick: null, roles: [...((await guildRoles(inv.guild_id)).mr.get(conn.uid) || [])], online: true } });
    const g = await guildPayload(await SQL.guild.get(inv.guild_id), conn.uid);
    toUser(conn.uid, 'guildAdd', g);
    await ensurePrivado(await SQL.guild.get(inv.guild_id), conn.uid).catch((e) => console.error('canal privado', e.message)); // entrou na campanha: ganha o canal privado com o mestre
    return g;
  },
  async leaveGuild(conn, d) {
    const g = await needGuild(conn, d.guildId);
    if (g.owner_id === conn.uid) fail('O dono não pode sair. Exclua o servidor.');
    if (voice.get(conn.uid)?.guildId === g.id) await leaveVoice(conn.uid);
    await SQL.deleteMember.run(g.id, conn.uid);
    await dropMemberRoles(g.id, conn.uid);
    (await memberSet(g.id)).delete(conn.uid);
    await toGuild(g.id, 'memberRemove', { guildId: g.id, userId: conn.uid });
    toUser(conn.uid, 'guildRemove', { guildId: g.id });
    return {};
  },
  async kick(conn, d) {
    const g = await needPerm(conn, d.guildId, P.KICK);
    const uid = Number(d.userId);
    if (uid === conn.uid) fail('Você não pode se expulsar.');
    if (!(await isMember(g.id, uid))) fail('Essa pessoa não está no servidor.');
    if (uid === g.owner_id || topPos(g, uid) >= topPos(g, conn.uid)) fail('Você só pode expulsar quem tem cargo abaixo do seu.');
    if (voice.get(uid)?.guildId === g.id) await kickFromVoice(uid);
    await SQL.deleteMember.run(g.id, uid);
    await dropMemberRoles(g.id, uid);
    (await memberSet(g.id)).delete(uid);
    await toGuild(g.id, 'memberRemove', { guildId: g.id, userId: uid });
    toUser(uid, 'guildRemove', { guildId: g.id, kicked: true, banned: !!d.ban, name: g.name });
    if (d.ban) {
      await q('INSERT OR REPLACE INTO bans (guild_id, user_id, by_id, ts, reason) VALUES (?, ?, ?, ?, ?)').run(g.id, uid, conn.uid, now(), d.reason ? String(d.reason).slice(0, 200) : null);
      await q('INSERT INTO modlog (guild_id, user_id, action, detail, ts) VALUES (?, ?, ?, ?, ?)').run(g.id, conn.uid, 'baniu', JSON.stringify({ quem: uid }), now());
    }
    return {};
  },
  async ban(conn, d) { return OPS.kick(conn, { ...d, ban: true }); },
  async bans(conn, d) {
    const g = await needPerm(conn, d.guildId, P.KICK);
    return q('SELECT b.user_id, b.ts, b.reason, u.username, u.display FROM bans b JOIN users u ON u.id = b.user_id WHERE b.guild_id = ? ORDER BY b.ts DESC').all(g.id);
  },
  async unban(conn, d) {
    const g = await needPerm(conn, d.guildId, P.KICK);
    await q('DELETE FROM bans WHERE guild_id = ? AND user_id = ?').run(g.id, Number(d.userId));
    await q('INSERT INTO modlog (guild_id, user_id, action, detail, ts) VALUES (?, ?, ?, ?, ?)').run(g.id, conn.uid, 'desbaniu', JSON.stringify({ quem: Number(d.userId) }), now());
    return {};
  },
  // castigo: minutos (0 tira); só em quem tem cargo abaixo; sai da voz na hora
  async timeout(conn, d) {
    const g = await needPerm(conn, d.guildId, P.KICK);
    const uid = Number(d.userId), min = Math.max(0, Math.min(10080, Math.round(Number(d.minutes) || 0)));
    if (uid === conn.uid) fail('Você não pode se pôr de castigo.');
    if (!(await isMember(g.id, uid))) fail('Essa pessoa não está no servidor.');
    if (uid === g.owner_id || topPos(g, uid) >= topPos(g, conn.uid)) fail('Você só pode pôr de castigo quem tem cargo abaixo do seu.');
    const until = min ? now() + min * 60000 : null;
    await q('UPDATE members SET timeout_until = ? WHERE guild_id = ? AND user_id = ?').run(until, g.id, uid);
    if (until && voice.get(uid)?.guildId === g.id) await kickFromVoice(uid);
    await q('INSERT INTO modlog (guild_id, user_id, action, detail, ts) VALUES (?, ?, ?, ?, ?)').run(g.id, conn.uid, until ? 'castigo' : 'tirou castigo', JSON.stringify({ quem: uid, min }), now());
    await toGuild(g.id, 'memberTimeout', { guildId: g.id, userId: uid, until });
    return { until };
  },
  async renameGuild(conn, d) { return OPS.updateGuild(conn, { guildId: d.guildId, name: d.name }); },
  // nome, descrição, ícone (imagem pequena) e cor do servidor
  async updateGuild(conn, d) {
    const g = await needPerm(conn, d.guildId, P.MANAGE_GUILD);
    const name = d.name !== undefined ? str(d.name, 2, 50, 'O nome do servidor') : g.name;
    const description = d.description !== undefined ? String(d.description || '').trim().slice(0, 300) : (g.description || '');
    let icon = d.icon !== undefined ? d.icon : (g.icon || null);
    if (icon && (typeof icon !== 'string' || !/^data:image\/(png|jpeg|webp|gif);base64,/.test(icon) || icon.length > 120000)) fail('O ícone precisa ser uma imagem pequena (até ~90 KB).');
    const col = d.color !== undefined ? color(d.color) : g.color;
    await SQL.updateGuild.run(name, description, icon || null, col, g.id);
    await toGuild(g.id, 'guildUpdate', { guildId: g.id, name, description, icon: icon || null, color: col });
    return {};
  },

  // ---------------- cargos
  async createRole(conn, d) {
    const g = await needPerm(conn, d.guildId, P.MANAGE_ROLES);
    rate(conn, 'role', 20, 60000);
    const c = await guildRoles(g.id);
    if (c.roles.size >= 50) fail('Limite de 50 cargos.');
    const myPerms = await perms(g, conn.uid);
    const pos = (await SQL.maxRolePos.get(g.id)).p + 1;
    // quem não é dono cria cargos abaixo do próprio cargo mais alto
    const position = g.owner_id === conn.uid ? pos : Math.min(pos, topPos(g, conn.uid) - 0.5);
    const role = { name: str(d.name || 'novo cargo', 1, 32, 'O nome do cargo'), color: color(d.color || '#99aab5'), perms: (Number(d.perms) || 0) & (myPerms | P.SPECTATOR) & P_ROLE, hoist: d.hoist === false ? 0 : 1 };
    const id = (await SQL.insertRole.run(g.id, role.name, role.color, role.perms, position, role.hoist, now())).lastInsertRowid;
    c.roles.set(id, { id, ...role, position });
    await normalizeRoles(g.id);
    await toGuild(g.id, 'rolesUpdate', { guildId: g.id, roles: rolesPayload(c) });
    return { id };
  },
  async updateRole(conn, d) {
    const { g, c, r } = await editableRole(conn, d);
    const myPerms = await perms(g, conn.uid);
    const nr = {
      name: d.name !== undefined ? str(d.name, 1, 32, 'O nome do cargo') : r.name,
      color: d.color !== undefined ? color(d.color) : r.color,
      // só dá para ligar permissões que você mesmo tem
      perms: d.perms !== undefined ? ((Number(d.perms) & (myPerms | P.SPECTATOR)) | (r.perms & ~(myPerms | P.SPECTATOR))) & P_ROLE : r.perms,
      hoist: d.hoist !== undefined ? (d.hoist ? 1 : 0) : r.hoist,
    };
    await SQL.updateRole.run(nr.name, nr.color, nr.perms, nr.hoist, r.position, r.id);
    Object.assign(r, nr);
    await toGuild(g.id, 'rolesUpdate', { guildId: g.id, roles: rolesPayload(c) });
    await refreshChannelsFor(g, [...(await memberSet(g.id))]);
    return {};
  },
  async deleteRole(conn, d) {
    const { g, c, r } = await editableRole(conn, d);
    await db.batch([{ sql: 'DELETE FROM member_roles WHERE role_id = ?', args: [r.id] }, { sql: 'DELETE FROM roles WHERE id = ?', args: [r.id] }], 'write');
    c.roles.delete(r.id);
    for (const [uid, set] of c.mr) if (set.delete(r.id)) await toGuild(g.id, 'memberUpdate', { guildId: g.id, userId: uid, roles: [...set] });
    await toGuild(g.id, 'rolesUpdate', { guildId: g.id, roles: rolesPayload(c) });
    await refreshChannelsFor(g, [...(await memberSet(g.id))]);
    return {};
  },
  async moveRole(conn, d) { // sobe (dir = 1) ou desce (dir = -1) o cargo na lista
    const { g, c, r } = await editableRole(conn, d);
    const list = rolesPayload(c), i = list.findIndex((x) => x.id === r.id), j = i - Math.sign(Number(d.dir) || 0);
    const other = list[j];
    if (!other) return {};
    if (g.owner_id !== conn.uid && other.position >= topPos(g, conn.uid)) fail('Você não pode pôr um cargo acima do seu.');
    [r.position, other.position] = [other.position, r.position];
    await db.batch([{ sql: 'UPDATE roles SET position = ? WHERE id = ?', args: [r.position, r.id] }, { sql: 'UPDATE roles SET position = ? WHERE id = ?', args: [other.position, other.id] }], 'write');
    await toGuild(g.id, 'rolesUpdate', { guildId: g.id, roles: rolesPayload(c) });
    return {};
  },
  async setMemberRoles(conn, d) {
    const g = await needPerm(conn, d.guildId, P.MANAGE_ROLES);
    const uid = Number(d.userId);
    if (!(await isMember(g.id, uid))) fail('Essa pessoa não está no servidor.');
    const c = await guildRoles(g.id), mine = topPos(g, conn.uid);
    const cur = c.mr.get(uid) || new Set();
    const want = new Set((Array.isArray(d.roleIds) ? d.roleIds : []).map(Number).filter((id) => c.roles.has(id)));
    // só mexe nos cargos que estão abaixo do seu
    for (const id of new Set([...cur, ...want])) if (cur.has(id) !== want.has(id) && c.roles.get(id).position >= mine) fail('Você só pode dar ou tirar cargos abaixo do seu.');
    const stmts = [{ sql: 'DELETE FROM member_roles WHERE guild_id = ? AND user_id = ?', args: [g.id, uid] },
      ...[...want].map((id) => ({ sql: 'INSERT INTO member_roles (guild_id, user_id, role_id) VALUES (?, ?, ?)', args: [g.id, uid, id] }))];
    await db.batch(stmts, 'write');
    c.mr.set(uid, want);
    await toGuild(g.id, 'memberUpdate', { guildId: g.id, userId: uid, roles: [...want] });
    await refreshChannelsFor(g, [uid]); // canal privado: ganhou ou perdeu acesso
    // virou mestre (vê os privados de todos) ou deixou de ser (vê só o seu): manda a lista certa
    await ensurePrivado(g, uid).catch(() => {});
    await refreshPrivFor(g, [...(await memberSet(g.id))]);
    return {};
  },
  // apelido só neste servidor (vazio = volta a usar o nome normal)
  async setNick(conn, d) {
    const g = await needGuild(conn, d.guildId);
    const uid = d.userId == null ? conn.uid : Number(d.userId);
    if (!(await isMember(g.id, uid))) fail('Essa pessoa não está no servidor.');
    if (uid !== conn.uid) {
      if (!((await perms(g, conn.uid)) & P.MANAGE_NICKS)) fail('Você não tem permissão para mudar o apelido dos outros.');
      if (uid === g.owner_id || topPos(g, uid) >= topPos(g, conn.uid)) fail('Você só pode mudar o apelido de quem tem cargo abaixo do seu.');
    }
    const nick = String(d.nick ?? '').trim().slice(0, 32) || null;
    await SQL.setNick.run(nick, g.id, uid);
    await toGuild(g.id, 'memberUpdate', { guildId: g.id, userId: uid, nick });
    return {};
  },

  async deleteGuild(conn, d) {
    const g = await needGuild(conn, d.guildId, true);
    const ids = [...(await memberSet(g.id))];
    for (const [uid, v] of [...voice]) if (v.guildId === g.id) await kickFromVoice(uid);
    rpgEvict((await q('SELECT id FROM channels WHERE guild_id = ?').all(g.id)).map((c) => c.id));
    await deleteGuildAll(g.id);
    await BK.deleteAllOf(g.id);
    await db.batch([{ sql: 'DELETE FROM agenda_rsvp WHERE agenda_id IN (SELECT id FROM agenda WHERE guild_id = ?)', args: [g.id] }, { sql: 'DELETE FROM agenda WHERE guild_id = ?', args: [g.id] }], 'write');
    memberCache.delete(g.id); roleCache.delete(g.id);
    for (const uid of ids) toUser(uid, 'guildRemove', { guildId: g.id });
    return {};
  },
  // ---------------------------------------------------------------- sessões marcadas (agenda)
  // Resumo automático: rascunho do post de sessão no Diário (data, quem jogou, rolagens marcantes, fixadas); o mestre revisa e publica
  async resumoSessao(conn, d) {
    const g = await needGuild(conn, d.guildId);
    if (!(await mestreOuCo(g, conn.uid))) fail('Só o mestre faz o resumo da sessão.');
    rate(conn, 'resumo', 6, 60000);
    const forum = (await SQL.channelsOf.all(g.id)).filter((c) => c.forum);
    let desde = now() - 12 * 3600000;
    for (const f of forum) {
      const ult = await q('SELECT MAX(ts) AS t FROM messages WHERE channel_id = ? AND thread_of IS NULL AND meta LIKE ?').get(f.id, '%"Sessão"%');
      if (ult?.t && ult.t > desde) desde = ult.t + 1;
    }
    const rows = await q('SELECT m.user_id, m.content, m.ts, m.meta, m.pinned, c.name AS canal FROM messages m JOIN channels c ON c.id = m.channel_id WHERE c.guild_id = ? AND m.ts >= ? AND m.vis IS NULL AND m.whisper_id IS NULL AND (c.forum IS NULL OR c.forum = 0) AND (c.bastidores IS NULL OR c.bastidores = 0) ORDER BY m.ts LIMIT 5000').all(g.id, desde);
    if (!rows.length) fail('Não achei mensagens nem rolagens desde o último resumo (ou nas últimas 12 horas).');
    const nomes = new Map(); const nome = async (uid) => { if (!nomes.has(uid)) nomes.set(uid, (await SQL.userById.get(uid))?.display || '?'); return nomes.get(uid); };
    const quem = new Map(), marcantes = [], fixadas = [], eventos = [];
    for (const r of rows) {
      let meta = {}; try { meta = r.meta ? JSON.parse(r.meta) : {}; } catch {}
      const autor = await nome(r.user_id);
      if (!quem.has(r.user_id)) quem.set(r.user_id, new Set());
      if (meta.as?.name && !meta.as.npc) quem.get(r.user_id).add(meta.as.name);
      if (meta.evento && eventos.length < 30) eventos.push(`- ${String(r.content || '').replace(/\s+/g, ' ').slice(0, 200)}`);
      const rl = meta.roll;
      if (rl) {
        if (rl.who && !rl.secret) quem.get(r.user_id).add(rl.who);
        const lista = [rl, ...(rl.multi || [])];
        const crit = lista.some((x) => x.nat === 20) || rl.critico, um = lista.some((x) => x.nat === 1);
        if ((crit || um) && marcantes.length < 30) marcantes.push(`- ${crit ? '💥 Crítico' : '💀 1 natural'}: **${rl.who || autor}**${rl.label ? ' — ' + rl.label : ''} (${rl.total}${rl.dmg ? ', dano ' + rl.dmg.total : ''})`);
      }
      if (r.pinned && r.content && fixadas.length < 15) fixadas.push(`- "${r.content.replace(/\s+/g, ' ').slice(0, 200)}" — ${autor} (#${r.canal})`);
    }
    const dt = (t) => new Date(t).toLocaleString('pt-BR', { timeZone: 'America/Sao_Paulo', day: '2-digit', month: '2-digit', year: 'numeric', hour: '2-digit', minute: '2-digit' });
    const ini = rows[0].ts, fim = rows[rows.length - 1].ts, mestres = new Set();
    for (const uid of quem.keys()) if (await mestreOuCo(g, uid)) mestres.add(uid);
    const jog = [];
    for (const [uid, pers] of quem) jog.push(`**${await nome(uid)}**${mestres.has(uid) ? ' (mestre)' : ''}${pers.size ? ' — ' + [...pers].slice(0, 4).join(', ') : ''}`);
    const texto = [`**Quando:** ${dt(ini)} até ${dt(fim).slice(-5)}`, `**Quem jogou:** ${jog.join('; ')}`,
      marcantes.length ? '**Rolagens marcantes:**\n' + marcantes.join('\n') : '**Rolagens marcantes:** nenhum crítico nem 1 natural.',
      eventos.length ? '**Eventos:**\n' + eventos.join('\n') : '',
      fixadas.length ? '**Fixadas na sessão:**\n' + fixadas.join('\n') : '', '**O que aconteceu:** (escreva aqui o resumo da história)'].filter(Boolean).join('\n\n');
    return { titulo: 'Sessão de ' + dt(ini).slice(0, 10), texto: texto.slice(0, 2000), desde, mensagens: rows.length };
  },
  async webhookGet(conn, d) {
    const g = await needPerm(conn, d.guildId, P.MANAGE_GUILD);
    const w = webhookDe(await SQL.guild.get(g.id));
    return w ? { on: true, fim: w.url.slice(-4), avisos: !!w.avisos, sessoes: !!w.sessoes, resumos: !!w.resumos } : { on: false };
  },
  async webhookSet(conn, d) {
    const g = await needPerm(conn, d.guildId, P.MANAGE_GUILD);
    rate(conn, 'webhook', 10, 60000);
    const antigo = webhookDe(await SQL.guild.get(g.id));
    let url = String(d.url ?? '').trim();
    if (d.remover) { await q('UPDATE guilds SET webhook = NULL WHERE id = ?').run(g.id); return { on: false }; }
    if (!url && antigo) url = antigo.url; // só mudou as opções
    if (!WH_RE.test(url)) fail('Cole o link do webhook do Discord (Configurações do canal no Discord › Integrações › Webhooks › Copiar URL).');
    const w = { url, avisos: d.avisos !== false, sessoes: d.sessoes !== false, resumos: d.resumos !== false };
    await q('UPDATE guilds SET webhook = ? WHERE id = ?').run(JSON.stringify(w), g.id);
    if (d.teste || !antigo || antigo.url !== url) {
      const ok = await webhookEnviar({ ...g, webhook: JSON.stringify(w) }, 'teste', '✅ OtterQuest ligado a este canal: avisos, sessões marcadas e resumos da campanha vão aparecer aqui.', true);
      if (!ok) fail('O Discord não aceitou o webhook. Confira o link (ele pode ter sido apagado no Discord).');
    }
    return { on: true, fim: url.slice(-4), avisos: w.avisos, sessoes: w.sessoes, resumos: w.resumos };
  },
  async agendaList(conn, d) {
    const g = await needGuild(conn, d.guildId);
    return { items: await agendaItems(g.id), past: await agendaPast(g.id), master: await isAgendaMaster(g, conn.uid) };
  },
  async agendaSave(conn, d) {
    rate(conn, 'agenda', 20, 60000);
    const g = await needGuild(conn, d.guildId);
    if (!(await isAgendaMaster(g, conn.uid))) fail('Só o mestre marca sessões.');
    const title = String(d.title ?? '').replace(/[<>]/g, '').trim().slice(0, 80);
    const description = String(d.description ?? '').replace(/[<>]/g, '').trim().slice(0, 1000) || null;
    const start = Math.round(Number(d.start));
    const repeat = d.repeat === 'semanal' ? 'semanal' : null;
    if (!title) fail('Dê um nome para a sessão.');
    if (!Number.isFinite(start) || start < now() - AGENDA_RUN || start > now() + 400 * DAY) fail('Escolha uma data válida (até um ano para a frente).');
    if (d.id != null) {
      const a = await q('SELECT * FROM agenda WHERE id = ? AND guild_id = ?').get(Number(d.id), g.id);
      if (!a) fail('Sessão não encontrada.');
      // mudou o horário: as respostas antigas não valem para o horário novo
      if (a.start !== start) await q('DELETE FROM agenda_rsvp WHERE agenda_id = ?').run(a.id);
      await q('UPDATE agenda SET start = ?, repeat = ?, title = ?, description = ? WHERE id = ?').run(start, repeat, title, description, a.id);
    } else {
      if ((await q('SELECT COUNT(*) AS n FROM agenda WHERE guild_id = ?').get(g.id)).n >= 50) fail('Sessões demais marcadas. Apague as antigas.');
      await q('INSERT INTO agenda (guild_id, start, repeat, title, description, created_by, created) VALUES (?, ?, ?, ?, ?, ?, ?)').run(g.id, start, repeat, title, description, conn.uid, now());
      webhookEnviar(g, 'sessoes', `📅 Sessão marcada: **${title}** — <t:${Math.floor(start / 1000)}:F> (<t:${Math.floor(start / 1000)}:R>)${repeat ? ', toda semana' : ''}${description ? '\n' + description : ''}`).catch(() => {});
    }
    await toGuild(g.id, 'agenda', { guildId: g.id });
    return { items: await agendaItems(g.id) };
  },
  async agendaDelete(conn, d) {
    const a = await q('SELECT * FROM agenda WHERE id = ?').get(Number(d.id));
    if (!a) fail('Sessão não encontrada.');
    const g = await needGuild(conn, a.guild_id);
    if (!(await isAgendaMaster(g, conn.uid))) fail('Só o mestre desmarca sessões.');
    await db.batch([{ sql: 'DELETE FROM agenda_rsvp WHERE agenda_id = ?', args: [a.id] }, { sql: 'DELETE FROM agenda WHERE id = ?', args: [a.id] }], 'write');
    await toGuild(g.id, 'agenda', { guildId: g.id });
    return {};
  },
  async agendaAnswer(conn, d) {
    rate(conn, 'agenda', 20, 60000);
    const a = await q('SELECT * FROM agenda WHERE id = ?').get(Number(d.id));
    if (!a) fail('Sessão não encontrada.');
    const g = await needGuild(conn, a.guild_id);
    await semEspectador(g, conn.uid, 'responde presença');
    if (!['vou', 'talvez', 'nao'].includes(d.answer)) fail('Resposta inválida.');
    const occ = agendaOcc(a);
    if (occ == null) fail('Essa sessão já passou.');
    await q('INSERT INTO agenda_rsvp (agenda_id, occ, user_id, answer) VALUES (?, ?, ?, ?) ON CONFLICT(agenda_id, occ, user_id) DO UPDATE SET answer = excluded.answer').run(a.id, occ, conn.uid, d.answer);
    await toGuild(g.id, 'agenda', { guildId: g.id });
    return {};
  },
  // o mestre começa a sessão: todos recebem o chamado para entrar na voz e na mesa
  async agendaStart(conn, d) {
    rate(conn, 'agendaStart', 3, 60000);
    const a = await q('SELECT * FROM agenda WHERE id = ?').get(Number(d.id));
    if (!a) fail('Sessão não encontrada.');
    const g = await needGuild(conn, a.guild_id);
    if (!(await isAgendaMaster(g, conn.uid))) fail('Só o mestre começa a sessão.');
    await toGuild(g.id, 'agendaStart', { guildId: g.id, id: a.id, title: a.title, by: conn.uid });
    return {};
  },
  // ---------------------------------------------------------------- backup (só o dono da campanha)
  async backupInfo(conn, d) {
    const g = await needGuild(conn, d.guildId, true);
    return { list: await BK.list(g.id), last: await BK.lastTs(g.id) };
  },
  async backupNow(conn, d) {
    rate(conn, 'backup', 6, 600000);
    const g = await needGuild(conn, d.guildId, true);
    const id = await BK.backupGuild(g.id, 'manual');
    return { id, list: await BK.list(g.id), last: await BK.lastTs(g.id) };
  },
  // baixar: um backup guardado (id) ou a campanha como está agora
  async backupDownload(conn, d) {
    rate(conn, 'backup', 6, 600000);
    const g = await needGuild(conn, d.guildId, true);
    const zip = d.id ? await BK.readStored(await backupOf(g.id, d.id)) : await BK.exportZip(g.id);
    const nome = g.name.replace(/[\\/:*?"<>|]+/g, '').trim().slice(0, 40) || 'campanha';
    return { name: `${nome} ${new Date().toISOString().slice(0, 10)}.zip`, b64: zip.toString('base64') };
  },
  // envio de um .zip em pedaços (o limite de cada mensagem é 12 MB)
  async uploadStart(conn, d) {
    const size = Math.floor(+d.size || 0);
    if (size <= 0 || size > UPLOAD_MAX) fail(`O arquivo precisa ter até ${UPLOAD_MAX / 1048576} MB.`);
    for (const [k, v] of UPLOADS) if (now() - v.created > 30 * 60000) UPLOADS.delete(k);
    const id = crypto.randomBytes(12).toString('hex');
    UPLOADS.set(id, { uid: conn.uid, size, parts: [], got: 0, created: now() });
    return { uploadId: id };
  },
  async uploadChunk(conn, d) {
    const u = UPLOADS.get(String(d.uploadId)); if (!u || u.uid !== conn.uid) fail('Envio não encontrado. Comece de novo.');
    const b = Buffer.from(String(d.b64 || ''), 'base64');
    if (u.got + b.length > u.size) { UPLOADS.delete(String(d.uploadId)); fail('O arquivo veio maior do que o avisado.'); }
    u.parts.push(b); u.got += b.length;
    return { got: u.got };
  },
  async importCampaign(conn, d) {
    rate(conn, 'guild', 5, 60000);
    const s = readZip(takeUpload(conn, d.uploadId));
    const name = String(d.name || s.campanha.guild.name || 'Campanha importada').trim().slice(0, 50) || 'Campanha importada';
    const gid = (await SQL.insertGuild.run(name.length >= 2 ? name : 'Campanha importada', conn.uid, color(s.campanha.guild.color || pick()), now())).lastInsertRowid;
    await q('INSERT INTO members (guild_id, user_id, joined) VALUES (?, ?, ?)').run(gid, conn.uid, now());
    let stats;
    try { stats = await BK.load(gid, s, conn.uid); }
    catch (e) { rpgEvict((await q('SELECT id FROM channels WHERE guild_id = ?').all(gid)).map((c) => c.id)); await deleteGuildAll(gid); throw e; }
    memberCache.delete(gid); roleCache.delete(gid);
    await ensureBastidores(await SQL.guild.get(gid)); // backup antigo, sem Bastidores: cria
    const g = await guildPayload(await SQL.guild.get(gid), conn.uid);
    toUser(conn.uid, 'guildAdd', g);
    LOG('importCampaign', gid, stats);
    return { guildId: gid, stats };
  },
  // restaurar: guarda um backup "antes de restaurar", apaga o conteúdo e põe o do backup (membros continuam)
  async backupRestore(conn, d) {
    rate(conn, 'backup', 6, 600000);
    const g = await needGuild(conn, d.guildId, true);
    if (String(d.confirm || '').trim() !== g.name) fail('Para restaurar, escreva o nome da campanha exatamente como está.');
    const s = readZip(d.uploadId ? takeUpload(conn, d.uploadId) : await BK.readStored(await backupOf(g.id, d.id)));
    await BK.backupGuild(g.id, 'antes-de-restaurar');
    for (const [uid, v] of [...voice]) if (v.guildId === g.id) await kickFromVoice(uid);
    const ids = [...(await memberSet(g.id))];
    await BK.wipeContent(g.id);
    const stats = await BK.load(g.id, s, conn.uid);
    memberCache.delete(g.id); roleCache.delete(g.id); privCache.clear();
    await ensureBastidores(await SQL.guild.get(g.id)); // backup antigo, sem Bastidores: cria
    const fresh = await SQL.guild.get(g.id);
    await q('INSERT INTO modlog (guild_id, user_id, action, detail, ts) VALUES (?, ?, ?, ?, ?)').run(g.id, conn.uid, 'restore', JSON.stringify(stats), now());
    for (const uid of ids) { toUser(uid, 'guildRemove', { guildId: g.id }); toUser(uid, 'guildAdd', await guildPayload(fresh, uid)); }
    return { stats, list: await BK.list(g.id), last: await BK.lastTs(g.id) };
  },
  async createInvite(conn, d) {
    const g = await needGuild(conn, d.guildId);
    // convite com validade (horas) e limite de usos: sempre um código novo
    const expiresH = Number(d.expiresH) || 0, maxUses = Math.floor(Number(d.maxUses) || 0);
    if (!expiresH && !maxUses) {
      const existing = await SQL.inviteOf.get(g.id);
      if (existing && !d.fresh) return { code: existing.code };
    }
    const code = inviteCode();
    const expires = expiresH > 0 ? now() + Math.min(expiresH, 24 * 365) * 3600000 : null;
    await SQL.insertInvite.run(code, g.id, conn.uid, now(), expires, maxUses > 0 ? Math.min(maxUses, 1000) : null);
    // convite de espectador: quem entra por ele já ganha o cargo Espectador (e dá para entrar sem conta)
    if (d.espectador) {
      if (!((await perms(g, conn.uid)) & (P.MANAGE_ROLES | P.RPG_MASTER))) fail('Só o mestre faz convite de espectador.');
      await q('UPDATE invites SET espectador = 1 WHERE code = ?').run(code);
    }
    return { code, expires, maxUses: maxUses > 0 ? maxUses : null, espectador: !!d.espectador };
  },

  async createChannel(conn, d) {
    const g = await needPerm(conn, d.guildId, P.MANAGE_CHANNELS);
    let category = d.category ? String(d.category).trim().slice(0, 40) || null : null;
    // dentro de Bastidores só o mestre cria, sempre canal de texto e já secreto; para os outros a categoria não existe
    const secreto = category === CAT_BASTIDORES && veBastidores(g, conn.uid);
    if (category === CAT_BASTIDORES && !secreto) category = null;
    const type = secreto ? 'text' : d.type === 'voice' ? 'voice' : d.type === 'rpg' ? 'rpg' : 'text';
    let name = str(d.name, 1, 50, 'O nome do canal');
    if (type === 'text') name = name.toLowerCase().replace(/\s+/g, '-');
    const pos = (await SQL.maxPos.get(g.id)).p + 1;
    const id = (await SQL.insertChannel.run(g.id, name, type, pos, now())).lastInsertRowid;
    const media = type === 'text' && d.media ? 1 : null, forum = type === 'text' && d.forum ? 1 : null;
    // criado pelo "+" de uma categoria: já entra nela
    if (media || category || forum) await q('UPDATE channels SET media = ?, category = ?, forum = ? WHERE id = ?').run(media, category, forum, id);
    const ch = { id, guild_id: g.id, name, type, position: pos, media, category, forum };
    if (secreto) {
      await q('UPDATE channels SET bastidores = 1 WHERE id = ?').run(id); privCache.delete(Number(id));
      ch.bastidores = 1;
      await toVisible(g.id, await channelAudience(id), 'channelAdd', ch); return ch;
    }
    // criado dentro de um espaço: herda quem vê o espaço e o modo lento dele
    const esp = d.space ? espacosDe(g).find((e) => e.id === d.space) : null;
    if (esp) await colocarNoEspaco(g, ch, esp);
    if (ch.allow_roles) { await toVisible(g.id, await channelAudience(id), 'channelAdd', ch); return ch; }
    await toGuild(g.id, 'channelAdd', ch);
    return ch;
  },
  async renameChannel(conn, d) {
    const { c, g } = await needChannel(conn, d.channelId);
    if (!((await perms(g, conn.uid)) & P.MANAGE_CHANNELS)) fail('Você não tem permissão para mexer nos canais.');
    let name = str(d.name, 1, 50, 'O nome do canal');
    if (c.type === 'text') name = name.toLowerCase().replace(/\s+/g, '-');
    await SQL.renameChannel.run(name, c.id);
    await toVisible(g.id, await channelAudience(c.id), 'channelUpdate', { id: c.id, guild_id: g.id, name });
    return {};
  },
  async deleteChannel(conn, d) {
    const { c, g } = await needChannel(conn, d.channelId);
    if (!((await perms(g, conn.uid)) & P.MANAGE_CHANNELS)) fail('Você não tem permissão para mexer nos canais.');
    for (const [uid, v] of [...voice]) if (v.channelId === c.id) await kickFromVoice(uid);
    const quemVia = c.bastidores ? await channelAudience(c.id) : null;
    rpgTables.delete(c.id);
    await deleteChannelAll(c.id);
    privCache.delete(c.id);
    if (quemVia) await toVisible(g.id, quemVia, 'channelRemove', { id: c.id, guild_id: g.id });
    else await toGuild(g.id, 'channelRemove', { id: c.id, guild_id: g.id });
    return {};
  },

  // ---------------------------------------------------------------- mensagens (Fase 9)
  async history(conn, d) {
    let rows;
    if (d.whisperId != null) {
      const w = await needWhisper(conn, d.whisperId); rows = await SQL.whisperHistory.all(w.id, Number(d.before) || Number.MAX_SAFE_INTEGER);
      if (w.priv_owner != null) return withReactions(rows.reverse()); // canal privado: quem chegou aqui já pode ler tudo (mestre novo também)
    } else {
      const { c } = await needChannel(conn, d.channelId);
      if (c.type !== 'text') fail('Esse canal não é de texto.');
      rows = await SQL.history.all(c.id, Number(d.before) || Number.MAX_SAFE_INTEGER);
    }
    return withReactions(rows.reverse().filter((m) => canSee(m, conn.uid)));
  },
  async threadHistory(conn, d) {
    const p = await SQL.message.get(Number(d.messageId));
    if (!p || p.whisper_id || p.thread_of || !canSee(p, conn.uid)) fail('Tópico não encontrado.');
    await needChannel(conn, p.channel_id);
    const rows = await SQL.threadHistory.all(p.id, Number(d.before) || Number.MAX_SAFE_INTEGER);
    return withReactions(rows.reverse().filter((m) => canSee(m, conn.uid)));
  },
  async send(conn, d) {
    rate(conn, 'msg', 6, 4000);
    let g, cid = 0, wid = null, vis = null, c = null;
    if (d.whisperId != null) {
      const w = await needWhisper(conn, d.whisperId);
      g = w.guild_id === 0 ? DMG : await SQL.guild.get(w.guild_id); wid = w.id;
      vis = w.priv_owner != null ? await privUsers(g, w) : JSON.parse(w.users);
    } else {
      ({ c, g } = await needChannel(conn, d.channelId));
      if (c.type !== 'text') fail('Esse canal não é de texto.');
      if (c.archived) fail('Este canal está arquivado: dá para ler, mas não escrever.');
      if (c.announce && !((await perms(g, conn.uid)) & (P.RPG_MASTER | P.CO_MASTER | P.MANAGE_CHANNELS))) fail('Só o mestre e o co-mestre escrevem neste canal.');
      cid = c.id;
    }
    await semCastigo(g.id, conn.uid);
    if (!wid) await semEspectador(g, conn.uid, 'escreve nos canais (sussurrar com o mestre pode)');
    // modo lento: cada pessoa espera N segundos entre mensagens (mestre, co-mestre e moderação não)
    if (c?.slowmode && !((await perms(g, conn.uid)) & (P.RPG_MASTER | P.CO_MASTER | P.MANAGE_MESSAGES))) {
      const k = c.id + ':' + conn.uid, falta = (LENTO.get(k) || 0) + c.slowmode * 1000 - now();
      if (falta > 0) fail(`Modo lento: espere ${Math.ceil(falta / 1000)} s para mandar outra mensagem.`);
      LENTO.set(k, now());
    }
    const meta = {};
    // enquete: a pergunta vira o texto da mensagem
    if (d.poll) { meta.poll = cleanPoll(d.poll); d.content = meta.poll.q; d.roll = null; }
    const hasExtra = d.roll || (Array.isArray(d.files) && d.files.length);
    const content = hasExtra ? String(d.content ?? '').trim().slice(0, 2000) : str(d.content, 1, 2000, 'A mensagem');
    if (d.roll) { if (JSON.stringify(d.roll).length > 8000) fail('Rolagem grande demais.'); meta.roll = sealChatCard(conn.uid, d.roll); }
    // evento da mesa (subida de nível, morte): aparece no resumo da sessão
    if (d.evento && typeof d.evento === 'object' && (d.evento.tipo === 'nivel' || d.evento.tipo === 'morte')) {
      meta.evento = { tipo: d.evento.tipo, nome: String(d.evento.nome ?? '').slice(0, 60), classe: String(d.evento.classe ?? '').slice(0, 40), nivel: Number.isFinite(+d.evento.nivel) ? Math.max(1, Math.min(30, Math.floor(+d.evento.nivel))) : null };
    }
    if (Array.isArray(d.files) && d.files.length) {
      const ids = d.files.slice(0, 5).map(String);
      const rows = await q(`SELECT id, name, mime, size FROM files WHERE guild_id = ? AND id IN (${ids.map(() => '?').join(',')})`).all(g.id, ...ids);
      if (rows.length) meta.files = rows;
    }
    // canal de fotos: toda mensagem precisa de pelo menos uma imagem (o texto vira a legenda)
    if (c && c.media && !(meta.files || []).some((x) => /^image\//.test(x.mime))) fail('Neste canal só vão fotos. Anexe uma imagem; o texto vira a legenda.');
    // sussurro do mestre por cima do mapa de quem recebe
    if (d.mapa && wid && g.id !== 0 && (await mestreOuCo(g, conn.uid))) meta.mapa = true;
    // cena da mesa: a mensagem que abre o tópico da cena (só o mestre)
    if (d.cena && !wid && (await mestreOuCo(g, conn.uid))) meta.cena = { nome: str(d.cena.nome, 1, 60, 'O nome da cena') };
    // Diário (fórum): post novo precisa de título e tags conhecidas; resposta vai no tópico do post
    if (c && c.forum && d.threadOf == null) {
      const p = d.post || {};
      const titulo = str(p.titulo, 2, 100, 'O título do post');
      const tags = [...new Set((Array.isArray(p.tags) ? p.tags : []).map(String))].filter((t) => FORUM_TAGS.includes(t));
      if (!tags.length) fail('Escolha pelo menos uma tag para o post do Diário.');
      meta.post = { titulo, tags };
    }
    if (d.as && typeof d.as === 'object' && !g.dm) meta.as = await checkSpeaker(conn, g, d.as);
    if (d.secret && !g.dm) {
      // rolagem secreta: só quem rolou e os mestres veem
      vis = [...new Set([conn.uid, ...(await mastersOf(g))])];
      meta.secret = true;
    }
    // menção só vale para quem pode ver a mensagem (canal restrito, canal privado, sussurro e rolagem secreta não vazam)
    const mentions = g.dm ? [] : (await findMentions(g, content)).filter((u) => (!vis || vis.includes(u)) && (!c || canSeeChannelSync(g, c, u)));
    if (mentions.length) meta.mentions = mentions;
    // resposta num tópico: a mensagem de origem é do mesmo canal, visível e não é ela mesma de um tópico
    let threadOf = null, parent = null;
    if (d.threadOf != null) {
      parent = await SQL.message.get(Number(d.threadOf));
      if (!parent || !cid || parent.channel_id !== cid || parent.whisper_id || parent.thread_of || !canSee(parent, conn.uid)) fail('Tópico não encontrado.');
      threadOf = parent.id; vis = parseVis(parent) || vis;
    }
    let replyTo = null;
    if (d.replyTo) { const r = await SQL.message.get(Number(d.replyTo)); if (r && r.channel_id === cid && (r.whisper_id || null) === wid && canSee(r, conn.uid)) replyTo = r.id; }
    const ts = now();
    const metaTxt = Object.keys(meta).length ? JSON.stringify(meta) : null;
    const id = (await SQL.insertMessage.run(cid, conn.uid, content, ts, replyTo, metaTxt, vis ? JSON.stringify(vis) : null, wid, threadOf)).lastInsertRowid;
    const msg = msgOut({ id, channel_id: cid, user_id: conn.uid, content, ts, edited: null, reply_to: replyTo, meta: metaTxt, pinned: null, vis: vis ? JSON.stringify(vis) : null, whisper_id: wid, thread_of: threadOf }, g.id);
    await toVisible(g.id, vis, 'message', msg);
    if (meta.post?.tags.includes('Sessão')) webhookEnviar(g, 'resumos', `📜 **${meta.post.titulo}**\n${content}`).catch(() => {});
    if (c?.announce && !vis && !threadOf && content) webhookEnviar(g, 'avisos', `📢 **${(await SQL.userById.get(conn.uid)).display}** em #${c.name}:\n${content}`).catch(() => {});
    if (threadOf) {
      const t = await q('SELECT COUNT(*) AS n FROM messages WHERE thread_of = ?').get(threadOf);
      await toVisible(g.id, vis, 'threadInfo', { id: threadOf, channel_id: cid, guild_id: g.id, thread: { n: t.n, last: ts } });
    }
    return msg;
  },
  async edit(conn, d) {
    const m = await SQL.message.get(Number(d.messageId));
    if (!m || m.user_id !== conn.uid) fail('Você só pode editar suas mensagens.');
    if (/"poll":/.test(m.meta || '')) fail('Enquete não se edita: apague e crie outra.');
    const g = await guildOfMessage(conn, m);
    const content = str(d.content, 1, 2000, 'A mensagem');
    const edited = now();
    await SQL.editMessage.run(content, edited, m.id);
    await toVisible(g.id, parseVis(m), 'messageUpdate', { id: m.id, channel_id: m.channel_id, whisper_id: m.whisper_id || null, content, edited });
    return {};
  },
  async delete(conn, d) {
    const m = await SQL.message.get(Number(d.messageId));
    if (!m || !canSee(m, conn.uid)) fail('Mensagem não encontrada.');
    const g = await guildOfMessage(conn, m);
    const mine = m.user_id === conn.uid;
    if (!mine && (g.dm || (!((await perms(g, conn.uid)) & P.MANAGE_MESSAGES) && !(await isMaster(g, conn.uid))))) fail('Você não pode apagar essa mensagem.');
    await db.batch([{ sql: 'DELETE FROM reactions WHERE message_id = ?', args: [m.id] }, { sql: 'DELETE FROM poll_votes WHERE message_id = ?', args: [m.id] }, { sql: 'DELETE FROM messages WHERE id = ?', args: [m.id] },
      // apagou quem abriu um tópico: as respostas voltam para o canal (nada some junto)
      { sql: 'UPDATE messages SET thread_of = NULL WHERE thread_of = ?', args: [m.id] }], 'write');
    // registro de moderação: quem apagou mensagem de outra pessoa
    if (!mine) await q('INSERT INTO modlog (guild_id, user_id, action, detail, ts) VALUES (?, ?, ?, ?, ?)').run(g.id, conn.uid, 'apagou', JSON.stringify({ autor: m.user_id, canal: m.channel_id, texto: m.content.slice(0, 200) }), now());
    await toVisible(g.id, parseVis(m), 'messageDelete', { id: m.id, channel_id: m.channel_id, whisper_id: m.whisper_id || null, ...(m.thread_of ? { thread_of: m.thread_of } : {}) });
    if (m.thread_of) {
      const t = await q('SELECT COUNT(*) AS n, MAX(ts) AS last FROM messages WHERE thread_of = ?').get(m.thread_of);
      await toVisible(g.id, parseVis(m), 'threadInfo', { id: m.thread_of, channel_id: m.channel_id, guild_id: g.id, thread: t.n ? { n: t.n, last: t.last } : null });
    }
    return {};
  },
  async react(conn, d) {
    rate(conn, 'react', 20, 5000);
    const m = await SQL.message.get(Number(d.messageId));
    if (!m || !canSee(m, conn.uid)) fail('Mensagem não encontrada.');
    const g = await guildOfMessage(conn, m);
    await semCastigo(g.id, conn.uid);
    await semEspectador(g, conn.uid, 'reage');
    const emoji = str(d.emoji, 1, 16, 'A reação');
    const has = await q('SELECT 1 AS x FROM reactions WHERE message_id = ? AND user_id = ? AND emoji = ?').get(m.id, conn.uid, emoji);
    if (has) await q('DELETE FROM reactions WHERE message_id = ? AND user_id = ? AND emoji = ?').run(m.id, conn.uid, emoji);
    else {
      const n = await q('SELECT COUNT(DISTINCT emoji) AS n FROM reactions WHERE message_id = ?').get(m.id);
      if (n.n >= 20) fail('Reações demais nesta mensagem.');
      await q('INSERT INTO reactions (message_id, user_id, emoji) VALUES (?, ?, ?)').run(m.id, conn.uid, emoji);
    }
    const [x] = await withReactions([{ ...m }]);
    await toVisible(g.id, parseVis(m), 'messageUpdate', { id: m.id, channel_id: m.channel_id, whisper_id: m.whisper_id || null, reactions: x.reactions });
    return {};
  },
  async pin(conn, d) {
    const m = await SQL.message.get(Number(d.messageId));
    if (!m || !canSee(m, conn.uid)) fail('Mensagem não encontrada.');
    const g = await guildOfMessage(conn, m);
    if (g.dm) fail('Mensagem direta não se fixa.');
    if (!((await perms(g, conn.uid)) & (P.RPG_MASTER | P.CO_MASTER | P.MANAGE_MESSAGES))) fail('Só o mestre e o co-mestre fixam mensagens.');
    const pinned = d.pinned ? 1 : null;
    await q('UPDATE messages SET pinned = ? WHERE id = ?').run(pinned, m.id);
    await toVisible(g.id, parseVis(m), 'messageUpdate', { id: m.id, channel_id: m.channel_id, whisper_id: m.whisper_id || null, pinned });
    return {};
  },
  // ---------------------------------------------------------------- enquetes (a enquete é uma mensagem com meta.poll)
  async pollState(conn, d) {
    const { m } = await pollMsg(conn, d.messageId);
    return pollView(m, conn.uid);
  },
  async pollVote(conn, d) {
    rate(conn, 'poll', 20, 10000);
    const { m, g, poll } = await pollMsg(conn, d.messageId);
    await semEspectador(g, conn.uid, 'vota');
    if (pollEnded(poll)) fail('Essa enquete já foi encerrada.');
    let opts = [...new Set((Array.isArray(d.opts) ? d.opts : []).map(Number))].filter((i) => Number.isInteger(i) && i >= 0 && i < poll.opts.length);
    if (!poll.multi) opts = opts.slice(0, 1);
    const stmts = [{ sql: 'DELETE FROM poll_votes WHERE message_id = ? AND user_id = ?', args: [m.id, conn.uid] }];
    for (const i of opts) stmts.push({ sql: 'INSERT INTO poll_votes (message_id, user_id, opt) VALUES (?, ?, ?)', args: [m.id, conn.uid, i] });
    await db.batch(stmts, 'write');
    await toVisible(g.id, parseVis(m), 'pollUpdate', { id: m.id, channel_id: m.channel_id, whisper_id: m.whisper_id || null });
    return pollView(m, conn.uid);
  },
  async pollClose(conn, d) {
    const { m, g, poll } = await pollMsg(conn, d.messageId);
    if (m.user_id !== conn.uid && !((await perms(g, conn.uid)) & (P.RPG_MASTER | P.CO_MASTER | P.MANAGE_MESSAGES))) fail('Só quem criou a enquete (ou o mestre) encerra.');
    if (pollEnded(poll)) return pollView(m, conn.uid);
    const meta = JSON.parse(m.meta); meta.poll.ends = now();
    await q('UPDATE messages SET meta = ? WHERE id = ?').run(JSON.stringify(meta), m.id);
    await toVisible(g.id, parseVis(m), 'pollUpdate', { id: m.id, channel_id: m.channel_id, whisper_id: m.whisper_id || null });
    return pollView({ ...m, meta: JSON.stringify(meta) }, conn.uid);
  },
  async pins(conn, d) {
    const { c } = await needChannel(conn, d.channelId);
    const rows = await q('SELECT * FROM messages WHERE channel_id = ? AND whisper_id IS NULL AND pinned = 1 ORDER BY id DESC LIMIT 50').all(c.id);
    return withReactions(rows.filter((m) => canSee(m, conn.uid)));
  },
  async search(conn, d) {
    rate(conn, 'search', 10, 10000);
    const g = await needGuild(conn, d.guildId);
    const where = ['(m.channel_id IN (SELECT id FROM channels WHERE guild_id = ?) OR m.whisper_id IN (SELECT id FROM whispers WHERE guild_id = ?))'];
    const args = [g.id, g.id];
    const text = String(d.text || '').trim().slice(0, 100);
    if (text) { where.push("m.content LIKE ? ESCAPE '\\'"); args.push('%' + text.replace(/[\\%_]/g, (x) => '\\' + x) + '%'); }
    if (d.userId) { where.push('m.user_id = ?'); args.push(Number(d.userId)); }
    if (d.channelId) { where.push('m.channel_id = ?'); args.push(Number(d.channelId)); }
    if (d.after) { where.push('m.ts >= ?'); args.push(Number(d.after)); }
    if (d.before) { where.push('m.ts < ?'); args.push(Number(d.before)); }
    if (d.has === 'image') where.push(`m.meta LIKE '%"mime":"image/%'`);
    else if (d.has === 'file') where.push(`m.meta LIKE '%"files":%'`);
    else if (d.has === 'roll') where.push(`m.meta LIKE '%"roll":%'`);
    const rows = await q(`SELECT m.* FROM messages m WHERE ${where.join(' AND ')} ORDER BY m.id DESC LIMIT 200`).all(...args);
    // canais privados que a pessoa não vê ficam fora da busca
    await guildRoles(g.id);
    const hidden = new Set((await SQL.channelsOf.all(g.id)).filter((c) => !canSeeChannelSync(g, c, conn.uid)).map((c) => c.id));
    return withReactions(rows.filter((m) => canSee(m, conn.uid) && !hidden.has(m.channel_id)).slice(0, 50));
  },
  async uploadFile(conn, d) {
    rate(conn, 'upload', 10, 60000);
    const g = await needGuild(conn, d.guildId);
    const st = settingsOf(g);
    const mime = String(d.mime || '').split(';')[0].trim();
    if (!/^(image\/(png|jpeg|gif|webp)|application\/pdf|audio\/(webm|ogg))$/.test(mime)) fail('Só imagens (PNG, JPG, GIF, WEBP), PDF e mensagem de voz.');
    const data = String(d.data || '');
    if (!/^[A-Za-z0-9+/]+=*$/.test(data)) fail('Arquivo inválido.');
    const size = Math.floor(data.length * 3 / 4);
    if (size > st.fileMaxMB * 1024 * 1024) fail(`Arquivo grande demais (limite de ${st.fileMaxMB} MB).`);
    const used = (await q('SELECT COALESCE(SUM(size), 0) AS s FROM files WHERE guild_id = ?').get(g.id)).s;
    if (used + size > st.totalMaxMB * 1024 * 1024) fail(`A campanha chegou ao limite de ${st.totalMaxMB} MB de arquivos. O mestre pode aumentar nas configurações.`);
    const name = str(d.name || 'arquivo', 1, 120, 'O nome do arquivo');
    const id = crypto.randomBytes(12).toString('hex');
    await q('INSERT INTO files (id, guild_id, user_id, name, mime, size, data, created) VALUES (?, ?, ?, ?, ?, ?, ?, ?)').run(id, g.id, conn.uid, name, mime, size, data, now());
    return { id, name, mime, size };
  },
  async getFile(conn, d) {
    const f = await q('SELECT * FROM files WHERE id = ?').get(String(d.id || ''));
    if (!f || !(await isMember(f.guild_id, conn.uid))) fail('Arquivo não encontrado.');
    return { id: f.id, name: f.name, mime: f.mime, size: f.size, data: f.data };
  },
  async whisperOpen(conn, d) {
    const g = await needGuild(conn, d.guildId);
    const ms = await memberSet(g.id);
    const users = [...new Set([conn.uid, ...(Array.isArray(d.userIds) ? d.userIds : []).map(Number)])].filter((u) => ms.has(u)).sort((a, b) => a - b);
    if (users.length < 2) fail('Escolha com quem sussurrar.');
    if (users.length > 10) fail('Gente demais num sussurro.');
    // mestre + um jogador (ou o jogador + o mestre): o sussurro vai para o canal privado do jogador
    if (users.length === 2 && ehCampanha(g)) {
      const mestres = new Set(await mastersOf(g));
      const jog = users.filter((u) => !mestres.has(u));
      if (jog.length === 1 && users.some((u) => mestres.has(u))) {
        const w = await ensurePrivado(g, jog[0], false);
        if (w) { const out = await privPayload(g, w); for (const u of out.users) toUser(u, 'whisper', out); return out; }
      }
    }
    if (!settingsOf(g).playerWhispers) {
      const masters = new Set(await mastersOf(g));
      if (!users.some((u) => masters.has(u))) fail('O mestre desligou os sussurros entre jogadores. Sussurre para o mestre.');
    }
    const key = JSON.stringify(users);
    let w = await q('SELECT * FROM whispers WHERE guild_id = ? AND users = ? AND priv_owner IS NULL').get(g.id, key);
    if (!w) {
      const id = (await q('INSERT INTO whispers (guild_id, users, created) VALUES (?, ?, ?)').run(g.id, key, now())).lastInsertRowid;
      w = { id, guild_id: g.id, users: key };
    }
    const out = { id: w.id, guild_id: g.id, users };
    for (const u of users) toUser(u, 'whisper', out);
    return out;
  },
  async whispers(conn, d) {
    if (Number(d.guildId) === 0) return OPS.dms(conn);
    const g = await needGuild(conn, d.guildId);
    await ensurePrivado(g, conn.uid, false).catch(() => {}); // jogador sem canal privado (campanha antiga): cria agora
    const rows = await q('SELECT * FROM whispers WHERE guild_id = ? AND priv_owner IS NULL').all(g.id);
    const comuns = rows.map((w) => ({ id: w.id, guild_id: g.id, users: JSON.parse(w.users) })).filter((w) => w.users.includes(conn.uid));
    return [...(await privListaPara(g, conn.uid)), ...comuns];
  },
  // ---------- caderno do jogador (Bloco 16)
  async notebookList(conn, d) {
    const g = await needGuild(conn, d.guildId);
    if (!ehCampanha(g)) return { pages: [], master: false };
    const eu = conn.uid, mestre = await isMaster(g, eu);
    let rows;
    if (d.of === 'grupo') rows = await q("SELECT * FROM notebook WHERE guild_id = ? AND owner_id <> ? AND vis = 'grupo' ORDER BY updated DESC").all(g.id, eu);
    else {
      const dono = d.of == null || Number(d.of) === eu ? eu : Number(d.of);
      rows = await q('SELECT * FROM notebook WHERE guild_id = ? AND owner_id = ? ORDER BY updated DESC').all(g.id, dono);
    }
    return { pages: rows.filter((r) => nbVe(r, eu, mestre)).map(nbMeta), master: mestre };
  },
  async notebookGet(conn, d) {
    const r = await q('SELECT * FROM notebook WHERE id = ?').get(Number(d.id));
    const g = r && (await SQL.guild.get(r.guild_id));
    // página que a pessoa não pode ver responde igual a página que não existe
    if (!r || !g || !(await isMember(g.id, conn.uid)) || !nbVe(r, conn.uid, await isMaster(g, conn.uid))) fail('Página não encontrada.');
    return nbFull(r);
  },
  async notebookSave(conn, d) {
    rate(conn, 'caderno', 60, 60000);
    const g = await needGuild(conn, d.guildId);
    if (!ehCampanha(g)) fail('O caderno existe só em campanhas.');
    if (ehEspectador(await perms(g, conn.uid))) fail('Quem só assiste não tem caderno.');
    const antes = d.id != null ? await q('SELECT * FROM notebook WHERE id = ?').get(Number(d.id)) : null;
    if (d.id != null && (!antes || antes.guild_id !== g.id || antes.owner_id !== conn.uid)) fail('Página não encontrada.'); // só o dono edita
    const tem = (k) => d[k] !== undefined;
    const kind = antes ? antes.kind : String(d.kind || '');
    if (!NB_KINDS.includes(kind)) fail('Tipo de página inválido.');
    const padraoVis = 'eu'; // anotações, teorias e páginas livres: "Só eu" por padrão
    const vis = tem('vis') ? String(d.vis) : antes ? antes.vis : padraoVis;
    if (!NB_VIS.includes(vis)) fail('Escolha quem pode ver a página.');
    const title = tem('title') ? String(d.title ?? '').trim().slice(0, 120) : antes ? antes.title : '';
    const body = tem('body') ? String(d.body ?? '') : antes ? antes.body || '' : '';
    if (body.length > NB_BODY_MAX) fail('A página ficou grande demais (muitas imagens). Tire alguma imagem.');
    const state = kind === 'teoria' ? (tem('state') ? String(d.state) : antes?.state || 'aberta') : null;
    if (state && !NB_ESTADOS.includes(state)) fail('Estado de teoria inválido.');
    const tags = JSON.stringify(nbLimpaTags(tem('tags') ? d.tags : antes ? JSON.parse(antes.tags || '[]') : []));
    const pinned = tem('pinned') ? (d.pinned ? 1 : 0) : antes ? antes.pinned || 0 : 0;
    const src = tem('from') ? String(d.from || '').slice(0, 60) || null : antes ? antes.src_name : null;
    let id;
    if (antes) {
      await q('UPDATE notebook SET title = ?, body = ?, vis = ?, state = ?, tags = ?, pinned = ?, src_name = ?, updated = ? WHERE id = ?').run(title, body, vis, state, tags, pinned, src, now(), antes.id);
      id = antes.id;
    } else {
      if ((await q('SELECT COUNT(*) AS n FROM notebook WHERE guild_id = ? AND owner_id = ?').get(g.id, conn.uid)).n >= NB_MAX_PAGINAS) fail('Você já tem páginas demais neste caderno. Apague as que não usa.');
      id = (await q('INSERT INTO notebook (guild_id, owner_id, kind, title, body, vis, state, tags, pinned, src_name, created, updated) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)').run(g.id, conn.uid, kind, title, body, vis, state, tags, pinned, src, now(), now())).lastInsertRowid;
    }
    const depois = await q('SELECT * FROM notebook WHERE id = ?').get(id);
    await nbAvisar(g, antes, depois);
    return nbFull(depois);
  },
  async notebookDelete(conn, d) {
    const r = await q('SELECT * FROM notebook WHERE id = ?').get(Number(d.id));
    if (!r || r.owner_id !== conn.uid) fail('Página não encontrada.');
    const g = await needGuild(conn, r.guild_id);
    await q('DELETE FROM notebook WHERE id = ?').run(r.id);
    await nbAvisar(g, r, null);
    return {};
  },
  // backup do caderno SÓ do próprio jogador: o servidor usa sempre quem está conectado como dono (nunca aceita "de quem").
  // Leva todas as páginas dele nesta campanha (inclusive "Só eu"), com as imagens como arquivos dentro do .zip.
  async notebookExport(conn, d) {
    rate(conn, 'cadernoZip', 6, 600000);
    const g = await needGuild(conn, d.guildId);
    if (!ehCampanha(g)) fail('O caderno existe só em campanhas.');
    const rows = await q('SELECT * FROM notebook WHERE guild_id = ? AND owner_id = ? ORDER BY created ASC, id ASC').all(g.id, conn.uid);
    const files = [], pages = [];
    for (const r of rows) {
      const body = String(r.body || '').replace(/(src=")data:(image\/[a-z0-9.+-]+);base64,([A-Za-z0-9+/=]+)(")/gi, (_m, a, mime, b64, c) => {
        const ext = (mime.split('/')[1] || 'png').replace(/[^a-z0-9]/gi, '').slice(0, 5) || 'png';
        const nome = `imagens/${files.length + 1}.${ext}`;
        files.push({ name: nome, data: Buffer.from(b64, 'base64') });
        return `${a}${nome}${c}`;
      });
      pages.push({ kind: r.kind, title: r.title || '', body, vis: r.vis, state: r.state || null, tags: nbMetaTags(r), pinned: !!r.pinned, from: r.src_name || null, created: r.created, updated: r.updated });
    }
    const manifest = { app: 'OtterQuest', tipo: 'caderno', versao: 1, campanha: g.name, feito: now(), paginas: pages };
    const zip = zipWrite([{ name: 'caderno.json', data: JSON.stringify(manifest) }, ...files]);
    const nome = g.name.replace(/[\\/:*?"<>|]+/g, '').trim().slice(0, 40) || 'campanha';
    return { name: `Meu caderno - ${nome} ${new Date().toISOString().slice(0, 10)}.zip`, b64: zip.toString('base64'), count: pages.length };
  },
  // importar: recria as páginas no caderno de QUEM PEDIU (nada é apagado; mesmo título vira cópia "(importada)")
  async notebookImport(conn, d) {
    rate(conn, 'cadernoZip', 6, 600000);
    const g = await needGuild(conn, d.guildId);
    if (!ehCampanha(g)) fail('O caderno existe só em campanhas.');
    if (ehEspectador(await perms(g, conn.uid))) fail('Quem só assiste não tem caderno.');
    let arq;
    try { arq = zipRead(takeUpload(conn, d.uploadId), 100 * 1024 * 1024); } catch (e) { fail(e.message); }
    let m;
    try { m = JSON.parse((arq['caderno.json'] || Buffer.alloc(0)).toString('utf8')); } catch { m = null; }
    if (!m || m.tipo !== 'caderno' || !Array.isArray(m.paginas)) fail('Este .zip não é um backup de caderno.');
    const tem = (await q('SELECT title FROM notebook WHERE guild_id = ? AND owner_id = ?').all(g.id, conn.uid));
    const titulos = new Set(tem.map((r) => String(r.title || '').trim().toLowerCase()));
    let total = tem.length, criadas = 0, puladas = 0;
    for (const p of m.paginas) {
      if (total >= NB_MAX_PAGINAS) { puladas++; continue; }
      const kind = NB_KINDS.includes(p?.kind) ? p.kind : 'livre';
      const vis = NB_VIS.includes(p?.vis) ? p.vis : 'eu';
      let title = String(p?.title ?? '').trim().slice(0, 120);
      if (titulos.has(title.toLowerCase())) title = (title.slice(0, 120 - 12) + ' (importada)').trim();
      titulos.add(title.toLowerCase());
      let body = String(p?.body ?? '').replace(/(src=")(imagens\/[A-Za-z0-9._-]+)(")/g, (x, a, nome, c) => {
        const f = arq[nome]; if (!f) return x;
        const ext = nome.split('.').pop().toLowerCase(); const mime = { jpg: 'jpeg', svg: 'svg+xml' }[ext] || ext;
        return `${a}data:image/${mime};base64,${f.toString('base64')}${c}`;
      });
      if (body.length > NB_BODY_MAX) { puladas++; continue; }
      const state = kind === 'teoria' ? (NB_ESTADOS.includes(p?.state) ? p.state : 'aberta') : null;
      const tags = JSON.stringify(nbLimpaTags(Array.isArray(p?.tags) ? p.tags : []));
      const src = p?.from ? String(p.from).slice(0, 60) : null;
      const id = (await q('INSERT INTO notebook (guild_id, owner_id, kind, title, body, vis, state, tags, pinned, src_name, created, updated) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)').run(g.id, conn.uid, kind, title, body, vis, state, tags, p?.pinned ? 1 : 0, src, now(), now())).lastInsertRowid;
      await nbAvisar(g, null, await q('SELECT * FROM notebook WHERE id = ?').get(id));
      total++; criadas++;
    }
    return { criadas, puladas };
  },
  // ---------- emojis da campanha: :nome: no texto vira a imagem (até 50, imagem pequena)
  async emojiAdd(conn, d) {
    const g = await needPerm(conn, d.guildId, P.MANAGE_GUILD);
    const name = String(d.name || '').trim().toLowerCase().replace(/^:|:$/g, '');
    if (!/^[a-z0-9_]{2,32}$/.test(name)) fail('O nome do emoji só pode ter letras sem acento, números e _ (de 2 a 32).');
    const data = String(d.data || '');
    if (!/^data:image\/(png|jpeg|webp|gif);base64,/.test(data)) fail('O emoji precisa ser uma imagem.');
    if (data.length > 60000) fail('Imagem grande demais para emoji (até uns 40 KB).');
    if ((await q('SELECT COUNT(*) AS n FROM emojis WHERE guild_id = ?').get(g.id)).n >= 50) fail('Limite de 50 emojis nesta campanha.');
    if (await q('SELECT 1 AS x FROM emojis WHERE guild_id = ? AND name = ?').get(g.id, name)) fail('Já existe um emoji com esse nome.');
    await q('INSERT INTO emojis (guild_id, name, data, by_id, ts) VALUES (?, ?, ?, ?, ?)').run(g.id, name, data, conn.uid, now());
    const emojis = await q('SELECT id, name, data FROM emojis WHERE guild_id = ? ORDER BY name').all(g.id);
    await toGuild(g.id, 'emojis', { guildId: g.id, emojis });
    return { emojis };
  },
  async emojiRemove(conn, d) {
    const g = await needPerm(conn, d.guildId, P.MANAGE_GUILD);
    await q('DELETE FROM emojis WHERE guild_id = ? AND id = ?').run(g.id, Number(d.id));
    const emojis = await q('SELECT id, name, data FROM emojis WHERE guild_id = ? ORDER BY name').all(g.id);
    await toGuild(g.id, 'emojis', { guildId: g.id, emojis });
    return { emojis };
  },
  // ---------- soundboard da chamada: sons curtos (até 5 s) guardados no BANCO, nunca no disco
  async soundList(conn, d) {
    const g = await needGuild(conn, d.guildId);
    return { sounds: await soundsDe(g.id) };
  },
  async soundGet(conn, d) {
    const r = Number.isInteger(Number(d.id)) ? await q('SELECT guild_id, data FROM sounds WHERE id = ?').get(Number(d.id)) : null;
    if (!r) fail('Esse som não existe mais.');
    await needGuild(conn, r.guild_id);
    return { data: r.data };
  },
  async soundAdd(conn, d) {
    const g = await needGuild(conn, d.guildId);
    if (conn.guest || ehEspectador(await perms(g, conn.uid))) fail('Quem só assiste não pode enviar sons.');
    rate(conn, 'soundAdd', 6, 60000);
    const name = String(d.name || '').trim().replace(/\s+/g, ' ').slice(0, 24);
    if (name.length < 2) fail('Dê um nome ao som (de 2 a 24 letras).');
    const dur = wavDuracaoMs(d.data); // o servidor mede o som de verdade: só aceita WAV que ele consegue ler
    if (dur > SOUND_MAX_MS) fail('Esse som tem mais de 5 segundos. Corte antes de enviar.');
    const s = settingsOf(g);
    const meus = (await q('SELECT COUNT(*) AS n FROM sounds WHERE guild_id = ? AND by_id = ?').get(g.id, conn.uid)).n;
    if (meus >= s.soundLimit) fail(`Você já tem ${meus} sons (o limite desta campanha é ${s.soundLimit}). Apague um ou peça ao mestre para aumentar.`);
    if ((await q('SELECT COUNT(*) AS n FROM sounds WHERE guild_id = ?').get(g.id)).n >= SOUND_TOTAL_MAX) fail(`A biblioteca de sons da campanha está cheia (${SOUND_TOTAL_MAX}).`);
    await q('INSERT INTO sounds (guild_id, name, dur_ms, data, by_id, ts) VALUES (?, ?, ?, ?, ?, ?)').run(g.id, name, dur, String(d.data), conn.uid, now());
    const sounds = await soundsDe(g.id);
    await toGuild(g.id, 'sounds', { guildId: g.id, sounds });
    return { sounds };
  },
  async soundRemove(conn, d) {
    const r = Number.isInteger(Number(d.id)) ? await q('SELECT id, guild_id, by_id FROM sounds WHERE id = ?').get(Number(d.id)) : null;
    if (!r) fail('Esse som não existe mais.');
    const g = await needGuild(conn, r.guild_id);
    // quem enviou apaga o seu; o mestre (dono, mestre das mesas, co-mestre ou quem gerencia o servidor) apaga qualquer um
    const pm = await perms(g, conn.uid);
    if (r.by_id !== conn.uid && g.owner_id !== conn.uid && !(pm & (P.RPG_MASTER | P.CO_MASTER | P.MANAGE_GUILD))) fail('Só quem enviou o som ou o mestre pode apagá-lo.');
    await q('DELETE FROM sounds WHERE id = ?').run(r.id);
    const sounds = await soundsDe(g.id);
    await toGuild(g.id, 'sounds', { guildId: g.id, sounds });
    return { sounds };
  },
  // "Tocar na chamada": o servidor só avisa quem está na MESMA voz; cada app baixa o som (ou gera o pronto) e toca
  async soundPlay(conn, d) {
    const v = voice.get(conn.uid);
    if (!v || v.conn !== conn) fail('Entre numa chamada para tocar sons.');
    const g = await SQL.guild.get(v.guildId);
    const perm = await perms(g, conn.uid);
    if (conn.guest || ehEspectador(perm)) fail('Quem só assiste não pode tocar sons.');
    await semCastigo(g.id, conn.uid);
    if (settingsOf(g).soundWho === 'mestres' && g.owner_id !== conn.uid && !(perm & (P.RPG_MASTER | P.CO_MASTER | P.MANAGE_GUILD))) fail('Nesta campanha só o mestre toca sons na chamada.');
    rate(conn, 'soundPlay', 8, 10000);
    const id = String(d.id || '');
    let nome;
    if (SONS_PRONTOS.includes(id)) nome = id;
    else {
      const r = /^\d+$/.test(id) ? await q('SELECT name FROM sounds WHERE id = ? AND guild_id = ?').get(Number(id), g.id) : null;
      if (!r) fail('Esse som não existe mais.');
      nome = r.name;
    }
    for (const [uid, x] of voice) if (x.channelId === v.channelId) toUser(uid, 'soundPlay', { channelId: v.channelId, id, by: conn.uid, name: nome });
    return {};
  },
  // ---------- música da chamada: fila compartilhada, tudo sincronizado pelo servidor (só link, título e quem pediu)
  async musicGet(conn) {
    const v = voice.get(conn.uid);
    if (!v || v.conn !== conn) fail('Entre numa chamada para usar a música.');
    return musicaPayload(v.channelId);
  },
  async musicAdd(conn, d) {
    const { v, g } = await musicaQuem(conn, true);
    rate(conn, 'musicAdd', 10, 30000);
    const id = ytId(d.url);
    if (!id) fail('Cole um link do YouTube (youtube.com ou youtu.be).');
    const m0 = MUSICA.get(v.channelId);
    if (m0 && m0.fila.length >= MUSICA_FILA_MAX) fail(`A fila está cheia (${MUSICA_FILA_MAX} músicas).`);
    const title = await ytTitulo(id);
    const item = { id, title, by: conn.uid };
    const m = MUSICA.get(v.channelId) || (MUSICA.set(v.channelId, { fila: [], atual: null, tocando: false, pos: 0, at: now() }), MUSICA.get(v.channelId));
    if (!m.atual) { m.atual = item; m.tocando = true; m.pos = 0; m.at = now(); } else m.fila.push(item);
    await q('DELETE FROM music_recent WHERE guild_id = ? AND vid = ?').run(g.id, id);
    await q('INSERT INTO music_recent (guild_id, vid, title, by_id, ts) VALUES (?, ?, ?, ?, ?)').run(g.id, id, title, conn.uid, now());
    await q('DELETE FROM music_recent WHERE guild_id = ? AND id NOT IN (SELECT id FROM music_recent WHERE guild_id = ? ORDER BY ts DESC, id DESC LIMIT ?)').run(g.id, g.id, MUSICA_RECENTES_MAX);
    musicaEnviar(v.channelId);
    return musicaPayload(v.channelId);
  },
  async musicControl(conn, d) {
    const { v } = await musicaQuem(conn, true);
    rate(conn, 'musicControl', 20, 10000);
    const m = MUSICA.get(v.channelId);
    if (!m) fail('Não tem música tocando.');
    const a = String(d.action || '');
    if (a === 'pause') { if (m.atual && m.tocando) { m.pos = musicaPos(m); m.tocando = false; m.at = now(); } }
    else if (a === 'play') { if (m.atual && !m.tocando) { m.tocando = true; m.at = now(); } }
    else if (a === 'skip') musicaAvancar(m);
    else if (a === 'stop') { m.atual = null; m.tocando = false; m.pos = 0; m.at = now(); }
    else if (a === 'clear') m.fila = [];
    else if (a === 'remove') { const i = Number(d.index); if (Number.isInteger(i) && i >= 0 && i < m.fila.length) m.fila.splice(i, 1); }
    else fail('Ação de música desconhecida.');
    musicaEnviar(v.channelId);
    return musicaPayload(v.channelId);
  },
  // qualquer pessoa da chamada avisa que o vídeo acabou ou que não pôde ser tocado; o servidor só avança se for o vídeo atual
  async musicEnded(conn, d) {
    const { v, g } = await musicaQuem(conn, false);
    const m = MUSICA.get(v.channelId);
    if (!m || !m.atual || m.atual.id !== String(d.id) || !m.tocando) return {};
    if (d.erro) {
      const nome = m.atual.title;
      musicaAvancar(m);
      musicaEnviar(v.channelId, 'musicaAviso', { channelId: v.channelId, text: `"${nome}" não pode tocar fora do YouTube e foi pulada.` });
    } else {
      if (musicaPos(m) < 3) return {}; // fim "cedo demais": ignora
      musicaAvancar(m);
    }
    musicaEnviar(v.channelId);
    return {};
  },
  async musicRecent(conn, d) {
    const g = await needGuild(conn, d.guildId);
    return { recentes: await q('SELECT vid AS id, title, by_id AS by FROM music_recent WHERE guild_id = ? ORDER BY ts DESC, id DESC').all(g.id) };
  },
  async musicFavList(conn) {
    return { favoritas: await q('SELECT vid AS id, title FROM music_fav WHERE user_id = ? ORDER BY ts DESC').all(conn.uid) };
  },
  async musicFav(conn, d) {
    const id = ytId(d.id);
    if (!id) fail('Link do YouTube inválido.');
    if (d.on === false) await q('DELETE FROM music_fav WHERE user_id = ? AND vid = ?').run(conn.uid, id);
    else {
      const n = (await q('SELECT COUNT(*) AS n FROM music_fav WHERE user_id = ?').get(conn.uid)).n;
      const ja = await q('SELECT 1 AS x FROM music_fav WHERE user_id = ? AND vid = ?').get(conn.uid, id);
      if (!ja && n >= MUSICA_FAV_MAX) fail(`Você já tem ${MUSICA_FAV_MAX} favoritas. Tire alguma antes.`);
      await q('DELETE FROM music_fav WHERE user_id = ? AND vid = ?').run(conn.uid, id);
      await q('INSERT INTO music_fav (user_id, vid, title, ts) VALUES (?, ?, ?, ?)').run(conn.uid, id, String(d.title || id).replace(/\s+/g, ' ').trim().slice(0, 120), now());
    }
    return { favoritas: await q('SELECT vid AS id, title FROM music_fav WHERE user_id = ? ORDER BY ts DESC').all(conn.uid) };
  },
  // ---------- prévia de link: o servidor busca a página (título, descrição, imagem) e devolve a imagem pronta
  async linkPreview(conn, d) {
    rate(conn, 'preview', 30, 60000);
    return previaDeLink(String(d.url || ''));
  },
  // ---------- amigos e mensagens diretas (fora das campanhas)
  async friends(conn) {
    const rows = await q('SELECT * FROM friends WHERE a = ? OR b = ?').all(conn.uid, conn.uid);
    const out = [];
    for (const r of rows) {
      const other = r.a === conn.uid ? r.b : r.a, u = await SQL.userById.get(other);
      if (u) out.push({ ...u, online: isOnline(other), rel: r.status === 'ok' ? 'amigo' : r.by_id === conn.uid ? 'enviado' : 'recebido' });
    }
    return out;
  },
  async friendRequest(conn, d) {
    if (conn.guest) fail('Quem entrou só para assistir não tem conta. Crie uma conta para isso.');
    rate(conn, 'friend', 10, 60000);
    const name = String(d.username || '').trim().replace(/^@/, '');
    const u = name && await q('SELECT id FROM users WHERE username = ? COLLATE NOCASE').get(name);
    if (!u) fail('Ninguém com esse nome de usuário. Confira o @ da pessoa.');
    if (u.id === conn.uid) fail('Você não pode adicionar você mesmo.');
    const [a, b] = conn.uid < u.id ? [conn.uid, u.id] : [u.id, conn.uid];
    const r = await q('SELECT * FROM friends WHERE a = ? AND b = ?').get(a, b);
    if (r?.status === 'ok') fail('Vocês já são amigos.');
    if (r && r.by_id === conn.uid) fail('Pedido já enviado. Espere a pessoa aceitar.');
    if (r) return OPS.friendAccept(conn, { userId: u.id }); // a outra pessoa já tinha pedido: vira amizade
    await q('INSERT INTO friends (a, b, status, by_id, ts) VALUES (?, ?, ?, ?, ?)').run(a, b, 'pend', conn.uid, now());
    const me = await SQL.userById.get(conn.uid);
    toUser(u.id, 'friend', { ...me, online: true, rel: 'recebido' });
    return { ...(await SQL.userById.get(u.id)), online: isOnline(u.id), rel: 'enviado' };
  },
  async friendAccept(conn, d) {
    const uid = Number(d.userId), [a, b] = conn.uid < uid ? [conn.uid, uid] : [uid, conn.uid];
    const r = await q('SELECT * FROM friends WHERE a = ? AND b = ?').get(a, b);
    if (!r || r.by_id === conn.uid) fail('Não há pedido dessa pessoa.');
    await q('UPDATE friends SET status = ?, ts = ? WHERE a = ? AND b = ?').run('ok', now(), a, b);
    toUser(uid, 'friend', { ...(await SQL.userById.get(conn.uid)), online: true, rel: 'amigo' });
    return { ...(await SQL.userById.get(uid)), online: isOnline(uid), rel: 'amigo' };
  },
  // recusar, cancelar o pedido ou desfazer a amizade
  async friendRemove(conn, d) {
    const uid = Number(d.userId), [a, b] = conn.uid < uid ? [conn.uid, uid] : [uid, conn.uid];
    await q('DELETE FROM friends WHERE a = ? AND b = ?').run(a, b);
    toUser(uid, 'friendRemove', { id: conn.uid });
    return {};
  },
  async dmOpen(conn, d) {
    if (conn.guest) fail('Quem entrou só para assistir não tem conta. Crie uma conta para isso.');
    const uid = Number(d.userId);
    if (!uid || uid === conn.uid || !(await SQL.userById.get(uid))) fail('Pessoa não encontrada.');
    const [a, b] = conn.uid < uid ? [conn.uid, uid] : [uid, conn.uid];
    const amigos = (await q('SELECT status FROM friends WHERE a = ? AND b = ?').get(a, b))?.status === 'ok';
    const juntos = amigos || await q('SELECT 1 AS x FROM members m1 JOIN members m2 ON m1.guild_id = m2.guild_id WHERE m1.user_id = ? AND m2.user_id = ? LIMIT 1').get(a, b);
    if (!juntos) fail('Só dá para mandar mensagem direta a amigos ou a quem está numa campanha com você.');
    const key = JSON.stringify([a, b]);
    let w = await q('SELECT * FROM whispers WHERE guild_id = 0 AND users = ?').get(key);
    if (!w) w = { id: (await q('INSERT INTO whispers (guild_id, users, created) VALUES (?, ?, ?)').run(0, key, now())).lastInsertRowid };
    const out = { id: Number(w.id), guild_id: 0, users: [a, b], people: [await SQL.userById.get(a), await SQL.userById.get(b)] };
    for (const u of [a, b]) toUser(u, 'whisper', out);
    return out;
  },
  async dms(conn) {
    const rows = await q('SELECT * FROM whispers WHERE guild_id = 0').all();
    const out = [];
    for (const w of rows) {
      const users = JSON.parse(w.users); if (!users.includes(conn.uid)) continue;
      const last = await q('SELECT MAX(ts) AS t FROM messages WHERE whisper_id = ?').get(w.id);
      out.push({ id: w.id, guild_id: 0, users, people: await Promise.all(users.map((u) => SQL.userById.get(u))), last: last?.t || w.created });
    }
    return out.sort((x, y) => y.last - x.last);
  },
  async updateGuildSettings(conn, d) {
    const g = await needPerm(conn, d.guildId, P.MANAGE_GUILD);
    const s = { ...settingsOf(g), ...cleanSettings(d.settings || {}) };
    await q('UPDATE guilds SET settings = ? WHERE id = ?').run(JSON.stringify(s), g.id);
    for (const t of rpgTables.values()) if (t.gid === g.id) t.mestreEdita = s.mestreEditaFichas !== false;
    await toGuild(g.id, 'guildUpdate', { guildId: g.id, settings: s });
    return s;
  },
  async setChannelMeta(conn, d) {
    const { c, g } = await needChannel(conn, d.channelId);
    if (!((await perms(g, conn.uid)) & P.MANAGE_CHANNELS)) fail('Você não tem permissão para mexer nos canais.');
    let category = d.category == null ? c.category : String(d.category).trim().slice(0, 40) || null;
    if (c.bastidores) category = CAT_BASTIDORES;
    else if (category === CAT_BASTIDORES) category = c.category;
    const announce = d.announce == null ? c.announce : d.announce ? 1 : null;
    const media = d.media == null ? c.media : d.media ? 1 : null;
    const archived = d.archived == null ? c.archived ?? null : d.archived ? 1 : null;
    const forum = d.forum == null ? c.forum ?? null : d.forum ? 1 : null;
    const slowmode = d.slowmode == null ? c.slowmode ?? null : LENTOS.includes(Number(d.slowmode)) ? Number(d.slowmode) || null : fail('Tempo do modo lento inválido.');
    if ((archived || forum) && c.type !== 'text') fail('Só canais de texto podem ser arquivados ou virar Diário.');
    if (slowmode && c.type !== 'text') fail('Modo lento só em canal de texto.');
    await q('UPDATE channels SET category = ?, announce = ?, media = ?, archived = ?, forum = ?, slowmode = ? WHERE id = ?').run(category, announce, media, archived, forum, slowmode, c.id);
    await toVisible(g.id, await channelAudience(c.id), 'channelUpdate', { id: c.id, guild_id: g.id, category, announce, media, archived, forum, slowmode });
    return {};
  },
  // canal privado: só os cargos escolhidos veem (lista vazia = todos). O dono e os mestres sempre veem.
  async setChannelRoles(conn, d) {
    const { c, g } = await needChannel(conn, d.channelId);
    if (!((await perms(g, conn.uid)) & P.MANAGE_CHANNELS)) fail('Você não tem permissão para mexer nos canais.');
    const rc = await guildRoles(g.id);
    const ids = [...new Set((Array.isArray(d.roleIds) ? d.roleIds : []).map(Number))].filter((id) => rc.roles.has(id));
    const allow = ids.length ? JSON.stringify(ids) : null;
    const before = new Set((await channelAudience(c.id)) || (await memberSet(g.id)));
    await q('UPDATE channels SET allow_roles = ? WHERE id = ?').run(allow, c.id);
    privCache.delete(c.id);
    const fresh = await SQL.channel.get(c.id);
    const pub = { id: fresh.id, guild_id: g.id, name: fresh.name, type: fresh.type, position: fresh.position, category: fresh.category, announce: fresh.announce, media: fresh.media, archived: fresh.archived, allow_roles: allow, forum: fresh.forum, slowmode: fresh.slowmode, space: fresh.space, tool_off: fresh.tool_off };
    // quem passou a ver recebe o canal; quem deixou de ver perde (e sai da voz e da mesa dele)
    for (const uid of await memberSet(g.id)) {
      const now2 = canSeeChannelSync(g, fresh, uid);
      if (now2 && !before.has(uid)) toUser(uid, 'channelAdd', pub);
      else if (now2) toUser(uid, 'channelUpdate', { id: c.id, guild_id: g.id, allow_roles: allow });
      else if (before.has(uid)) {
        toUser(uid, 'channelRemove', { id: c.id, guild_id: g.id });
        const v = voice.get(uid); if (v && v.channelId === c.id) await kickFromVoice(uid);
        const t = rpgTables.get(c.id); if (t) for (const cn of t.subs) if (cn.uid === uid) { t.subs.delete(cn); cn.rpg?.delete(c.id); }
      }
    }
    return { allow_roles: allow };
  },
  // organizar canais: a ordem e a categoria de todos os canais de uma vez (reordenar, mover, renomear categoria)
  async arrangeChannels(conn, d) {
    rate(conn, 'arrange', 20, 60000);
    const g = await needPerm(conn, d.guildId, P.MANAGE_CHANNELS);
    const cur = await SQL.channelsOf.all(g.id);
    await guildRoles(g.id);
    const byId = new Map(cur.map((c) => [c.id, c]));
    // quem não vê os Bastidores manda a lista sem eles (e eles ficam no fim, sem mudar)
    const escondidos = cur.filter((c) => c.bastidores && !canSeeChannelSync(g, c, conn.uid));
    const preciso = cur.filter((c) => !escondidos.includes(c));
    const items = Array.isArray(d.items) ? d.items : [];
    const ids = items.map((x) => Number(x?.id));
    if (ids.length !== preciso.length || new Set(ids).size !== ids.length || !preciso.every((c) => ids.includes(c.id))) fail('A lista de canais mudou. Abra a janela de novo.');
    const out = [...items, ...escondidos].map((x, i) => {
      const antes = byId.get(Number(x.id));
      let category = x.category ? String(x.category).trim().slice(0, 40) || null : null;
      if (antes.bastidores) category = CAT_BASTIDORES; else if (category === CAT_BASTIDORES) category = antes.category || null;
      return { id: antes.id, position: i + 1, category };
    });
    await db.batch(out.map((x) => ({ sql: 'UPDATE channels SET position = ?, category = ? WHERE id = ?', args: [x.position, x.category, x.id] })), 'write');
    // cada um recebe só a ordem dos canais que vê
    // (a posição de cada um vai de 1 em diante, só com os canais que a pessoa vê; os de Bastidores não aparecem para quem não é mestre)
    for (const uid of await memberSet(g.id)) toUser(uid, 'channelsArranged', { guildId: g.id, items: out.filter((x) => canSeeChannelSync(g, byId.get(x.id), uid)).map((x, i) => ({ ...x, position: i + 1 })) });
    return { items: out.filter((x) => canSeeChannelSync(g, byId.get(x.id), conn.uid)) };
  },
  // ---------------------------------------------------------------- espaços (Bloco 3)
  // criar ou editar um espaço: nome, descrição, cor, ícone, modo lento e quem vê
  async saveSpace(conn, d) {
    rate(conn, 'espaco', 40, 60000);
    const g = await needPerm(conn, d.guildId, P.MANAGE_CHANNELS);
    const rc = await guildRoles(g.id);
    const lista = espacosDe(g).map((x) => ({ ...x }));
    let e;
    if (d.id) { e = lista.find((x) => x.id === d.id); if (!e) fail('Espaço não encontrado.'); }
    else {
      if (lista.length >= 20) fail('Uma campanha pode ter até 20 espaços.');
      const n = lista.reduce((m, x) => Math.max(m, Number(String(x.id).slice(1)) || 0), 0) + 1;
      e = { id: 'e' + n, name: '', desc: '', color: pick(), icon: 'taverna', slow: 0, roles: null, extras: {} };
      lista.push(e);
    }
    const rolesAntes = JSON.stringify(e.roles || null), slowAntes = e.slow || 0;
    Object.assign(e, limparEspaco(d, e, rc));
    if (!e.name) fail('O espaço precisa de um nome.');
    const meus = (await SQL.channelsOf.all(g.id)).filter((c) => c.space === e.id);
    const mudouRoles = JSON.stringify(e.roles || null) !== rolesAntes, mudouSlow = (e.slow || 0) !== slowAntes;
    const stmts = [];
    if (mudouRoles) for (const c of meus) { stmts.push({ sql: 'UPDATE channels SET allow_roles = ? WHERE id = ?', args: [e.roles ? JSON.stringify(e.roles) : null, c.id] }); privCache.delete(c.id); }
    if (mudouSlow) for (const c of meus) if (c.type === 'text' && !c.announce) stmts.push({ sql: 'UPDATE channels SET slowmode = ? WHERE id = ?', args: [e.slow || null, c.id] });
    if (stmts.length) await db.batch(stmts, 'write');
    await gravarEspacos(g, lista);
    if (stmts.length) await espacosEnviar(g);
    return { space: e };
  },
  // arquivar o espaço: some da lateral, mas nada é apagado (canais, mensagens e mesa continuam); restaurar traz de volta
  async archiveSpace(conn, d) {
    rate(conn, 'espaco', 40, 60000);
    const g = await needPerm(conn, d.guildId, P.MANAGE_CHANNELS);
    const lista = espacosDe(g).map((x) => ({ ...x }));
    const e = lista.find((x) => x.id === d.id); if (!e) fail('Espaço não encontrado.');
    if (d.on === false) delete e.archived; else e.archived = true;
    await gravarEspacos(g, lista);
    return { space: e };
  },
  // apagar o espaço: os canais continuam, só saem dele (nada de conteúdo é apagado)
  async deleteSpace(conn, d) {
    const g = await needPerm(conn, d.guildId, P.MANAGE_CHANNELS);
    const lista = espacosDe(g);
    if (!lista.some((x) => x.id === d.id)) fail('Espaço não encontrado.');
    await q('UPDATE channels SET space = NULL, tool_off = NULL WHERE guild_id = ? AND space = ?').run(g.id, d.id);
    await gravarEspacos(g, lista.filter((x) => x.id !== d.id));
    await espacosEnviar(g);
    return {};
  },
  // adicionar uma ferramenta (aba): chat, chamada, sessão de RPG e páginas criam um canal; agenda e fichas não precisam
  async addSpaceTool(conn, d) {
    rate(conn, 'espaco', 40, 60000);
    const g = await needPerm(conn, d.guildId, P.MANAGE_CHANNELS);
    const lista = espacosDe(g).map((x) => ({ ...x }));
    const e = lista.find((x) => x.id === d.spaceId); if (!e) fail('Espaço não encontrado.');
    const tool = String(d.tool || '');
    if (ESP_EXTRAS.includes(tool)) {
      if (e.extras && e.extras[tool] !== undefined) fail('Esta ferramenta já está neste espaço.');
      if (lista.some((x) => x.id !== e.id && x.extras && x.extras[tool] !== undefined)) fail('Esta ferramenta já está em outro espaço. Cada campanha tem uma só.');
      e.extras = { ...(e.extras || {}), [tool]: true };
      await gravarEspacos(g, lista);
      return { extra: tool };
    }
    const tipos = { chat: 'text', chamada: 'voice', sessao: 'rpg', paginas: 'text' };
    if (!tipos[tool]) fail('Ferramenta desconhecida.');
    if (tool === 'sessao' && (await SQL.channelsOf.all(g.id)).some((c) => c.type === 'rpg')) fail('Esta campanha já tem uma mesa de RPG. Traga a mesa para este espaço na aba Ferramentas.');
    const padrao = { chat: 'chat', chamada: 'Chamada', sessao: 'Mesa', paginas: 'páginas' }[tool];
    return OPS.createChannel(conn, { guildId: g.id, name: String(d.name || '').trim() || padrao, type: tipos[tool], forum: tool === 'paginas', space: e.id });
  },
  // ligar ou desligar uma ferramenta: a aba some, o conteúdo fica guardado. Desligar a chamada tira quem está nela.
  async setSpaceTool(conn, d) {
    const g = await needPerm(conn, d.guildId, P.MANAGE_CHANNELS);
    const on = !!d.on;
    if (d.extra) {
      const lista = espacosDe(g).map((x) => ({ ...x }));
      const e = lista.find((x) => x.id === d.spaceId); if (!e || !e.extras || e.extras[d.extra] === undefined) fail('Ferramenta não encontrada.');
      e.extras[d.extra] = on;
      await gravarEspacos(g, lista);
      return {};
    }
    const c = await SQL.channel.get(Number(d.channelId));
    if (!c || c.guild_id !== g.id || c.bastidores || !c.space) fail('Esse canal não está em um espaço.');
    await q('UPDATE channels SET tool_off = ? WHERE id = ?').run(on ? null : 1, c.id);
    if (!on) for (const [uid, v] of [...voice]) if (v.channelId === c.id) await kickFromVoice(uid);
    await espacosEnviar(g);
    return {};
  },
  // trazer um canal que estava solto para um espaço (ou tirar de lá com spaceId vazio)
  async moveToSpace(conn, d) {
    const g = await needPerm(conn, d.guildId, P.MANAGE_CHANNELS);
    const c = await SQL.channel.get(Number(d.channelId));
    if (!c || c.guild_id !== g.id || c.bastidores) fail('Canal não encontrado.');
    if (!d.spaceId) await q('UPDATE channels SET space = NULL, tool_off = NULL WHERE id = ?').run(c.id);
    else {
      const e = espacosDe(g).find((x) => x.id === d.spaceId); if (!e) fail('Espaço não encontrado.');
      await colocarNoEspaco(g, c, e);
    }
    await espacosEnviar(g);
    return {};
  },
  // ordem dos espaços (subir ou descer uma posição); quem gerencia canais. Vale para todos na hora.
  async moveSpace(conn, d) {
    rate(conn, 'espaco', 40, 60000);
    const g = await needPerm(conn, d.guildId, P.MANAGE_CHANNELS);
    const lista = espacosDe(g).map((x) => ({ ...x }));
    const i = lista.findIndex((x) => x.id === d.id); if (i < 0) fail('Espaço não encontrado.');
    const passo = Number(d.dir) < 0 ? -1 : 1;
    let j = i + passo;
    while (lista[j] && lista[j].archived) j += passo; // pula os arquivados, que ninguém vê
    if (j < 0 || j >= lista.length) return {};
    [lista[i], lista[j]] = [lista[j], lista[i]];
    await gravarEspacos(g, lista);
    await espacosEnviar(g);
    return {};
  },
  // ordem de um canal dentro do seu espaço (ou entre os canais soltos, sem espaço): sobe ou desce uma posição
  async moveChannelInSpace(conn, d) {
    rate(conn, 'espaco', 40, 60000);
    const g = await needPerm(conn, d.guildId, P.MANAGE_CHANNELS);
    const todos = (await SQL.channelsOf.all(g.id)).filter((c) => !c.bastidores);
    const me = todos.find((c) => c.id === Number(d.channelId));
    if (!me) fail('Canal não encontrado.');
    if (me.archived) return {};
    const { chave, vivos } = grupoDaLateral(g, todos);
    const grupo = vivos.filter((c) => chave(c) === chave(me));
    const i = grupo.findIndex((c) => c.id === me.id);
    const j = i + (Number(d.dir) < 0 ? -1 : 1);
    if (j < 0 || j >= grupo.length) return {};
    // troca de lugar dentro do grupo e reaproveita as mesmas posições, então os outros canais não mudam
    const nova = grupo.slice();
    [nova[i], nova[j]] = [nova[j], nova[i]];
    const posicoes = grupo.map((c) => c.position).sort((a, b) => a - b);
    await db.batch(nova.map((c, k) => ({ sql: 'UPDATE channels SET position = ? WHERE id = ?', args: [posicoes[k], c.id] })), 'write');
    await espacosEnviar(g);
    return {};
  },
  // arrastar um canal: põe na posição exata (antes de beforeId, ou no fim do grupo) e, se pedido, em outro espaço (spaceId; vazio = solto) ou categoria (campanha sem espaços)
  async placeChannel(conn, d) {
    rate(conn, 'espaco', 60, 60000);
    const g = await needPerm(conn, d.guildId, P.MANAGE_CHANNELS);
    const completo = await SQL.channelsOf.all(g.id);
    const todos = completo.filter((c) => !c.bastidores);
    const me = todos.find((c) => c.id === Number(d.channelId));
    if (!me) fail('Canal não encontrado.');
    if (me.archived) fail('Canal arquivado não muda de lugar. Desarquive antes.');
    const esps = espacosDe(g);
    const { chave } = grupoDaLateral(g, todos);
    let space = me.space && esps.some((e) => e.id === me.space) ? me.space : null;
    if (d.spaceId !== undefined) {
      space = d.spaceId ? String(d.spaceId) : null;
      if (space && !esps.some((e) => e.id === space)) fail('Espaço não encontrado.');
    }
    let category = me.category || null;
    if (d.category !== undefined) category = d.category ? String(d.category).trim().slice(0, 40) || null : null;
    const resto = todos.filter((c) => c.id !== me.id);
    const dest = { ...me, space, category };
    let idx;
    if (d.beforeId != null) {
      idx = resto.findIndex((c) => c.id === Number(d.beforeId));
      if (idx < 0) fail('Canal de destino não encontrado.');
    } else {
      let ult = -1;
      resto.forEach((c, i) => { if (!c.archived && chave(c) === chave(dest)) ult = i; });
      idx = ult < 0 ? resto.length : ult + 1;
    }
    const nova = resto.slice(); nova.splice(idx, 0, me);
    const mudouEsp = (me.space && esps.some((e) => e.id === me.space) ? me.space : null) !== space;
    if (mudouEsp) {
      if (space) await colocarNoEspaco(g, me, esps.find((e) => e.id === space));
      else await q('UPDATE channels SET space = NULL, tool_off = NULL WHERE id = ?').run(me.id);
    }
    const stmts = [];
    // os Bastidores ficam depois dos outros, para nunca repetir posição
    nova.concat(completo.filter((c) => c.bastidores)).forEach((c, k) => { if (c.position !== k + 1) stmts.push({ sql: 'UPDATE channels SET position = ? WHERE id = ?', args: [k + 1, c.id] }); });
    if (d.category !== undefined && category !== (me.category || null)) stmts.push({ sql: 'UPDATE channels SET category = ? WHERE id = ?', args: [category, me.id] });
    if (stmts.length) await db.batch(stmts, 'write');
    if (stmts.length || mudouEsp) await espacosEnviar(g);
    return {};
  },
  // campanha antiga: organiza os canais que já existem no modelo de RPG
  async modeloRpg(conn, d) {
    const g = await needPerm(conn, d.guildId, P.MANAGE_CHANNELS);
    await aplicarModelo(g, false);
    await espacosEnviar(g);
    return {};
  },
  async setStatus(conn, d) {
    const status = ['online', 'away', 'dnd', 'invisible'].includes(d.status) ? d.status : null;
    if (status) await q('UPDATE users SET status = ? WHERE id = ?').run(status === 'online' ? null : status, conn.uid);
    if (d.activity !== undefined) activities.set(conn.uid, d.activity ? String(d.activity).slice(0, 80) : null);
    if (d.custom !== undefined) {
      const txt = d.custom ? String(d.custom).replace(/\s+/g, ' ').trim().slice(0, 80) : null;
      const min = Math.max(0, Math.min(10080, Math.round(Number(d.customMin) || 0)));
      await q('UPDATE users SET custom_status = ?, custom_until = ? WHERE id = ?').run(txt || null, txt && min ? now() + min * 60000 : null, conn.uid);
    }
    await announcePresence(conn.uid);
    return {};
  },
  // a mesa vista de fora (para os comandos do chat): tudo que eu posso ler, sem assinar
  // rolagem do chat (/r e /rs): o servidor rola e devolve o cartão com o código dele
  async roll(conn, d) { return rollFor(conn, { line: d.line, card: true }); },
  // dado escrito no chat ("1d20"): o servidor rola, posta o cartão (mesmas regras do "send": quem não escreve ali não rola ali)
  // e guarda na aba Rolagens. Quem rola é sempre quem está conectado.
  async chatRoll(conn, d) {
    const line = String(d.line || '').trim();
    if (!line || line.length > 200) fail('Rolagem inválida.');
    const card = await rollFor(conn, { line, card: true });
    if (totalDeDados(card.expr) > 100) fail('Dá para rolar no máximo 100 dados de uma vez.');
    const msg = await OPS.send(conn, { channelId: d.channelId, whisperId: d.whisperId, threadOf: d.threadOf, replyTo: d.replyTo, content: '', roll: card });
    await rolagemNaAba(conn, msg.id).catch((e) => console.error('aba Rolagens', e));
    return msg;
  },
  async testRigDice(conn, d) {
    if (process.env.CALLAPP_TEST_DICE !== '1') fail('Só nos testes.');
    if (d.v == null) RIG.delete(conn.uid); else RIG.set(conn.uid, Math.max(0, Math.round(+d.v) || 0));
    return {};
  },
  async rpgSnapshot(conn, d) {
    const t = await rpgTable(conn, d.channelId);
    const docs = [];
    const pre = Array.isArray(d.prefixes) && d.prefixes.length ? d.prefixes.map(String) : ['sheets/', 'tokens/'];
    for (const [path, x] of t.docs) if (pre.some((p) => path.startsWith(p)) && !path.startsWith('rolls/') && !path.startsWith('secretRolls/') && rpgCanRead(t, conn, path, x.data)) docs.push({ path, data: dadoParaQuem(t, conn, path, x.data), v: x.v });
    return { docs, master: rpgMaster(t, conn) };
  },
  // o mestre abriu a mesa: quem está na campanha (e vê o canal) recebe "entrar"; no máximo 1 aviso a cada 10 min por mesa
  async mesaAberta(conn, d) {
    const { c, g } = await needChannel(conn, d.channelId);
    if (c.type !== 'rpg') fail('Isso não é uma mesa.');
    if (!(await isMaster(g, conn.uid))) return { enviado: false };
    const k = 'mesa:' + c.id, last = MESA_AVISO.get(k) || 0;
    if (now() - last < 10 * 60000 && !d.forcar) return { enviado: false };
    MESA_AVISO.set(k, now());
    const who = (await channelAudience(c.id)) || (await memberSet(g.id));
    for (const uid of who) if (uid !== conn.uid) toUser(uid, 'mesaAberta', { guildId: g.id, channelId: c.id, by: conn.uid });
    return { enviado: true };
  },
  async typing(conn, d) {
    const { c, g } = await needChannel(conn, d.channelId);
    const who = (await channelAudience(c.id)) || (await memberSet(g.id));
    for (const uid of who) if (uid !== conn.uid) toUser(uid, 'typing', { channelId: c.id, userId: conn.uid });
    return {};
  },

  async voiceJoin(conn, d) {
    const { c, g } = await needChannel(conn, d.channelId);
    if (c.type !== 'voice' && c.type !== 'rpg') fail('Esse canal não é de voz.');
    await semCastigo(g.id, conn.uid);
    const old = voice.get(conn.uid);
    if (old) {
      if (old.conn !== conn) send(old.conn, { t: 'ev', ev: 'voiceKicked', d: { reason: 'Você entrou na voz em outro lugar.' } });
      await leaveVoice(conn.uid);
    }
    const state = await travarVoz(g, c.id, conn.uid, sanitizeState(d.state)); // espectador / narração: entra só ouvindo
    const mudou = await travarTransm(g, c.id, conn.uid, state); // tabuleiro ligado: transmissão só com o aceite do mestre
    voice.set(conn.uid, { conn, guildId: g.id, channelId: c.id, state });
    await toGuild(g.id, 'voice', { userId: conn.uid, guildId: g.id, channelId: c.id, state });
    if (mudou) await transmAnunciar(g, c.id);
    LOG('voice join', conn.uid, c.id);
    const peers = [...voice.entries()].filter(([uid, v]) => v.channelId === c.id && uid !== conn.uid).map(([uid, v]) => ({ userId: uid, state: v.state }));
    return { peers, narracao: narraPayload(c.id), musica: musicaPayload(c.id), transm: transmPayload(c.id, await mestreOuCo(g, conn.uid)) };
  },
  // pedir para transmitir a tela (jogador): o mestre vê o aviso e aceita ou recusa
  async transmPedir(conn, d) {
    const { c, g } = await needChannel(conn, d.channelId);
    const v = voice.get(conn.uid); if (!v || v.channelId !== c.id) fail('Entre na chamada da mesa primeiro.');
    if (!(await tabuleiroLigado(c.id))) return { livre: true }; // sem tabuleiro: tudo como sempre foi
    if (ehEspectador(await perms(g, conn.uid))) fail('Espectador não transmite a tela.');
    const t = transmDe(c.id);
    if (t.uid === conn.uid) return { aceito: true };
    if (t.uid != null) fail('Já há uma transmissão.');
    if (await mestreOuCo(g, conn.uid)) return { aceito: true }; // o mestre começa direto
    rate(conn, 'transm', 6, 20000);
    t.pedidos.set(conn.uid, Date.now());
    await transmAnunciar(g, c.id);
    return { aguardando: true };
  },
  async transmResponder(conn, d) {
    const { c, g } = await needChannel(conn, d.channelId);
    if (!(await mestreOuCo(g, conn.uid))) fail('Só o mestre aceita ou recusa.');
    const t = transmDe(c.id), uid = Number(d.userId);
    if (!t.pedidos.has(uid)) fail('Esse pedido não existe mais.');
    if (d.aceitar && t.uid != null) fail('Já há uma transmissão.');
    t.pedidos.delete(uid);
    if (d.aceitar) {
      Object.assign(t, { uid, ativo: false, desde: Date.now() });
      for (const outro of [...t.pedidos.keys()]) { t.pedidos.delete(outro); toUser(outro, 'transmissaoResp', { channelId: c.id, aceito: false, ocupado: true }); }
      setTimeout(() => { if (TRANSM.get(c.id) === t) transmAnunciar(g, c.id).catch(() => {}); }, TRANSM_PREPARO + 500);
    }
    toUser(uid, 'transmissaoResp', { channelId: c.id, aceito: !!d.aceitar });
    await transmAnunciar(g, c.id);
    return {};
  },
  async transmCancelar(conn, d) {
    const { c, g } = await needChannel(conn, d.channelId);
    const t = transmDe(c.id);
    const tinha = t.pedidos.delete(conn.uid) || (t.uid === conn.uid && !t.ativo);
    if (t.uid === conn.uid && !t.ativo) t.uid = null;
    if (tinha) await transmAnunciar(g, c.id);
    return {};
  },
  // o mestre para a transmissão de qualquer pessoa
  async transmParar(conn, d) {
    const { c, g } = await needChannel(conn, d.channelId);
    const t = transmDe(c.id), alvo = t.uid;
    if (alvo == null) return {};
    if (alvo !== conn.uid && !(await mestreOuCo(g, conn.uid))) fail('Só o mestre para a transmissão de outra pessoa.');
    t.uid = null; t.ativo = false;
    const v = voice.get(alvo);
    if (v && v.channelId === c.id) {
      v.state.streams.screen = null;
      await toGuild(g.id, 'voice', { userId: alvo, guildId: g.id, channelId: c.id, state: v.state });
      toUser(alvo, 'transmissaoParada', { channelId: c.id });
    }
    await transmAnunciar(g, c.id);
    return {};
  },
  async voiceLeave(conn) { await leaveVoice(conn.uid, conn); return {}; },
  async narracao(conn, d) {
    const { c, g } = await needChannel(conn, d.channelId);
    if (c.type !== 'voice' && c.type !== 'rpg') fail('Esse canal não é de voz.');
    if (!(await mestreOuCo(g, conn.uid))) fail('Só o mestre liga o modo narração.');
    if (d.on) { if (!NARRA.has(c.id)) NARRA.set(c.id, { voz: new Set(), maos: new Set() }); } else NARRA.delete(c.id);
    await narraAnunciar(g, c.id);
    return narraPayload(c.id);
  },
  async levantarMao(conn, d) {
    const { c, g } = await needChannel(conn, d.channelId);
    const n = NARRA.get(c.id); if (!n) fail('O modo narração não está ligado.');
    rate(conn, 'mao', 10, 10000);
    if (d.up) n.maos.add(conn.uid); else n.maos.delete(conn.uid);
    await toGuild(g.id, 'narracao', { guildId: g.id, ...narraPayload(c.id), mao: d.up ? conn.uid : null });
    return {};
  },
  async darVoz(conn, d) {
    const { c, g } = await needChannel(conn, d.channelId);
    if (!(await mestreOuCo(g, conn.uid))) fail('Só o mestre dá a voz.');
    const n = NARRA.get(c.id); if (!n) fail('O modo narração não está ligado.');
    const uid = Number(d.userId);
    if (d.on) n.voz.add(uid); else n.voz.delete(uid);
    n.maos.delete(uid);
    await narraAnunciar(g, c.id);
    return {};
  },
  async voiceState(conn, d) {
    const v = voice.get(conn.uid);
    if (!v || v.conn !== conn) return {};
    const g = await SQL.guild.get(v.guildId);
    v.state = await travarVoz(g, v.channelId, conn.uid, sanitizeState(d.state));
    const mudou = await travarTransm(g, v.channelId, conn.uid, v.state);
    await toGuild(v.guildId, 'voice', { userId: conn.uid, guildId: v.guildId, channelId: v.channelId, state: v.state });
    if (mudou) await transmAnunciar(g, v.channelId);
    return {};
  },
  signal(conn, d) {
    const me = voice.get(conn.uid), other = voice.get(Number(d.to));
    if (!me || !other || me.conn !== conn || me.channelId !== other.channelId) return {};
    send(other.conn, { t: 'ev', ev: 'signal', d: { from: conn.uid, data: d.data } });
    return {};
  },
};
function sanitizeState(s) {
  s = s || {};
  const st = s.streams || {};
  const id = (x) => (typeof x === 'string' && x.length < 100 ? x : null);
  return { muted: !!s.muted, deafened: !!s.deafened, streams: { mic: id(st.mic), screen: id(st.screen), camera: id(st.camera) } };
}
const PUBLIC = new Set(['register', 'login', 'auth', 'discordStart', 'discordPoll', 'guestJoin']);

// ------------------------------------------------------------------ servidor
const server = http.createServer(async (req, res) => {
  try {
    const url = new URL(req.url, 'http://x');
    if (url.pathname === '/senha') return await resetPage(req, url, res);
    if (url.pathname === '/discord/callback') {
      const msg = await discordCallback(url);
      res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-store', 'referrer-policy': 'no-referrer' });
      return res.end(page('OtterQuest', `<h1>OtterQuest</h1><p>${escHtml(msg)}</p>`));
    }
    // /saude: para conferir se o servidor está de pé (e acordá-lo antes da sessão)
    if (url.pathname === '/saude') {
      res.writeHead(200, { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store' });
      // backups e anexos ficam no banco (Turso), nunca no disco do Render (que é apagado ao reiniciar)
      const mb = (n) => Math.round(Number(n || 0) / 104857.6) / 10;
      let backupsMB = null, anexosMB = null;
      try { backupsMB = mb(await BK.totalBytes()); anexosMB = mb((await q('SELECT COALESCE(SUM(size), 0) AS s FROM files').get())?.s); } catch {}
      return res.end(JSON.stringify({ ok: true, versao: VERSION, build: BUILD, banco: REMOTE ? 'turso' : 'arquivo', online: userConns.size, desde: STARTED, ultimoBackup: (await lastBackupTs()) || null, backupsMB, anexosMB }));
    }
    res.writeHead(200, { 'content-type': 'text/plain; charset=utf-8' });
    res.end('Servidor do OtterQuest funcionando.\n');
  } catch (e) {
    console.error('http', e);
    try { res.writeHead(500, { 'content-type': 'text/plain; charset=utf-8' }); res.end('Erro no servidor.'); } catch {}
  }
});
// arquivos do chat chegam inteiros numa mensagem (até 2 MB por padrão, em base64)
const wss = new WebSocketServer({ server, maxPayload: 12 * 1024 * 1024 });

wss.on('connection', (ws, req) => {
  // as mensagens de cada conexão são tratadas em fila, na ordem em que chegaram
  const conn = { ws, uid: null, token: null, rate: {}, queue: Promise.resolve(), ip: clientIp(req), base: publicBase(req) };
  ws.on('message', (raw) => {
    let m;
    try { m = JSON.parse(raw); } catch { return; }
    conn.queue = conn.queue.then(() => handle(conn, m));
  });
  ws.on('close', () => {
    conn.queue = conn.queue.then(async () => {
      if (!conn.uid) return;
      for (const cid of conn.rpg || []) {
        const t = rpgTables.get(cid); if (!t) continue;
        t.subs.delete(conn);
        rpgBroadcast(t, [{ path: 'live/' + conn.uid, data: null, v: 0 }]);
      }
      await leaveVoice(conn.uid, conn);
      const set = userConns.get(conn.uid);
      if (!set) return;
      set.delete(conn);
      if (!set.size) {
        userConns.delete(conn.uid);
        activities.delete(conn.uid);
        // tabuleiro: quem saiu perde o lugar escolhido (ao voltar, vai para a primeira vaga livre)
        for (const t of rpgTables.values()) {
          const a = t.docs.get('state/assentos'), k = String(conn.uid);
          if (!a || !a.data || !a.data.s || a.data.s[k] === undefined) continue;
          // sai e, se alguém esperava na Fila, ganha a vaga que abriu
          const vaga = assentosAuto(t, conn.uid);
          if (vaga) { rpgBroadcast(t, [vaga]); continue; }
          const s = { ...a.data.s }; delete s[k];
          const data = { s }, v = a.v + 1;
          t.docs.set('state/assentos', { data, v }); t.dirty.add('state/assentos');
          rpgBroadcast(t, [{ path: 'state/assentos', data, v }]);
        }
        for (const g of await SQL.guildsOf.all(conn.uid)) await toGuild(g.id, 'presence', { userId: conn.uid, online: false, status: 'offline', activity: null });
      }
    }).catch((e) => console.error('close', e));
  });
});
async function handle(conn, m) {
  const fn = OPS[m.op];
  const reply = (ok, data) => { if (m.rid != null) send(conn, { t: 'res', rid: m.rid, ok, ...(ok ? { data } : { error: data }) }); };
  if (!fn || (!conn.uid && !PUBLIC.has(m.op))) return reply(false, 'Não autorizado.');
  try { reply(true, await fn(conn, m.d || {})); }
  catch (e) {
    if (!(e instanceof UserError)) console.error(m.op, e);
    reply(false, e instanceof UserError ? e.message : 'Erro interno no servidor.');
  }
}
setInterval(() => {
  for (const ws of wss.clients) {
    if (ws._dead) { ws.terminate(); continue; }
    ws._dead = true;
    ws.once('pong', () => (ws._dead = false));
    try { ws.ping(); } catch {}
  }
}, 20000);

(async () => {
  if (!REMOTE && process.env.RENDER) console.error('ATENÇÃO: TURSO_DATABASE_URL não configurada. Os dados serão PERDIDOS quando o Render reiniciar!');
  await db.executeMultiple(SCHEMA);
  // bancos antigos: a tabela de canais só aceitava 'text' e 'voice'
  const chSql = (await q("SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'channels'").get())?.sql || '';
  if (!chSql.includes("'rpg'")) {
    await db.batch([
      "CREATE TABLE channels_new (id INTEGER PRIMARY KEY, guild_id INTEGER NOT NULL, name TEXT NOT NULL, type TEXT NOT NULL CHECK (type IN ('text','voice','rpg')), position INTEGER NOT NULL, created INTEGER NOT NULL)",
      'INSERT INTO channels_new (id, guild_id, name, type, position, created) SELECT id, guild_id, name, type, position, created FROM channels',
      'DROP TABLE channels',
      'ALTER TABLE channels_new RENAME TO channels',
      'CREATE INDEX IF NOT EXISTS channels_guild ON channels(guild_id)',
    ], 'write');
    console.log('Banco atualizado: canais de mesa de RPG liberados.');
  }
  // colunas novas (apelido por servidor, descrição e ícone do servidor)
  const cols = async (t) => (await q(`PRAGMA table_info(${t})`).all()).map((r) => r.name);
  const addCol = async (t, c, def) => { if (!(await cols(t)).includes(c)) { await db.execute(`ALTER TABLE ${t} ADD COLUMN ${c} ${def}`); console.log(`Banco atualizado: ${t}.${c}`); } };
  // caderno do jogador (Bloco 16): tabela nova, nada existente muda. Backups de campanha NÃO levam o caderno (páginas "Só eu" são só do dono).
  await db.execute('CREATE TABLE IF NOT EXISTS notebook (id INTEGER PRIMARY KEY, guild_id INTEGER NOT NULL, owner_id INTEGER NOT NULL, kind TEXT NOT NULL, title TEXT, body TEXT, vis TEXT NOT NULL DEFAULT \'eu\', state TEXT, tags TEXT, pinned INTEGER, src_name TEXT, created INTEGER NOT NULL, updated INTEGER NOT NULL)');
  await db.execute('CREATE INDEX IF NOT EXISTS notebook_dono ON notebook(guild_id, owner_id)');
  // soundboard (Item 4, parte B): sons da campanha ficam no banco; tabela nova, nada existente muda
  await db.execute('CREATE TABLE IF NOT EXISTS sounds (id INTEGER PRIMARY KEY, guild_id INTEGER NOT NULL, name TEXT NOT NULL, dur_ms INTEGER NOT NULL, data TEXT NOT NULL, by_id INTEGER NOT NULL, ts INTEGER NOT NULL)');
  await db.execute('CREATE INDEX IF NOT EXISTS sounds_guild ON sounds(guild_id)');
  // música da chamada (Item 4, parte C): só link e título; nunca o áudio
  await db.execute('CREATE TABLE IF NOT EXISTS music_recent (id INTEGER PRIMARY KEY, guild_id INTEGER NOT NULL, vid TEXT NOT NULL, title TEXT NOT NULL, by_id INTEGER NOT NULL, ts INTEGER NOT NULL)');
  await db.execute('CREATE INDEX IF NOT EXISTS music_recent_guild ON music_recent(guild_id)');
  await db.execute('CREATE TABLE IF NOT EXISTS music_fav (id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL, vid TEXT NOT NULL, title TEXT NOT NULL, ts INTEGER NOT NULL)');
  await db.execute('CREATE INDEX IF NOT EXISTS music_fav_user ON music_fav(user_id)');
  await addCol('members', 'nick', 'TEXT');
  await addCol('guilds', 'description', 'TEXT');
  await addCol('guilds', 'icon', 'TEXT');
  // Fase 9: campanhas e chat de RPG (só acrescenta; mensagens antigas continuam iguais)
  await addCol('guilds', 'settings', 'TEXT');
  await addCol('channels', 'category', 'TEXT');
  await addCol('channels', 'announce', 'INTEGER');
  await addCol('messages', 'reply_to', 'INTEGER');
  await addCol('messages', 'meta', 'TEXT');
  await addCol('messages', 'pinned', 'INTEGER');
  await addCol('messages', 'vis', 'TEXT');
  await addCol('messages', 'whisper_id', 'INTEGER');
  await addCol('whispers', 'priv_owner', 'INTEGER'); // canal privado jogador + mestre (Bloco 7): o jogador dono do canal
  await addCol('whispers', 'priv_name', 'TEXT'); // nome do canal privado ("🔒 Lexus · Mestre")
  await addCol('messages', 'thread_of', 'INTEGER'); // tópicos: resposta dentro do tópico de uma mensagem
  await addCol('members', 'timeout_until', 'INTEGER'); // castigo: até quando a pessoa só lê
  await db.execute('CREATE INDEX IF NOT EXISTS messages_thread ON messages(thread_of)');
  await addCol('invites', 'expires', 'INTEGER');
  await addCol('invites', 'max_uses', 'INTEGER');
  await addCol('invites', 'uses', 'INTEGER');
  await addCol('invites', 'espectador', 'INTEGER'); // quem entra por ele vira Espectador
  await addCol('users', 'guest', 'INTEGER'); // conta de convidado (entrou só para assistir, sem senha)
  await addCol('users', 'status', 'TEXT');
  await addCol('users', 'avatar', 'TEXT');
  await addCol('channels', 'media', 'INTEGER');
  await addCol('channels', 'archived', 'INTEGER');
  await addCol('channels', 'allow_roles', 'TEXT');
  await addCol('channels', 'forum', 'INTEGER');
  await addCol('channels', 'slowmode', 'INTEGER');
  await addCol('channels', 'space', 'TEXT'); // espaço (grupo de abas) a que o canal pertence; a lista dos espaços fica em guilds.settings.espacos
  await addCol('channels', 'tool_off', 'INTEGER'); // ferramenta desligada: a aba some, o conteúdo fica guardado
  await addCol('channels', 'bastidores', 'INTEGER'); // canal da categoria Bastidores: só mestre e co-mestre veem
  await addCol('guilds', 'webhook', 'TEXT'); // webhook do Discord (segredo: só o servidor lê) // modo lento: segundos entre mensagens de cada pessoa // Diário: cada post tem título e tags; respostas no tópico
  // Etapa 0: sessões com validade, e-mail opcional, login com Discord, links de troca de senha, backups
  await addCol('sessions', 'last_used', 'INTEGER');
  await addCol('users', 'email', 'TEXT');
  await addCol('users', 'discord_id', 'TEXT');
  await addCol('users', 'custom_status', 'TEXT'); // status com texto ("Mestrando hoje às 20h")
  await addCol('users', 'custom_until', 'INTEGER');
  await addCol('users', 'totp_secret', 'TEXT'); // verificação em duas etapas
  await addCol('users', 'totp_on', 'INTEGER');
  await addCol('users', 'totp_rec', 'TEXT'); // hashes dos códigos de recuperação (JSON)
  await db.execute('CREATE INDEX IF NOT EXISTS messages_whisper ON messages(whisper_id, id)');
  // a voz do espaço Taverna chamava-se Taverna; agora é Chamada (só mexe nesse caso exato, uma vez)
  try {
    for (const row of await q('SELECT id, settings FROM guilds').all()) {
      let esp = []; try { esp = JSON.parse(row.settings || '{}').espacos || []; } catch { /* sem espaços */ }
      const tav = esp.find((x) => x.name === 'Taverna'); if (!tav) continue;
      const chs = await SQL.channelsOf.all(row.id);
      const velha = chs.find((c) => c.type === 'voice' && c.name === 'Taverna' && c.space === tav.id);
      if (velha && !chs.some((c) => c.name.toLowerCase() === 'chamada')) await q('UPDATE channels SET name = ? WHERE id = ?').run('Chamada', velha.id);
    }
  } catch (e) { console.error('renomear voz da Taverna', e.message); }
  // backup antes de cada atualização: quando o servidor sobe numa versão diferente da última que rodou
  try { if (await BK.beforeUpdate(VERSION)) console.log('Backup das campanhas feito antes da atualização para a versão', VERSION); } catch (e) { console.error('backup da atualização', e.message); }
  // campanhas antigas ganham os cargos prontos que faltam (só cria; não troca nem apaga nada, nem muda o cargo de ninguém)
  try {
    for (const row of await q('SELECT id, settings FROM guilds').all()) if (ehCampanha(row)) await garantirCargosProntos(row.id);
  } catch (e) { console.error('cargos prontos', e.message); }
  // campanhas antigas ganham o canal privado de cada jogador que ainda não tem (só cria; não apaga nem muda nada)
  try {
    for (const row of await q('SELECT * FROM guilds').all()) if (ehCampanha(row)) await ensurePrivados(row);
  } catch (e) { console.error('canais privados', e.message); }
  // campanhas antigas ganham a categoria Bastidores (só cria; não apaga nem muda nada)
  try {
    for (const row of await q('SELECT * FROM guilds').all()) await ensureBastidores(row);
  } catch (e) { console.error('bastidores', e.message); }
  // backup diário (guarda 7): confere a cada hora; o servidor gratuito dorme, então confere também ao acordar
  if (process.env.CALLAPP_NO_DAILY !== '1') {
    const tick = () => BK.dailyTick().catch((e) => console.error('backup diário', e.message));
    setTimeout(tick, Number(process.env.CALLAPP_DAILY_FIRST_MS) || 60000).unref(); setInterval(tick, 3600000).unref();
  }
  server.listen(PORT, () => console.log(`Servidor do OtterQuest na porta ${PORT} (banco: ${REMOTE ? 'Turso' : DB_PATH})`));
})().catch((e) => {
  console.error('Falha ao abrir o banco de dados:', e.message);
  if (REMOTE) {
    // ajuda a achar erro de cópia sem mostrar o token
    const parts = TURSO_TOKEN.split('.');
    console.error(`  banco: ${TURSO_URL}`);
    console.error(`  token: ${TURSO_TOKEN.length} caracteres, ${parts.length} partes, começa com "${TURSO_TOKEN.slice(0, 3)}"` +
      (TURSO_TOKEN.startsWith('eyJ') && parts.length === 3 ? '' : '  <-- parece errado: o token começa com eyJ e tem 2 pontos'));
  }
  process.exit(1);
});
