// Servidor central do CallApp.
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
const { makeBackup } = require('./backup.js');
const dns = require('dns').promises;
const TOTP = require('./totp.js');
const net = require('net');
const VERSION = process.env.CALLAPP_VERSION || require('./package.json').version; // (CALLAPP_VERSION só nos testes)
const STARTED = Date.now();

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
  channelsOf: q('SELECT id, guild_id, name, type, position, category, announce, media, archived, allow_roles, forum, slowmode FROM channels WHERE guild_id = ? ORDER BY position, id'),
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
  if (!x || x.result) return 'Esse pedido de login venceu. Volte ao CallApp e clique de novo em "Entrar com o Discord".';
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
      if (dono && dono.id !== x.uid) { x.result = { error: 'Essa conta do Discord já está ligada a outra conta do CallApp.' }; return 'Essa conta do Discord já está ligada a outra conta do CallApp.'; }
      await q('UPDATE users SET discord_id = ? WHERE id = ?').run(did, x.uid);
      x.result = { linked: true };
      return 'Pronto! Sua conta do Discord ficou ligada ao CallApp. Pode fechar esta aba e voltar ao app.';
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
    return 'Pronto! Você entrou com o Discord. Pode fechar esta aba e voltar ao CallApp.';
  } catch (e) {
    console.error('discord', e.message);
    x.result = { error: 'Não deu para entrar com o Discord: ' + e.message };
    return 'Não deu para entrar com o Discord. Volte ao CallApp e tente de novo.';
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
      return out(200, page('Senha trocada', '<h1>Senha trocada!</h1><p>Volte ao CallApp e entre com a senha nova. Os aparelhos que estavam conectados saíram da conta.</p>'));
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

const send = (conn, obj) => { if (conn.ws.readyState === 1) conn.ws.send(JSON.stringify(obj)); };
const toUser = (uid, ev, d) => { for (const c of userConns.get(uid) || []) send(c, { t: 'ev', ev, d }); };
const toGuild = async (gid, ev, d) => { for (const uid of await memberSet(gid)) toUser(uid, ev, d); };
const isOnline = (uid) => (userConns.get(uid)?.size || 0) > 0;
const isMember = async (gid, uid) => (await memberSet(gid)).has(uid);

// ------------------------------------------------------------------ cargos e permissões (como no Discord)
const P = { MANAGE_GUILD: 1, MANAGE_CHANNELS: 2, MANAGE_ROLES: 4, KICK: 8, MANAGE_MESSAGES: 16, MANAGE_NICKS: 32, RPG_MASTER: 64, CO_MASTER: 128, SPECTATOR: 256 };
const P_ALL = 255;
const P_ROLE = 511; // bits que um cargo pode ter (inclui Espectador, que só tira poderes: qualquer mestre pode dar)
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
const chanRoles = (c) => { try { const a = c && c.allow_roles ? JSON.parse(c.allow_roles) : null; return Array.isArray(a) && a.length ? a.map(Number) : null; } catch { return null; } };
function canSeeChannelSync(g, c, uid) {
  const allow = chanRoles(c); if (!allow) return true;
  if (g.owner_id === uid || (permsSync(g, uid) & (P.MANAGE_CHANNELS | P.RPG_MASTER))) return true;
  const mine = roleCache.get(g.id)?.mr.get(uid);
  return !!mine && allow.some((r) => mine.has(r));
}
const privCache = new Map(); // channelId -> { gid, allow_roles } (só o que importa para saber quem vê)
async function chanPriv(cid) {
  cid = Number(cid);
  if (!privCache.has(cid)) { const c = await SQL.channel.get(cid); privCache.set(cid, c ? { id: c.id, guild_id: c.guild_id, allow_roles: c.allow_roles || null } : null); }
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
async function refreshChannelsFor(g, uids) {
  const chs = await SQL.channelsOf.all(g.id);
  if (!chs.some(chanRoles)) return;
  await guildRoles(g.id);
  for (const uid of uids) {
    const mine = chs.filter((c) => canSeeChannelSync(g, c, uid));
    toUser(uid, 'channelsRefresh', { guildId: g.id, channels: mine });
    const v = voice.get(uid); if (v && v.guildId === g.id && !mine.some((c) => c.id === v.channelId)) await kickFromVoice(uid);
    for (const c of chs) if (!mine.includes(c)) { const t = rpgTables.get(c.id); if (t) for (const cn of t.subs) if (cn.uid === uid) { t.subs.delete(cn); cn.rpg?.delete(c.id); } }
  }
}
async function guildPayload(g, uid) {
  const [all, members, rc, emojis] = await Promise.all([SQL.channelsOf.all(g.id), SQL.membersOf.all(g.id), guildRoles(g.id), q('SELECT id, name, data FROM emojis WHERE guild_id = ? ORDER BY name').all(g.id)]);
  const channels = uid == null ? all : all.filter((c) => canSeeChannelSync(g, c, uid));
  return {
    id: g.id, name: g.name, owner_id: g.owner_id, color: g.color, icon: g.icon || null, description: g.description || '', channels, settings: settingsOf(g),
    roles: rolesPayload(rc), emojis,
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
    const r = await fetch(x, { redirect: 'manual', signal: AbortSignal.timeout(5000), headers: { 'user-agent': 'CallApp-Previa/1.0', accept: aceitar } }).catch(() => null);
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
  await toGuild(v.guildId, 'voice', { userId: uid, guildId: v.guildId, channelId: null });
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
    t = { cid, gid: c.guild_id, ownerId: g.owner_id, docs: new Map(), subs: new Set(), dirty: new Set(), idleSince: 0 };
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
  if (!data) return true;
  const col = path.split('/')[0];
  if (col === 'secretRolls') return rpgMaster(t, conn);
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
  for (const [id, w] of Object.entries(data.paredes)) if (!(w && w.secreta)) paredes[id] = w;
  return { ...data, paredes };
}
// o token é meu: pelo campo owner ou por estar ligado a uma ficha minha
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
function rpgCheck(t, conn, path, old, data) {
  const me = String(conn.uid), master = rpgMaster(t, conn);
  const [col, id] = path.split('/');
  const deny = () => fail('Sem permissão para alterar isso na mesa.');
  switch (col) {
    case 'state':
      // L6: jogador só mexe no estado da luz para abrir/fechar uma porta que o mestre liberou
      if (!master && id === 'luz' && soAbrirPortaDeJogador(old, data)) return;
      if (!master && id !== 'init') deny(); return;
    case 'tokens': {
      if (master) return;
      // jogador: cria tokens que ficam dele; só mexe nos seus (pelo campo dono ou pela ficha dele);
      // não troca o dono, a ficha ligada nem a visibilidade; token travado só o mestre move
      if (!old) { if (!data) deny(); data.owner = me; return; }
      if (!tokenMine(t, old, me)) deny();
      if (old.locked && (!data || data.x !== old.x || data.y !== old.y || !data.locked)) deny();
      if (data && (String(data.owner ?? '') !== String(old.owner ?? '') || !!data.hidden !== !!old.hidden)) deny();
      // Bloco 2: o modo do nome no mapa ("nunca", "ao passar o mouse", "sempre") é só do mestre
      if (data && (data.nomeModo ?? null) !== (old.nomeModo ?? null)) deny();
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
      if (master) return;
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
      for (const [p, x] of t.docs) if ((p.startsWith('tokens/') || (fogMudou && p.startsWith('drawings/'))) && !vistos.has(p)) base.push({ path: p, data: x.data, v: x.v });
    }
    const list = base.map((ch) => (rpgCanRead(t, c, ch.path, ch.data) ? { ...ch, data: dadoParaQuem(t, c, ch.path, ch.data) } : { path: ch.path, data: null, v: ch.v }));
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

const RPG_OPS = {
  // rolagem pedida pela mesa (mesmo motor, rolado aqui)
  async rpgRoll(conn, d) { await rpgTable(conn, d.channelId); return rollFor(conn, d); },
  async rpgSub(conn, d) {
    const t = await rpgTable(conn, d.channelId);
    t.subs.add(conn); (conn.rpg ||= new Set()).add(t.cid);
    rpgPrune(t, 'rolls', 150); rpgPrune(t, 'secretRolls', 80);
    const docs = [];
    for (const [path, x] of t.docs) if (rpgCanRead(t, conn, path, x.data)) docs.push({ path, data: dadoParaQuem(t, conn, path, x.data), v: x.v });
    return { docs, now: now(), master: rpgMaster(t, conn) };
  },
  async rpgUnsub(conn, d) {
    const t = rpgTables.get(Number(d.channelId));
    if (t) { t.subs.delete(conn); conn.rpg?.delete(t.cid); }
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
      if (w.ifV != null && (cur ? cur.v : 0) !== w.ifV) return { conflict: true, path, data: cur ? cur.data : null, v: cur ? cur.v : 0 };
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
      changes.push({ path, data, v });
    }
    const all = [...changes, ...live];
    if (all.length) rpgBroadcast(t, all, conn, d.tag);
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
const SETTINGS_DEFAULT = { fileMaxMB: 2, totalMaxMB: 100, playerWhispers: true, mesaChat: null };
function settingsOf(g) { try { return { ...SETTINGS_DEFAULT, ...JSON.parse(g.settings || '{}') }; } catch { return { ...SETTINGS_DEFAULT }; } }
function cleanSettings(s) {
  const o = {};
  if (s.fileMaxMB != null) o.fileMaxMB = Math.max(1, Math.min(8, Math.round(+s.fileMaxMB || 2)));
  if (s.totalMaxMB != null) o.totalMaxMB = Math.max(10, Math.min(1000, Math.round(+s.totalMaxMB || 100)));
  if (s.playerWhispers != null) o.playerWhispers = !!s.playerWhispers;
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
      body: JSON.stringify({ username: ('CallApp · ' + g.name).slice(0, 80), content: textoDiscord(conteudo), allowed_mentions: { parse: [] } }) });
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
const FORUM_TAGS = ['Sessão', 'NPC', 'Lugar', 'Item', 'Regra da casa', 'Lore'];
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
  const qq = String(p?.q ?? '').trim().slice(0, 300);
  if (!qq) fail('Escreva a pergunta da enquete.');
  const opts = (Array.isArray(p.opts) ? p.opts : []).map((o) => String(o ?? '').trim().slice(0, 100)).filter(Boolean);
  if (new Set(opts.map((o) => o.toLowerCase())).size !== opts.length) fail('Há opções repetidas.');
  if (opts.length < 2 || opts.length > 10) fail('A enquete precisa de 2 a 10 opções.');
  const h = Number(p.hours) || 0;
  if (h < 0 || h > 24 * 14) fail('A enquete dura no máximo 14 dias.');
  return { q: qq, opts, multi: !!p.multi, hidden: !!p.hidden, ends: h ? now() + Math.round(h * 3600000) : null };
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
  const out = { id: m.id, q: poll.q, opts: poll.opts, multi: poll.multi, hidden: poll.hidden, ends: poll.ends, ended, visible,
    total: voters.size, mine: rows.filter((r) => r.user_id === uid).map((r) => r.opt), counts: null, who: null };
  if (visible) {
    out.counts = poll.opts.map((_, i) => rows.filter((r) => r.opt === i).length);
    out.who = poll.opts.map((_, i) => rows.filter((r) => r.opt === i).map((r) => r.user_id));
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
  if (!w || !JSON.parse(w.users).includes(conn.uid) || (w.guild_id !== 0 && !(await isMember(w.guild_id, conn.uid)))) fail('Sussurro não encontrado.');
  return w;
}
async function guildOfMessage(conn, m) {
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
    return { secret: secret.match(/.{1,4}/g).join(' '), uri: `otpauth://totp/CallApp:${encodeURIComponent(u.username)}?secret=${secret}&issuer=CallApp` };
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
    await toGuild(inv.guild_id, 'memberAdd', { guildId: inv.guild_id, member: { ...u, nick: null, roles: [...((await guildRoles(inv.guild_id)).mr.get(conn.uid) || [])], online: true } });
    const g = await guildPayload(await SQL.guild.get(inv.guild_id), conn.uid);
    toUser(conn.uid, 'guildAdd', g);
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
    const rows = await q('SELECT m.user_id, m.content, m.ts, m.meta, m.pinned, c.name AS canal FROM messages m JOIN channels c ON c.id = m.channel_id WHERE c.guild_id = ? AND m.ts >= ? AND m.vis IS NULL AND m.whisper_id IS NULL AND (c.forum IS NULL OR c.forum = 0) ORDER BY m.ts LIMIT 5000').all(g.id, desde);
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
      const ok = await webhookEnviar({ ...g, webhook: JSON.stringify(w) }, 'teste', '✅ CallApp ligado a este canal: avisos, sessões marcadas e resumos da campanha vão aparecer aqui.', true);
      if (!ok) fail('O Discord não aceitou o webhook. Confira o link (ele pode ter sido apagado no Discord).');
    }
    return { on: true, fim: url.slice(-4), avisos: w.avisos, sessoes: w.sessoes, resumos: w.resumos };
  },
  async agendaList(conn, d) {
    const g = await needGuild(conn, d.guildId);
    return { items: await agendaItems(g.id), master: await isAgendaMaster(g, conn.uid) };
  },
  async agendaSave(conn, d) {
    rate(conn, 'agenda', 20, 60000);
    const g = await needGuild(conn, d.guildId);
    if (!(await isAgendaMaster(g, conn.uid))) fail('Só o mestre marca sessões.');
    const title = String(d.title ?? '').trim().slice(0, 80);
    const description = String(d.description ?? '').trim().slice(0, 1000) || null;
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
    memberCache.delete(g.id); roleCache.delete(g.id);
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
    const type = d.type === 'voice' ? 'voice' : d.type === 'rpg' ? 'rpg' : 'text';
    let name = str(d.name, 1, 50, 'O nome do canal');
    if (type === 'text') name = name.toLowerCase().replace(/\s+/g, '-');
    const pos = (await SQL.maxPos.get(g.id)).p + 1;
    const id = (await SQL.insertChannel.run(g.id, name, type, pos, now())).lastInsertRowid;
    const media = type === 'text' && d.media ? 1 : null, forum = type === 'text' && d.forum ? 1 : null;
    // criado pelo "+" de uma categoria: já entra nela
    const category = d.category ? String(d.category).trim().slice(0, 40) || null : null;
    if (media || category || forum) await q('UPDATE channels SET media = ?, category = ?, forum = ? WHERE id = ?').run(media, category, forum, id);
    const ch = { id, guild_id: g.id, name, type, position: pos, media, category, forum };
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
    rpgTables.delete(c.id);
    await deleteChannelAll(c.id);
    privCache.delete(c.id);
    await toGuild(g.id, 'channelRemove', { id: c.id, guild_id: g.id });
    return {};
  },

  // ---------------------------------------------------------------- mensagens (Fase 9)
  async history(conn, d) {
    let rows;
    if (d.whisperId != null) { const w = await needWhisper(conn, d.whisperId); rows = await SQL.whisperHistory.all(w.id, Number(d.before) || Number.MAX_SAFE_INTEGER); }
    else {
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
      g = w.guild_id === 0 ? DMG : await SQL.guild.get(w.guild_id); wid = w.id; vis = JSON.parse(w.users);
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
    const mentions = g.dm ? [] : await findMentions(g, content);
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
    if (!settingsOf(g).playerWhispers) {
      const masters = new Set(await mastersOf(g));
      if (!users.some((u) => masters.has(u))) fail('O mestre desligou os sussurros entre jogadores. Sussurre para o mestre.');
    }
    const key = JSON.stringify(users);
    let w = await q('SELECT * FROM whispers WHERE guild_id = ? AND users = ?').get(g.id, key);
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
    const rows = await q('SELECT * FROM whispers WHERE guild_id = ?').all(g.id);
    return rows.map((w) => ({ id: w.id, guild_id: g.id, users: JSON.parse(w.users) })).filter((w) => w.users.includes(conn.uid));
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
    await toGuild(g.id, 'guildUpdate', { guildId: g.id, settings: s });
    return s;
  },
  async setChannelMeta(conn, d) {
    const { c, g } = await needChannel(conn, d.channelId);
    if (!((await perms(g, conn.uid)) & P.MANAGE_CHANNELS)) fail('Você não tem permissão para mexer nos canais.');
    const category = d.category == null ? c.category : String(d.category).trim().slice(0, 40) || null;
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
    const pub = { id: fresh.id, guild_id: g.id, name: fresh.name, type: fresh.type, position: fresh.position, category: fresh.category, announce: fresh.announce, media: fresh.media, archived: fresh.archived, allow_roles: allow };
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
    const items = Array.isArray(d.items) ? d.items : [];
    const ids = items.map((x) => Number(x?.id));
    if (ids.length !== cur.length || new Set(ids).size !== ids.length || !cur.every((c) => ids.includes(c.id))) fail('A lista de canais mudou. Abra a janela de novo.');
    const out = items.map((x, i) => ({ id: Number(x.id), position: i + 1, category: x.category ? String(x.category).trim().slice(0, 40) || null : null }));
    await db.batch(out.map((x) => ({ sql: 'UPDATE channels SET position = ?, category = ? WHERE id = ?', args: [x.position, x.category, x.id] })), 'write');
    // cada um recebe só a ordem dos canais que vê
    await guildRoles(g.id);
    const byId = new Map(cur.map((c) => [c.id, c]));
    for (const uid of await memberSet(g.id)) toUser(uid, 'channelsArranged', { guildId: g.id, items: out.filter((x) => canSeeChannelSync(g, byId.get(x.id), uid)) });
    return { items: out };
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
    voice.set(conn.uid, { conn, guildId: g.id, channelId: c.id, state });
    await toGuild(g.id, 'voice', { userId: conn.uid, guildId: g.id, channelId: c.id, state });
    LOG('voice join', conn.uid, c.id);
    const peers = [...voice.entries()].filter(([uid, v]) => v.channelId === c.id && uid !== conn.uid).map(([uid, v]) => ({ userId: uid, state: v.state }));
    return { peers, narracao: narraPayload(c.id) };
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
    v.state = await travarVoz(await SQL.guild.get(v.guildId), v.channelId, conn.uid, sanitizeState(d.state));
    await toGuild(v.guildId, 'voice', { userId: conn.uid, guildId: v.guildId, channelId: v.channelId, state: v.state });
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
      return res.end(page('CallApp', `<h1>CallApp</h1><p>${escHtml(msg)}</p>`));
    }
    // /saude: para conferir se o servidor está de pé (e acordá-lo antes da sessão)
    if (url.pathname === '/saude') {
      res.writeHead(200, { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store' });
      // backups e anexos ficam no banco (Turso), nunca no disco do Render (que é apagado ao reiniciar)
      const mb = (n) => Math.round(Number(n || 0) / 104857.6) / 10;
      let backupsMB = null, anexosMB = null;
      try { backupsMB = mb(await BK.totalBytes()); anexosMB = mb((await q('SELECT COALESCE(SUM(size), 0) AS s FROM files').get())?.s); } catch {}
      return res.end(JSON.stringify({ ok: true, versao: VERSION, banco: REMOTE ? 'turso' : 'arquivo', online: userConns.size, desde: STARTED, ultimoBackup: (await lastBackupTs()) || null, backupsMB, anexosMB }));
    }
    res.writeHead(200, { 'content-type': 'text/plain; charset=utf-8' });
    res.end('Servidor do CallApp funcionando.\n');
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
  // backup antes de cada atualização: quando o servidor sobe numa versão diferente da última que rodou
  try { if (await BK.beforeUpdate(VERSION)) console.log('Backup das campanhas feito antes da atualização para a versão', VERSION); } catch (e) { console.error('backup da atualização', e.message); }
  // backup diário (guarda 7): confere a cada hora; o servidor gratuito dorme, então confere também ao acordar
  if (process.env.CALLAPP_NO_DAILY !== '1') {
    const tick = () => BK.dailyTick().catch((e) => console.error('backup diário', e.message));
    setTimeout(tick, Number(process.env.CALLAPP_DAILY_FIRST_MS) || 60000).unref(); setInterval(tick, 3600000).unref();
  }
  server.listen(PORT, () => console.log(`Servidor do CallApp na porta ${PORT} (banco: ${REMOTE ? 'Turso' : DB_PATH})`));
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
