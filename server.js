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
    type TEXT NOT NULL CHECK (type IN ('text','voice')), position INTEGER NOT NULL, created INTEGER NOT NULL);
  CREATE INDEX IF NOT EXISTS channels_guild ON channels(guild_id);
  CREATE TABLE IF NOT EXISTS messages (
    id INTEGER PRIMARY KEY, channel_id INTEGER NOT NULL, user_id INTEGER NOT NULL,
    content TEXT NOT NULL, ts INTEGER NOT NULL, edited INTEGER);
  CREATE INDEX IF NOT EXISTS messages_channel ON messages(channel_id, id);
  CREATE TABLE IF NOT EXISTS invites (code TEXT PRIMARY KEY, guild_id INTEGER NOT NULL, creator INTEGER NOT NULL, created INTEGER NOT NULL);
`;

const rowsOf = (rs) => rs.rows.map((r) => Object.fromEntries(rs.columns.map((c, i) => [c, typeof r[i] === 'bigint' ? Number(r[i]) : r[i]])));
const q = (sql) => ({
  all: async (...args) => rowsOf(await db.execute({ sql, args })),
  get: async (...args) => rowsOf(await db.execute({ sql, args }))[0],
  run: async (...args) => { const r = await db.execute({ sql, args }); return { lastInsertRowid: Number(r.lastInsertRowid) }; },
});
const SQL = {
  userByName: q('SELECT * FROM users WHERE username = ?'),
  userById: q('SELECT id, username, display, color FROM users WHERE id = ?'),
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
  membersOf: q('SELECT u.id, u.username, u.display, u.color FROM users u JOIN members m ON m.user_id = u.id WHERE m.guild_id = ? ORDER BY m.joined'),
  memberIds: q('SELECT user_id FROM members WHERE guild_id = ?'),
  channelsOf: q('SELECT id, guild_id, name, type, position FROM channels WHERE guild_id = ? ORDER BY position, id'),
  channel: q('SELECT * FROM channels WHERE id = ?'),
  insertChannel: q('INSERT INTO channels (guild_id, name, type, position, created) VALUES (?, ?, ?, ?, ?)'),
  maxPos: q('SELECT COALESCE(MAX(position), 0) AS p FROM channels WHERE guild_id = ?'),
  renameChannel: q('UPDATE channels SET name = ? WHERE id = ?'),
  insertMessage: q('INSERT INTO messages (channel_id, user_id, content, ts) VALUES (?, ?, ?, ?)'),
  message: q('SELECT * FROM messages WHERE id = ?'),
  editMessage: q('UPDATE messages SET content = ?, edited = ? WHERE id = ?'),
  deleteMessage: q('DELETE FROM messages WHERE id = ?'),
  history: q('SELECT * FROM messages WHERE channel_id = ? AND id < ? ORDER BY id DESC LIMIT 50'),
  insertInvite: q('INSERT INTO invites (code, guild_id, creator, created) VALUES (?, ?, ?, ?)'),
  invite: q('SELECT * FROM invites WHERE code = ?'),
  inviteOf: q('SELECT code FROM invites WHERE guild_id = ? ORDER BY created DESC LIMIT 1'),
};
// apagar em cascata (feito à mão: funciona igual no arquivo local e no Turso)
const deleteChannelAll = (cid) => db.batch([
  { sql: 'DELETE FROM messages WHERE channel_id = ?', args: [cid] },
  { sql: 'DELETE FROM channels WHERE id = ?', args: [cid] },
], 'write');
const deleteGuildAll = (gid) => db.batch([
  { sql: 'DELETE FROM messages WHERE channel_id IN (SELECT id FROM channels WHERE guild_id = ?)', args: [gid] },
  { sql: 'DELETE FROM channels WHERE guild_id = ?', args: [gid] },
  { sql: 'DELETE FROM members WHERE guild_id = ?', args: [gid] },
  { sql: 'DELETE FROM invites WHERE guild_id = ?', args: [gid] },
  { sql: 'DELETE FROM guilds WHERE id = ?', args: [gid] },
], 'write');
const now = () => Date.now();

// quem é membro de cada servidor fica em memória (usado em toda mensagem enviada)
const memberCache = new Map(); // guildId -> Set<userId>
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

// ------------------------------------------------------------------ estado em memória
const userConns = new Map(); // userId -> Set<conn>
const voice = new Map();     // userId -> { conn, guildId, channelId, state }

const send = (conn, obj) => { if (conn.ws.readyState === 1) conn.ws.send(JSON.stringify(obj)); };
const toUser = (uid, ev, d) => { for (const c of userConns.get(uid) || []) send(c, { t: 'ev', ev, d }); };
const toGuild = async (gid, ev, d) => { for (const uid of await memberSet(gid)) toUser(uid, ev, d); };
const isOnline = (uid) => (userConns.get(uid)?.size || 0) > 0;
const isMember = async (gid, uid) => (await memberSet(gid)).has(uid);

async function guildPayload(g) {
  const [channels, members] = await Promise.all([SQL.channelsOf.all(g.id), SQL.membersOf.all(g.id)]);
  return {
    id: g.id, name: g.name, owner_id: g.owner_id, color: g.color, channels,
    members: members.map((u) => ({ ...u, online: isOnline(u.id) })),
    voice: [...voice.entries()].filter(([, v]) => v.guildId === g.id).map(([uid, v]) => ({ userId: uid, channelId: v.channelId, state: v.state })),
  };
}
function iceServers() {
  const ice = [{ urls: ['stun:stun.l.google.com:19302', 'stun:stun.cloudflare.com:3478'] }];
  if (process.env.TURN_URLS) ice.push({ urls: process.env.TURN_URLS.split(',').map((s) => s.trim()), username: process.env.TURN_USERNAME, credential: process.env.TURN_CREDENTIAL });
  return ice;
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
async function needChannel(conn, cid, ownerOnly) {
  const c = await SQL.channel.get(Number(cid));
  if (!c) fail('Canal não encontrado.');
  const g = await needGuild(conn, c.guild_id, ownerOnly);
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
  LOG('voice leave', uid);
}
async function kickFromVoice(uid) {
  const v = voice.get(uid);
  if (!v) return;
  await leaveVoice(uid);
  send(v.conn, { t: 'ev', ev: 'voiceKicked', d: {} });
}

// ------------------------------------------------------------------ operações
const OPS = {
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
    const token = crypto.randomBytes(32).toString('hex');
    await SQL.insertSession.run(token, id, now());
    return { token };
  },
  async login(conn, d) {
    rate(conn, 'auth', 8, 60000);
    const u = await SQL.userByName.get(String(d.username || '').trim());
    if (!u || !checkPassword(String(d.password || ''), u.pass)) fail('Usuário ou senha incorretos.');
    const token = crypto.randomBytes(32).toString('hex');
    await SQL.insertSession.run(token, u.id, now());
    return { token };
  },
  async auth(conn, d) {
    if (conn.uid) fail('Já autenticado.');
    const s = await SQL.sessionUser.get(String(d.token || ''));
    if (!s) fail('Sessão expirada. Entre de novo.');
    if (conn.ws.readyState !== 1) return {};
    conn.uid = s.user_id; conn.token = d.token;
    const firstConn = !isOnline(conn.uid);
    if (!userConns.has(conn.uid)) userConns.set(conn.uid, new Set());
    userConns.get(conn.uid).add(conn);
    const guilds = await SQL.guildsOf.all(conn.uid);
    if (firstConn) for (const g of guilds) await toGuild(g.id, 'presence', { userId: conn.uid, online: true });
    LOG('auth', conn.uid);
    return { me: await SQL.userById.get(conn.uid), guilds: await Promise.all(guilds.map(guildPayload)), ice: iceServers() };
  },
  async logout(conn) { await SQL.deleteSession.run(conn.token); return {}; },
  async updateProfile(conn, d) {
    const display = str(d.display, 1, 32, 'O apelido');
    await SQL.updateProfile.run(display, color(d.color), conn.uid);
    const me = await SQL.userById.get(conn.uid);
    for (const g of await SQL.guildsOf.all(conn.uid)) await toGuild(g.id, 'user', me);
    toUser(conn.uid, 'user', me);
    return me;
  },

  async createGuild(conn, d) {
    rate(conn, 'guild', 5, 60000);
    const name = str(d.name, 2, 50, 'O nome do servidor');
    const gid = (await SQL.insertGuild.run(name, conn.uid, color(d.color || pick()), now())).lastInsertRowid;
    await db.batch([
      { sql: 'INSERT INTO members (guild_id, user_id, joined) VALUES (?, ?, ?)', args: [gid, conn.uid, now()] },
      { sql: 'INSERT INTO channels (guild_id, name, type, position, created) VALUES (?, ?, ?, ?, ?)', args: [gid, 'geral', 'text', 1, now()] },
      { sql: 'INSERT INTO channels (guild_id, name, type, position, created) VALUES (?, ?, ?, ?, ?)', args: [gid, 'Geral', 'voice', 2, now()] },
    ], 'write');
    memberCache.delete(gid);
    const g = await guildPayload(await SQL.guild.get(gid));
    toUser(conn.uid, 'guildAdd', g);
    return g;
  },
  async joinGuild(conn, d) {
    const code = String(d.code || '').trim().replace(/^.*\//, '').toUpperCase();
    const inv = await SQL.invite.get(code);
    if (!inv) fail('Convite inválido.');
    if (await isMember(inv.guild_id, conn.uid)) fail('Você já está nesse servidor.');
    await SQL.insertMember.run(inv.guild_id, conn.uid, now());
    (await memberSet(inv.guild_id)).add(conn.uid);
    const u = await SQL.userById.get(conn.uid);
    await toGuild(inv.guild_id, 'memberAdd', { guildId: inv.guild_id, member: { ...u, online: true } });
    const g = await guildPayload(await SQL.guild.get(inv.guild_id));
    toUser(conn.uid, 'guildAdd', g);
    return g;
  },
  async leaveGuild(conn, d) {
    const g = await needGuild(conn, d.guildId);
    if (g.owner_id === conn.uid) fail('O dono não pode sair. Exclua o servidor.');
    if (voice.get(conn.uid)?.guildId === g.id) await leaveVoice(conn.uid);
    await SQL.deleteMember.run(g.id, conn.uid);
    (await memberSet(g.id)).delete(conn.uid);
    await toGuild(g.id, 'memberRemove', { guildId: g.id, userId: conn.uid });
    toUser(conn.uid, 'guildRemove', { guildId: g.id });
    return {};
  },
  async kick(conn, d) {
    const g = await needGuild(conn, d.guildId, true);
    const uid = Number(d.userId);
    if (uid === conn.uid) fail('Você não pode se expulsar.');
    if (!(await isMember(g.id, uid))) fail('Essa pessoa não está no servidor.');
    if (voice.get(uid)?.guildId === g.id) await kickFromVoice(uid);
    await SQL.deleteMember.run(g.id, uid);
    (await memberSet(g.id)).delete(uid);
    await toGuild(g.id, 'memberRemove', { guildId: g.id, userId: uid });
    toUser(uid, 'guildRemove', { guildId: g.id, kicked: true, name: g.name });
    return {};
  },
  async renameGuild(conn, d) {
    const g = await needGuild(conn, d.guildId, true);
    const name = str(d.name, 2, 50, 'O nome do servidor');
    await SQL.renameGuild.run(name, g.id);
    await toGuild(g.id, 'guildUpdate', { guildId: g.id, name });
    return {};
  },
  async deleteGuild(conn, d) {
    const g = await needGuild(conn, d.guildId, true);
    const ids = [...(await memberSet(g.id))];
    for (const [uid, v] of [...voice]) if (v.guildId === g.id) await kickFromVoice(uid);
    await deleteGuildAll(g.id);
    memberCache.delete(g.id);
    for (const uid of ids) toUser(uid, 'guildRemove', { guildId: g.id });
    return {};
  },
  async createInvite(conn, d) {
    const g = await needGuild(conn, d.guildId);
    const existing = await SQL.inviteOf.get(g.id);
    if (existing && !d.fresh) return { code: existing.code };
    const code = inviteCode();
    await SQL.insertInvite.run(code, g.id, conn.uid, now());
    return { code };
  },

  async createChannel(conn, d) {
    const g = await needGuild(conn, d.guildId, true);
    const type = d.type === 'voice' ? 'voice' : 'text';
    let name = str(d.name, 1, 50, 'O nome do canal');
    if (type === 'text') name = name.toLowerCase().replace(/\s+/g, '-');
    const pos = (await SQL.maxPos.get(g.id)).p + 1;
    const id = (await SQL.insertChannel.run(g.id, name, type, pos, now())).lastInsertRowid;
    const ch = { id, guild_id: g.id, name, type, position: pos };
    await toGuild(g.id, 'channelAdd', ch);
    return ch;
  },
  async renameChannel(conn, d) {
    const { c, g } = await needChannel(conn, d.channelId, true);
    let name = str(d.name, 1, 50, 'O nome do canal');
    if (c.type === 'text') name = name.toLowerCase().replace(/\s+/g, '-');
    await SQL.renameChannel.run(name, c.id);
    await toGuild(g.id, 'channelUpdate', { id: c.id, guild_id: g.id, name });
    return {};
  },
  async deleteChannel(conn, d) {
    const { c, g } = await needChannel(conn, d.channelId, true);
    for (const [uid, v] of [...voice]) if (v.channelId === c.id) await kickFromVoice(uid);
    await deleteChannelAll(c.id);
    await toGuild(g.id, 'channelRemove', { id: c.id, guild_id: g.id });
    return {};
  },

  async history(conn, d) {
    const { c } = await needChannel(conn, d.channelId);
    if (c.type !== 'text') fail('Esse canal não é de texto.');
    return (await SQL.history.all(c.id, Number(d.before) || Number.MAX_SAFE_INTEGER)).reverse();
  },
  async send(conn, d) {
    rate(conn, 'msg', 6, 4000);
    const { c, g } = await needChannel(conn, d.channelId);
    if (c.type !== 'text') fail('Esse canal não é de texto.');
    const content = str(d.content, 1, 2000, 'A mensagem');
    const ts = now();
    const id = (await SQL.insertMessage.run(c.id, conn.uid, content, ts)).lastInsertRowid;
    const msg = { id, channel_id: c.id, user_id: conn.uid, content, ts, edited: null, guild_id: g.id };
    await toGuild(g.id, 'message', msg);
    return msg;
  },
  async edit(conn, d) {
    const m = await SQL.message.get(Number(d.messageId));
    if (!m || m.user_id !== conn.uid) fail('Você só pode editar suas mensagens.');
    const { g } = await needChannel(conn, m.channel_id);
    const content = str(d.content, 1, 2000, 'A mensagem');
    const edited = now();
    await SQL.editMessage.run(content, edited, m.id);
    await toGuild(g.id, 'messageUpdate', { id: m.id, channel_id: m.channel_id, content, edited });
    return {};
  },
  async delete(conn, d) {
    const m = await SQL.message.get(Number(d.messageId));
    if (!m) fail('Mensagem não encontrada.');
    const { g } = await needChannel(conn, m.channel_id);
    if (m.user_id !== conn.uid && g.owner_id !== conn.uid) fail('Você não pode apagar essa mensagem.');
    await SQL.deleteMessage.run(m.id);
    await toGuild(g.id, 'messageDelete', { id: m.id, channel_id: m.channel_id });
    return {};
  },
  async typing(conn, d) {
    const { c, g } = await needChannel(conn, d.channelId);
    for (const uid of await memberSet(g.id)) if (uid !== conn.uid) toUser(uid, 'typing', { channelId: c.id, userId: conn.uid });
    return {};
  },

  async voiceJoin(conn, d) {
    const { c, g } = await needChannel(conn, d.channelId);
    if (c.type !== 'voice') fail('Esse canal não é de voz.');
    const old = voice.get(conn.uid);
    if (old) {
      if (old.conn !== conn) send(old.conn, { t: 'ev', ev: 'voiceKicked', d: { reason: 'Você entrou na voz em outro lugar.' } });
      await leaveVoice(conn.uid);
    }
    const state = sanitizeState(d.state);
    voice.set(conn.uid, { conn, guildId: g.id, channelId: c.id, state });
    await toGuild(g.id, 'voice', { userId: conn.uid, guildId: g.id, channelId: c.id, state });
    LOG('voice join', conn.uid, c.id);
    const peers = [...voice.entries()].filter(([uid, v]) => v.channelId === c.id && uid !== conn.uid).map(([uid, v]) => ({ userId: uid, state: v.state }));
    return { peers };
  },
  async voiceLeave(conn) { await leaveVoice(conn.uid, conn); return {}; },
  async voiceState(conn, d) {
    const v = voice.get(conn.uid);
    if (!v || v.conn !== conn) return {};
    v.state = sanitizeState(d.state);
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
const PUBLIC = new Set(['register', 'login', 'auth']);

// ------------------------------------------------------------------ servidor
const server = http.createServer((req, res) => {
  res.writeHead(200, { 'content-type': 'text/plain; charset=utf-8' });
  res.end('Servidor do CallApp funcionando.\n');
});
const wss = new WebSocketServer({ server, maxPayload: 256 * 1024 });

wss.on('connection', (ws) => {
  // as mensagens de cada conexão são tratadas em fila, na ordem em que chegaram
  const conn = { ws, uid: null, token: null, rate: {}, queue: Promise.resolve() };
  ws.on('message', (raw) => {
    let m;
    try { m = JSON.parse(raw); } catch { return; }
    conn.queue = conn.queue.then(() => handle(conn, m));
  });
  ws.on('close', () => {
    conn.queue = conn.queue.then(async () => {
      if (!conn.uid) return;
      await leaveVoice(conn.uid, conn);
      const set = userConns.get(conn.uid);
      if (!set) return;
      set.delete(conn);
      if (!set.size) {
        userConns.delete(conn.uid);
        for (const g of await SQL.guildsOf.all(conn.uid)) await toGuild(g.id, 'presence', { userId: conn.uid, online: false });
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
