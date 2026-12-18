'use strict';
// Verificação em duas etapas: códigos de 6 números que mudam a cada 30 s (TOTP, RFC 6238),
// os mesmos do Google Authenticator, Authy, Microsoft Authenticator e outros. Sem biblioteca de fora.
const crypto = require('crypto');

const B32 = 'ABCDEFGHIJKLMNOPQRSTUVWXYZ234567';
function base32(buf) {
  let bits = 0, val = 0, out = '';
  for (const b of buf) { val = (val << 8) | b; bits += 8; while (bits >= 5) { out += B32[(val >>> (bits - 5)) & 31]; bits -= 5; } }
  if (bits > 0) out += B32[(val << (5 - bits)) & 31];
  return out;
}
function deBase32(s) {
  const clean = String(s).toUpperCase().replace(/[^A-Z2-7]/g, '');
  let bits = 0, val = 0; const out = [];
  for (const ch of clean) { val = (val << 5) | B32.indexOf(ch); bits += 5; if (bits >= 8) { out.push((val >>> (bits - 8)) & 255); bits -= 8; } }
  return Buffer.from(out);
}
function codigo(segredo, ms = Date.now(), digitos = 6, passo = 30) {
  const key = Buffer.isBuffer(segredo) ? segredo : deBase32(segredo);
  const buf = Buffer.alloc(8); buf.writeBigUInt64BE(BigInt(Math.floor(ms / 1000 / passo)));
  const h = crypto.createHmac('sha1', key).update(buf).digest();
  const o = h[h.length - 1] & 15;
  return String((h.readUInt32BE(o) & 0x7fffffff) % 10 ** digitos).padStart(digitos, '0');
}
// aceita o código de agora e o de 30 s antes/depois (relógio do celular um pouco errado)
function confere(segredo, cod, ms = Date.now()) {
  const c = String(cod || '').replace(/\D/g, '');
  if (c.length !== 6) return false;
  return [-1, 0, 1].some((w) => crypto.timingSafeEqual(Buffer.from(codigo(segredo, ms + w * 30000)), Buffer.from(c)));
}
const novoSegredo = () => base32(crypto.randomBytes(20));
// códigos de recuperação: 8 códigos de uso único (guardamos só o hash)
const hashRec = (c) => crypto.createHash('sha256').update(String(c).toUpperCase().replace(/[^A-Z0-9]/g, '')).digest('hex');
function novosCodigosRec() {
  const codes = Array.from({ length: 8 }, () => { const s = base32(crypto.randomBytes(6)).slice(0, 10); return s.slice(0, 5) + '-' + s.slice(5); });
  return { codes, hashes: codes.map(hashRec) };
}
module.exports = { base32, deBase32, codigo, confere, novoSegredo, hashRec, novosCodigosRec };
