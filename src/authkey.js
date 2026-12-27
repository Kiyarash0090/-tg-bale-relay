// MTProto auth-key creation for media DCs other than the account DC.
// The account session only carries an auth key for its home DC; files on
// other DCs need a key there plus auth.export/importAuthorization. Keys are
// created once and cached in the Durable Object (never leave it).
//
// Handshake follows the public MTProto documentation (req_pq_multi ->
// req_DH_params with RSA_PAD -> set_client_DH_params).

import { igeCrypt, MtUnencryptedConnection, randomBytes, sha1, sha256 } from "./mtproto.js";
import { Reader, Writer } from "./tl.js";

// Telegram server RSA public keys (public, from core.telegram.org).
const RSA_KEYS = new Map([
  ["-3414540481677951611", "e8bb3305c0b52c6cf2afdf7637313489e63e05268e5badb601af417786472e5f93b85438968e20e6729a301c0afc121bf7151f834436f7fda680847a66bf64accec78ee21c0b316f0edafe2f41908da7bd1f4a5107638eeb67040ace472a14f90d9f7c2b7def99688ba3073adb5750bb02964902a359fe745d8170e36876d4fd8a5d41b2a76cbff9a13267eb9580b2d06d10357448d20d9da2191cb5d8c93982961cdfdeda629e37f1fb09a0722027696032fe61ed663db7a37f6f263d370f69db53a0dc0a1748bdaaff6209d5645485e6e001d1953255757e4b8e42813347b11da6ab500fd0ace7e6dfa3736199ccaf9397ed0745a427dcfa6cd67bcb1acff3"],
  ["-5595554452916591101", "c8c11d635691fac091dd9489aedced2932aa8a0bcefef05fa800892d9b52ed03200865c9e97211cb2ee6c7ae96d3fb0e15aeffd66019b44a08a240cfdd2868a85e1f54d6fa5deaa041f6941ddf302690d61dc476385c2fa655142353cb4e4b59f6e5b6584db76fe8b1370263246c010c93d011014113ebdf987d093f9d37c2be48352d69a1683f8f6e6c2167983c761e3ab169fde5daaa12123fa1beab621e4da5935e9c198f82f35eae583a99386d8110ea6bd1abb0f568759f62694419ea5f69847c43462abef858b4cb5edc84e7b9226cd7bd7e183aa974a712c079dde85b9dc063b8a5c08e8f859c0ee5dcd824c7807f20153361a7f63cfd2a433a1be7f5"],
]);

const bytesToBig = (b) => b.length ? BigInt("0x" + [...b].map((x) => x.toString(16).padStart(2, "0")).join("")) : 0n;
function bigToBytes(v, len) {
  const hex = v.toString(16).padStart(len * 2, "0");
  const out = new Uint8Array(len);
  for (let i = 0; i < len; i++) out[i] = parseInt(hex.slice(i * 2, i * 2 + 2), 16);
  return out;
}
const bigToMinBytes = (v) => {
  let hex = v.toString(16);
  if (hex.length % 2) hex = "0" + hex;
  return bigToBytes(v, hex.length / 2);
};
function modPow(base, exp, mod) {
  let result = 1n;
  base %= mod;
  while (exp > 0n) {
    if (exp & 1n) result = (result * base) % mod;
    exp >>= 1n;
    base = (base * base) % mod;
  }
  return result;
}
// Pollard rho for the 64-bit pq.
function factorize(n) {
  if (n % 2n === 0n) return [2n, n / 2n];
  const gcd = (a, b) => b === 0n ? a : gcd(b, a % b);
  for (let c = 1n; ; c++) {
    let x = 2n, y = 2n, d = 1n;
    const f = (v) => (v * v + c) % n;
    while (d === 1n) {
      x = f(x); y = f(f(y));
      d = gcd(x > y ? x - y : y - x, n);
    }
    if (d !== n) return d < n / d ? [d, n / d] : [n / d, d];
  }
}
const concat = (...parts) => {
  let len = 0;
  for (const p of parts) len += p.length;
  const out = new Uint8Array(len);
  let off = 0;
  for (const p of parts) { out.set(p, off); off += p.length; }
  return out;
};

async function keyDataFromNonce(serverNonce, newNonce) {
  const [h1, h2, h3] = await Promise.all([
    sha1(concat(newNonce, serverNonce)),
    sha1(concat(serverNonce, newNonce)),
    sha1(concat(newNonce, newNonce)),
  ]);
  return {
    key: concat(h1, h2.subarray(0, 12)),
    iv: concat(h2.subarray(12, 20), h3, newNonce.subarray(0, 4)),
  };
}

/** Create a fresh auth key on `dcId`. Returns { authKey, serverSalt }. */
export async function createAuthKey(dcId) {
  const conn = await MtUnencryptedConnection.open(dcId, 25000);
  try {
  const nonce = randomBytes(16);
  const resPqData = await conn.call(
    new Writer().uint(0xbe7e8ef1).raw(nonce).result());
  const r = new Reader(resPqData);
  if (r.u32() !== 0x05162463) throw new Error("resPQ expected"); // resPQ ctor
  r.raw(16); // nonce
  const serverNonce = r.raw(16).slice();
  const pq = r.bytes();
  const fpCount = r.vectorHeader();
  let fingerprint = null, rsaN = null;
  for (let i = 0; i < fpCount; i++) {
    const fp = r.i64().toString();
    if (RSA_KEYS.has(fp)) { fingerprint = fp; rsaN = BigInt("0x" + RSA_KEYS.get(fp)); }
  }
  if (!rsaN) throw new Error("no known RSA key fingerprint");

  const pqBig = bytesToBig(pq);
  const [p, q] = factorize(pqBig);
  const newNonce = randomBytes(32);
  const inner = new Writer().uint(0xa9f55f95) // p_q_inner_data_dc
    .bytes(bigToMinBytes(pqBig)).bytes(bigToMinBytes(p)).bytes(bigToMinBytes(q))
    .raw(nonce).raw(serverNonce).raw(newNonce).int(dcId).result();

  // RSA_PAD
  let encrypted = null;
  for (let attempt = 0; attempt < 20 && !encrypted; attempt++) {
    const dataWithPadding = concat(inner, randomBytes(192 - inner.length));
    const reversed = dataWithPadding.slice().reverse();
    const tempKey = randomBytes(32);
    const hash = await sha256(concat(tempKey, dataWithPadding));
    const aesEncrypted = igeCrypt(concat(reversed, hash), tempKey, new Uint8Array(32), false);
    const tempKeyXor = tempKey.slice();
    const aesHash = await sha256(aesEncrypted);
    for (let i = 0; i < 32; i++) tempKeyXor[i] ^= aesHash[i];
    const payload = bytesToBig(concat(tempKeyXor, aesEncrypted));
    if (payload >= rsaN) continue;
    encrypted = bigToBytes(modPow(payload, 65537n, rsaN), 256);
  }
  if (!encrypted) throw new Error("RSA_PAD failed");
  const dhParamsData = await conn.call(new Writer().uint(0xd712e4be)
    .raw(nonce).raw(serverNonce)
    .bytes(bigToMinBytes(p)).bytes(bigToMinBytes(q))
    .long(fingerprint).bytes(encrypted).result());
  const dr = new Reader(dhParamsData);
  const dhCtor = dr.u32();
  if (dhCtor !== 0xd0e8075c) throw new Error(`server_DH_params failed ${dhCtor.toString(16)}`);
  dr.raw(16); dr.raw(16);
  const encryptedAnswer = dr.bytes();

  const { key, iv } = await keyDataFromNonce(serverNonce, newNonce);
  const plain = igeCrypt(encryptedAnswer, key, iv, true);
  const sr = new Reader(plain, 20); // skip sha1
  if (sr.u32() !== 0xb5890dba) throw new Error("server_DH_inner_data expected");
  sr.raw(16); sr.raw(16);
  const g = sr.i32();
  const dhPrime = bytesToBig(sr.bytes());
  const gA = bytesToBig(sr.bytes());
  if (dhPrime >> 2047n !== 1n) throw new Error("dh_prime not 2048-bit");

  // 384-bit exponent: ample security, far less CPU than a 2048-bit one.
  let b, gB;
  do {
    b = bytesToBig(randomBytes(48));
    gB = modPow(BigInt(g), b, dhPrime);
  } while (gB <= (1n << 1984n) || gB >= dhPrime - (1n << 1984n));
  const authKeyBig = modPow(gA, b, dhPrime);
  const authKey = bigToBytes(authKeyBig, 256);

  const clientInner = new Writer().uint(0x6643b654)
    .raw(nonce).raw(serverNonce).long(0).bytes(bigToMinBytes(gB)).result();
  // AES-IGE input must be a multiple of 16: SHA1 + inner + random pad.
  const clientPlain = concat(await sha1(clientInner), clientInner);
  const padLen = (16 - (clientPlain.length % 16)) % 16;
  const clientEncrypted = igeCrypt(
    padLen ? concat(clientPlain, randomBytes(padLen)) : clientPlain,
    key, iv, false);
  const dhGenData = await conn.call(new Writer().uint(0xf5045f1f)
    .raw(nonce).raw(serverNonce).bytes(clientEncrypted).result());
  const gr = new Reader(dhGenData);
  const genCtor = gr.u32();
  if (genCtor !== 0x3bcbf734) throw new Error(`dh_gen failed ${genCtor.toString(16)}`);

  const saltBytes = newNonce.slice(0, 8);
  for (let i = 0; i < 8; i++) saltBytes[i] ^= serverNonce[i];
  const serverSalt = new DataView(saltBytes.buffer).getBigInt64(0, true).toString();
  return { authKey, serverSalt };
  } finally { conn.close(); }
}
