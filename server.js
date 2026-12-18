// Iraqi Strangers - سيرفر الدردشة العشوائية المجهولة
// كل الحالة بالذاكرة فقط: لا قاعدة بيانات ولا تخزين رسائل.

const express = require('express');
const http = require('http');
const path = require('path');
const { Server } = require('socket.io');

const PORT = process.env.PORT || 3000;

// ===== إعدادات يمكنك تعديلها =====
const MAX_MESSAGE_LENGTH = 500;         // أقصى طول للرسالة
const RATE_LIMIT_COUNT = 5;             // عدد الرسائل المسموح
const RATE_LIMIT_WINDOW_MS = 4000;      // خلال هذه المدة
const REPORTS_TO_BAN = 3;               // عدد البلاغات اللي تسبب حظر مؤقت
const BAN_DURATION_MS = 60 * 60 * 1000; // مدة الحظر: ساعة
const REPORT_WINDOW_MS = 60 * 60 * 1000;
const MAX_CONNECTIONS_PER_IP = 5;       // أقصى عدد اتصالات من نفس الـ IP
const MIN_SEARCH_GAP_MS = 800;          // أقل فرق بين طلبي بحث (يمنع السبام على زر التالي)
// أضف الكلمات اللي تريد تنحجب هنا، وتتحول إلى ***
const BLOCKED_WORDS = [];
// الصور الرمزية المسموحة
const AVATARS = ['😀', '😎', '🦁', '🐯', '🦅', '🐺', '🌴', '☕', '⚽', '🎮', '🎧', '🌙'];

const app = express();
const server = http.createServer(app);
const io = new Server(server, { maxHttpBufferSize: 4 * 1024 });

app.set('trust proxy', 1);
app.disable('x-powered-by');

// ترويسات أمان
app.use((req, res, next) => {
  res.setHeader('X-Content-Type-Options', 'nosniff');
  res.setHeader('Referrer-Policy', 'no-referrer');
  res.setHeader('X-Frame-Options', 'DENY');
  res.setHeader(
    'Content-Security-Policy',
    "default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; " +
      "img-src 'self' data:; connect-src 'self' ws: wss:; frame-ancestors 'none'"
  );
  next();
});

// نقدم ملفات محددة فقط حتى ما ينكشف كود السيرفر
const send = (file, type, noCache) => (req, res) => {
  if (type) res.type(type);
  if (noCache) res.setHeader('Cache-Control', 'no-cache');
  res.sendFile(path.join(__dirname, file));
};
app.get('/', send('index.html', null, true));
app.get('/terms', send('terms.html'));
app.get('/manifest.json', send('manifest.json', 'application/manifest+json'));
app.get('/icon.svg', send('icon.svg', 'image/svg+xml'));
app.get('/sw.js', send('sw.js', 'application/javascript', true));
app.get('/health', (req, res) => res.send('ok'));

// ===== الحالة =====
const waiting = [];            // طابور الانتظار
const partners = new Map();    // socket.id -> socket الطرف الثاني
const bans = new Map();        // ip -> وقت انتهاء الحظر
const reports = new Map();     // ip -> { count, since }
const ipConnections = new Map(); // ip -> عدد الاتصالات الحالية

function getIP(socket) {
  const xff = socket.handshake.headers['x-forwarded-for'];
  if (xff) return String(xff).split(',')[0].trim();
  return socket.handshake.address;
}

function isBanned(ip) {
  const until = bans.get(ip);
  if (!until) return false;
  if (Date.now() > until) {
    bans.delete(ip);
    return false;
  }
  return true;
}

function filterText(text) {
  let out = text;
  for (const w of BLOCKED_WORDS) {
    if (!w) continue;
    const escaped = w.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
    out = out.replace(new RegExp(escaped, 'gi'), '***');
  }
  return out;
}

function cleanInterests(list) {
  if (!Array.isArray(list)) return [];
  return list
    .slice(0, 5)
    .map((s) => String(s).trim().toLowerCase().slice(0, 20))
    .filter(Boolean);
}

function cleanProfile(p) {
  const rawName = p && typeof p.name === 'string' ? p.name : '';
  // نحذف المحارف التحكمية والرموز اللي تستخدم بالحقن
  const name = rawName.replace(/[\u0000-\u001f<>]/g, '').trim().slice(0, 20);
  const avatar = p && AVATARS.includes(p.avatar) ? p.avatar : '👤';
  return { name: name ? filterText(name) : 'غريب', avatar };
}

function broadcastOnline() {
  io.emit('online', io.engine.clientsCount);
}

function removeFromQueue(socket) {
  const i = waiting.findIndex((s) => s.id === socket.id);
  if (i !== -1) waiting.splice(i, 1);
}

function leaveChat(socket, notifyPartner = true) {
  removeFromQueue(socket);
  const other = partners.get(socket.id);
  if (other) {
    partners.delete(socket.id);
    partners.delete(other.id);
    if (notifyPartner) other.emit('partner_left');
  }
}

function sharedInterests(a, b) {
  return a.filter((x) => b.includes(x));
}

function findPartner(socket) {
  leaveChat(socket, true);
  const mine = socket.data.interests || [];
  const last = socket.data.lastPartner;

  const candidates = waiting.filter(
    (o) => o.id !== socket.id && o.id !== last && o.data.lastPartner !== socket.id
  );
  let other = candidates.find((o) => sharedInterests(mine, o.data.interests || []).length > 0);
  if (!other) other = candidates[0];

  if (!other) {
    waiting.push(socket);
    socket.emit('searching');
    return;
  }

  removeFromQueue(other);
  partners.set(socket.id, other);
  partners.set(other.id, socket);
  socket.data.lastPartner = other.id;
  other.data.lastPartner = socket.id;

  const common = sharedInterests(mine, other.data.interests || []);
  socket.emit('matched', { common, partner: other.data.profile });
  other.emit('matched', { common, partner: socket.data.profile });
}

io.on('connection', (socket) => {
  const ip = getIP(socket);
  if (isBanned(ip)) {
    socket.emit('banned');
    socket.disconnect(true);
    return;
  }
  const current = ipConnections.get(ip) || 0;
  if (current >= MAX_CONNECTIONS_PER_IP) {
    socket.emit('too_many');
    socket.disconnect(true);
    return;
  }
  ipConnections.set(ip, current + 1);

  socket.data.ip = ip;
  socket.data.interests = [];
  socket.data.profile = cleanProfile(null);
  socket.data.times = [];
  socket.data.lastSearch = 0;

  broadcastOnline();

  socket.on('find', (payload) => {
    const now = Date.now();
    if (now - socket.data.lastSearch < MIN_SEARCH_GAP_MS) return;
    socket.data.lastSearch = now;
    socket.data.interests = cleanInterests(payload && payload.interests);
    socket.data.profile = cleanProfile(payload && payload.profile);
    findPartner(socket);
  });

  socket.on('message', (text) => {
    const other = partners.get(socket.id);
    if (!other || typeof text !== 'string') return;

    const now = Date.now();
    socket.data.times = socket.data.times.filter((t) => now - t < RATE_LIMIT_WINDOW_MS);
    if (socket.data.times.length >= RATE_LIMIT_COUNT) {
      socket.emit('rate_limited');
      return;
    }
    socket.data.times.push(now);

    const clean = filterText(text.trim().slice(0, MAX_MESSAGE_LENGTH));
    if (!clean) return;
    other.emit('message', clean);
  });

  socket.on('typing', (isTyping) => {
    const other = partners.get(socket.id);
    if (other) other.emit('typing', !!isTyping);
  });

  socket.on('report', () => {
    const other = partners.get(socket.id);
    if (!other) return;
    const targetIP = other.data.ip;
    const now = Date.now();
    let r = reports.get(targetIP);
    if (!r || now - r.since > REPORT_WINDOW_MS) r = { count: 0, since: now };
    r.count += 1;
    reports.set(targetIP, r);

    if (r.count >= REPORTS_TO_BAN) {
      bans.set(targetIP, now + BAN_DURATION_MS);
      other.emit('banned');
      leaveChat(other, false);
      other.disconnect(true);
    } else {
      leaveChat(socket, true);
    }
    socket.emit('reported');
  });

  socket.on('leave', () => {
    leaveChat(socket, true);
    socket.emit('left');
  });

  socket.on('disconnect', () => {
    leaveChat(socket, true);
    const n = (ipConnections.get(ip) || 1) - 1;
    if (n <= 0) ipConnections.delete(ip);
    else ipConnections.set(ip, n);
    broadcastOnline();
  });
});

// تنظيف دوري للبلاغات القديمة
setInterval(() => {
  const now = Date.now();
  for (const [ip, r] of reports) if (now - r.since > REPORT_WINDOW_MS) reports.delete(ip);
  for (const [ip, until] of bans) if (now > until) bans.delete(ip);
}, 10 * 60 * 1000).unref();

server.listen(PORT, () => console.log(`Iraqi Strangers يشتغل على المنفذ ${PORT}`));
