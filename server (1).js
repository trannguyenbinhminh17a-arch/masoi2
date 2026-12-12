/**
 * MA SÓI ONLINE — SERVER
 * Node.js + Express + Socket.IO + Redis. Server là nguồn sự thật duy nhất:
 * mọi kết quả (ai chết, ai thắng) do server tính, client chỉ gửi ý định.
 *
 * Phase: LOBBY -> NIGHT -> DAY_MORNING -> DAY_DISCUSS -> DAY_VOTE -> (HUNTER) -> CHECK_WIN -> NIGHT ... | ENDED
 *
 * Thứ tự xử lý ban đêm: Bảo vệ -> Phù thủy -> Cậu bé chăn cừu -> Sói cắn (Hiệp sĩ phản đòn)
 *   -> Sói Tiên Tri -> Sói Nguyền -> Sói Im Lặng -> Tiên Tri -> Nhà ngoại cảm
 *   -> Kẻ săn người -> Thổi sáo -> chọn thần tượng. Sau đó mới tính chết chóc.
 *
 * Chạy: npm install && npm start   (đặt REDIS_URL để giữ phòng khi F5/restart)
 */
'use strict';

const express = require('express');
const http = require('http');
const path = require('path');
const { randomUUID, randomInt } = require('crypto');
const { Server } = require('socket.io');
const Redis = require('ioredis');

// ============================================================
// 1. CẤU HÌNH
// ============================================================
const PORT = process.env.PORT || 3000;
const REDIS_URL = process.env.REDIS_URL || '';
const MAX_PLAYERS = 25;
const MIN_PLAYERS = 5;
const ROOM_TTL = 6 * 60 * 60;          // giây
const TIME = { NIGHT: 60, MORNING: 5, VOTE: 30, HUNTER: 20, CHECK: 3 };
const DEFAULT_DISCUSS = 90;

// ============================================================
// 2. 23 VAI — id trùng với index.html. score: dương có lợi cho Dân, âm có lợi cho Sói.
// ============================================================
const ROLES = {
  'soi-thuong':       { name: 'Sói Thường',        team: 'wolf',    score: -6 },
  'soi-con':          { name: 'Sói Con',           team: 'wolf',    score: -5 },
  'soi-nguyen':       { name: 'Sói Nguyền',        team: 'wolf',    score: -7 },
  'soi-tien-tri':     { name: 'Sói Tiên Tri',      team: 'wolf',    score: -8 },
  'soi-im-lang':      { name: 'Sói Im Lặng',       team: 'wolf',    score: -5 },
  'dan-lang':         { name: 'Dân Làng',          team: 'village', score: 1 },
  'tien-tri':         { name: 'Tiên Tri',          team: 'village', score: 7 },
  'phu-thuy':         { name: 'Phù Thủy',          team: 'village', score: 5 },
  'bao-ve':           { name: 'Bảo Vệ',            team: 'village', score: 4 },
  'tho-san':          { name: 'Thợ Săn',           team: 'village', score: 3 },
  'canh-sat-truong':  { name: 'Cảnh Sát Trưởng',   team: 'village', score: 2 },
  'dua-tre-hoang-da': { name: 'Đứa Trẻ Hoang Dã',  team: 'village', score: 1 },
  'cau-be-chan-cuu':  { name: 'Cậu Bé Chăn Cừu',   team: 'village', score: 2 },
  'nguoi-dua-thu':    { name: 'Người Đưa Thư',     team: 'village', score: 1 },
  'nguoi-noi-nhieu':  { name: 'Người Nói Nhiều',   team: 'village', score: 0 },
  'nguoi-thoi-ken':   { name: 'Người Thổi Kèn',    team: 'village', score: 1 },
  'nguoi-say-ruou':   { name: 'Người Say Rượu',    team: 'village', score: 0 },
  'hiep-si':          { name: 'Hiệp Sĩ',           team: 'village', score: 3 },
  'nha-ngoai-cam':    { name: 'Nhà Ngoại Cảm',     team: 'village', score: 2 },
  'thoi-sao':         { name: 'Thổi Sáo',          team: 'third',   score: -3 },
  'ke-san-nguoi':     { name: 'Kẻ Săn Người',      team: 'third',   score: -4 },
  'ke-gay-roi':       { name: 'Kẻ Gây Rối',        team: 'third',   score: 0 },
  'ke-cuong-tin':     { name: 'Kẻ Cuồng Tín',      team: 'third',   score: 0 },
};
const WOLF_UNIQUE = ['soi-con', 'soi-nguyen', 'soi-tien-tri', 'soi-im-lang'];
const THIRD_ROLES = ['thoi-sao', 'ke-san-nguoi', 'ke-gay-roi', 'ke-cuong-tin'];
const VILLAGE_SPECIAL = Object.keys(ROLES).filter(id => ROLES[id].team === 'village' && id !== 'dan-lang');
const MULTI_OK = new Set(['soi-thuong', 'dan-lang']);   // chỉ 2 vai này được nhân bản

// Số lần dùng tối đa của kỹ năng
const USES = { 'soi-tien-tri': 2, 'soi-nguyen': 1, 'soi-im-lang': 1, 'nha-ngoai-cam': 1, 'nguoi-dua-thu': 2, 'nguoi-thoi-ken': 1 };

// ============================================================
// 3. TIỆN ÍCH
// ============================================================
const now = () => Date.now();
const teamOf = p => ROLES[p.role]?.team;
const isWolf = p => teamOf(p) === 'wolf';
const isVillage = p => teamOf(p) === 'village';
const isThird = p => teamOf(p) === 'third';
const alive = room => room.players.filter(p => p.alive);
const byId = (room, id) => room.players.find(p => p.id === id);
const clamp = (v, lo, hi) => Math.min(hi, Math.max(lo, Number(v) || lo));
const pickOne = a => a[randomInt(a.length)];
function shuffle(arr) {
  const a = arr.slice();
  for (let i = a.length - 1; i > 0; i--) { const j = randomInt(i + 1); [a[i], a[j]] = [a[j], a[i]]; }
  return a;
}
function addLog(room, text, kind = 'info') {
  room.log.push({ id: randomUUID(), text, kind });
  if (room.log.length > 150) room.log.shift();
}
function note(p, text) { p.privates.push({ id: randomUUID(), text }); if (p.privates.length > 40) p.privates.shift(); }

// ============================================================
// 4. CÂN BẰNG BÀI — chọn bộ bài có tổng điểm gần 0 nhất
// ============================================================
function genDeck(n) {
  const w = Math.max(1, Math.min(Math.floor((n - 1) / 2), Math.round(n / 4)));   // số Sói
  const k = n >= 9 ? randomInt(0, Math.min(w - 1, 4) + 1) : 0;                    // Sói đặc biệt
  const deck = [];
  for (let i = 0; i < w - k; i++) deck.push('soi-thuong');
  deck.push(...shuffle(WOLF_UNIQUE).slice(0, k));
  const t = n < 8 ? 0 : n < 14 ? randomInt(0, 2) : randomInt(1, 4);               // Phe 3
  deck.push(...shuffle(THIRD_ROLES).slice(0, t));
  let pool = shuffle(VILLAGE_SPECIAL.filter(r => r !== 'tien-tri' && r !== 'bao-ve'));
  if (n >= 6) pool = ['tien-tri', 'bao-ve', ...pool];
  const s = Math.min(pool.length, n - deck.length, Math.floor(n / 3) + randomInt(0, 3));
  deck.push(...pool.slice(0, Math.max(0, s)));
  while (deck.length < n) deck.push('dan-lang');
  return deck.slice(0, n);
}
const deckScore = deck => deck.reduce((s, r) => s + ROLES[r].score, 0);
function countsOf(deck) { const c = {}; for (const r of deck) c[r] = (c[r] || 0) + 1; return c; }
function scoreOfCounts(counts) { return Object.entries(counts).reduce((s, [r, c]) => s + ROLES[r].score * c, 0); }
function balanceDeck(n) {
  let best = null;
  for (let i = 0; i < 250; i++) {
    const d = genDeck(n);
    const sc = Math.abs(deckScore(d));
    if (!best || sc < best.sc) best = { d, sc };
    if (sc <= 1) break;
  }
  return countsOf(best.d);
}
/** Kiểm tra bộ bài do host chỉnh tay. Trả về chuỗi lỗi hoặc null. */
function validateCounts(counts, n, exact) {
  let total = 0, wolves = 0;
  for (const [r, c] of Object.entries(counts)) {
    if (!ROLES[r]) return 'Vai không tồn tại.';
    if (!Number.isInteger(c) || c < 0) return 'Số lượng không hợp lệ.';
    if (c > 1 && !MULTI_OK.has(r)) return `${ROLES[r].name} chỉ được có 1 lá.`;
    total += c;
    if (ROLES[r].team === 'wolf') wolves += c;
  }
  if (total > n) return `Đang chọn ${total} lá cho ${n} người, cần bớt lá.`;
  if (exact && total !== n) return `Số lá (${total}) phải bằng số người (${n}).`;
  if (wolves < 1) return 'Phải có ít nhất 1 Sói.';
  if (wolves >= n - wolves) return 'Số Sói phải ít hơn số người còn lại.';
  return null;
}

// ============================================================
// 5. LƯU TRỮ REDIS + TIMER
// ============================================================
const redis = REDIS_URL ? new Redis(REDIS_URL) : null;
if (!redis) console.warn('Chưa có REDIS_URL: phòng sẽ mất khi server khởi động lại.');
const rooms = new Map();
const timers = new Map();

async function saveRoom(room) {
  room.updated = now();
  if (redis) await redis.set(`room:${room.code}`, JSON.stringify(room), 'EX', ROOM_TTL).catch(console.error);
}
async function loadRoom(code) {
  if (!code) return null;
  if (rooms.has(code)) return rooms.get(code);
  if (!redis) return null;
  const raw = await redis.get(`room:${code}`).catch(() => null);
  if (!raw) return null;
  const room = JSON.parse(raw);
  rooms.set(code, room);
  if (PHASE_HANDLER[room.phase]) scheduleTimer(room);   // khôi phục đồng hồ sau restart
  return room;
}
async function newCode() {
  for (let i = 0; i < 60; i++) {
    const code = String(randomInt(100000, 1000000));
    if (!(await loadRoom(code))) return code;
  }
  throw new Error('Không tạo được mã phòng');
}
function scheduleTimer(room) {
  clearTimeout(timers.get(room.code));
  const delay = Math.max(0, room.phaseEnds - now());
  timers.set(room.code, setTimeout(() => {
    timers.delete(room.code);
    const h = PHASE_HANDLER[room.phase];
    if (h) h(room);
  }, delay));
}
async function commit(room) {
  await saveRoom(room);
  for (const p of room.players) if (p.socketId) io.to(p.socketId).emit('state', viewFor(room, p.id));
}

// ============================================================
// 6. HÀNH ĐỘNG KHẢ DỤNG (server quyết định, client chỉ hiển thị)
// ============================================================
/** Danh sách hành động người chơi này làm được ngay lúc này. */
function actionsFor(room, p) {
  const out = [];
  const ph = room.phase;

  // Thợ săn đã chết vẫn được bắn
  if (ph === 'HUNTER') {
    if (room.pendingHunters.includes(p.id)) out.push({ id: 'shoot', kind: 'shoot', label: 'Bắn', need: 1, group: 'shoot' });
    return out;
  }
  if (!p.alive) return out;
  const u = p.uses;

  if (ph === 'NIGHT') {
    if (isWolf(p) && !room.wolvesDone) out.push({ id: 'bite', kind: 'night', label: 'Cắn', need: 1, group: 'bite' });
    switch (p.role) {
      case 'soi-tien-tri':
        if ((u.check || 0) < USES['soi-tien-tri']) out.push({ id: 'check', kind: 'night', label: 'Soi vai', need: 1, group: 'check', optional: true });
        break;
      case 'soi-nguyen':
        if (room.nightNo >= 2 && !u.curse) out.push({ id: 'curse', kind: 'night', label: 'Biến thành Sói', need: 1, group: 'curse', optional: true });
        break;
      case 'soi-im-lang':
        if (!u.silent) out.push({ id: 'silent', kind: 'night', label: 'Im lặng', need: 0, group: 'silent', optional: true });
        break;
      case 'tien-tri':
        out.push({ id: 'check', kind: 'night', label: 'Soi', need: 1, group: 'check' });
        break;
      case 'bao-ve':
        out.push({ id: 'protect', kind: 'night', label: 'Bảo vệ', need: 1, group: 'protect' });
        break;
      case 'phu-thuy':
        if (room.wolvesDone) {
          if (!room.witchHealUsed && room.wolfVictims.length) out.push({ id: 'heal', kind: 'night', label: 'Cứu', need: 0, group: 'witch', optional: true });
          if (!room.witchPoisonUsed) out.push({ id: 'poison', kind: 'night', label: 'Độc', need: 1, group: 'witch', optional: true });
        }
        break;
      case 'nha-ngoai-cam':
        if (!u.view && room.players.some(x => !x.alive)) out.push({ id: 'view', kind: 'night', label: 'Gọi hồn', need: 1, group: 'view', optional: true });
        break;
      case 'ke-san-nguoi':
        if (room.nightNo >= 2) out.push({ id: 'kill', kind: 'night', label: 'Săn', need: 1, group: 'kill' });
        break;
      case 'thoi-sao': {
        const free = alive(room).filter(x => x.id !== p.id && !room.charmed.includes(x.id)).length;
        if (free > 0) out.push({ id: 'charm', kind: 'night', label: 'Mê hoặc', need: Math.min(2, free), group: 'charm' });
        break;
      }
      case 'dua-tre-hoang-da':
        if (room.nightNo === 1 && !p.idol) out.push({ id: 'idol', kind: 'night', label: 'Chọn thần tượng', need: 1, group: 'idol' });
        break;
      default: break;
    }
  }
  if (ph === 'DAY_DISCUSS') {
    if (p.role === 'nguoi-dua-thu' && (u.mail || 0) < USES['nguoi-dua-thu']) out.push({ id: 'mail', kind: 'day', label: 'Gửi thư', need: 0, group: 'mail' });
    if (p.role === 'nguoi-thoi-ken' && !u.trumpet) out.push({ id: 'trumpet', kind: 'day', label: 'Thổi kèn', need: 0, group: 'trumpet' });
  }
  if (ph === 'DAY_VOTE') {
    if (p.role === 'nguoi-thoi-ken' && !u.trumpet) out.push({ id: 'trumpet', kind: 'day', label: 'Thổi kèn', need: 0, group: 'trumpet' });
    if (!p.voteMuted && !(p.role === 'nguoi-noi-nhieu' && !p.chatted)) out.push({ id: 'vote', kind: 'vote', label: 'Bỏ phiếu', need: 1, group: 'vote' });
  }
  return out;
}

/** Người này đã xong hành động ban đêm chưa? (dùng để kết thúc đêm sớm) */
function nightDone(room, p) {
  if (!p.alive || !p.online) return true;
  if (room.passed[p.id]) return true;
  if (p.role === 'phu-thuy' && !room.wolvesDone && (!room.witchHealUsed || !room.witchPoisonUsed)) return false;
  const acts = actionsFor(room, p);
  if (!acts.length) return true;
  const done = room.acts[p.id] || {};
  const groups = [...new Set(acts.map(a => a.group))];
  return groups.every(g => acts.some(a => a.group === g && done[a.id]));
}

// ============================================================
// 7. VIEW — mỗi người chỉ thấy phần của mình
// ============================================================
function viewFor(room, pid) {
  const me = byId(room, pid);
  const ended = room.phase === 'ENDED';
  const tally = {};
  for (const t of Object.values(room.votes)) tally[t] = (tally[t] || 0) + 1;
  const myTeam = me?.role ? teamOf(me) : null;

  // Thông tin người chơi biết thêm về người khác
  const tagOf = x => {
    if (!me || x.id === pid) return null;
    if (me.role && isWolf(me) && isWolf(x)) return 'wolf';
    if (me.role === 'ke-cuong-tin' && isWolf(x)) return 'wolf';
    return null;
  };
  const total = room.phase === 'NIGHT' ? TIME.NIGHT : room.phase === 'DAY_DISCUSS' ? room.settings.discussSec
    : room.phase === 'DAY_VOTE' ? TIME.VOTE : room.phase === 'HUNTER' ? TIME.HUNTER
    : room.phase === 'DAY_MORNING' ? TIME.MORNING : room.phase === 'CHECK_WIN' ? TIME.CHECK : 0;

  return {
    code: room.code, phase: room.phase, endsAt: room.phaseEnds, total, serverNow: now(),
    hostId: room.hostId, nightNo: room.nightNo, dayNo: room.dayNo,
    settings: room.settings, roles: room.roles, auto: room.auto,
    score: scoreOfCounts(room.roles),
    tally: room.phase === 'DAY_VOTE' ? tally : {},
    players: room.players.map(x => ({
      id: x.id, name: x.name, avatar: x.avatar, alive: x.alive, online: x.online,
      known: tagOf(x),
      charmed: me?.role === 'thoi-sao' ? room.charmed.includes(x.id) : false,
      role: ended ? x.role : null,
    })),
    log: room.log,
    winner: ended ? room.winner : null,
    me: me ? {
      id: me.id, role: room.phase === 'LOBBY' ? null : me.role, team: myTeam, alive: me.alive,
      privates: me.privates,
      actions: room.phase === 'LOBBY' ? [] : actionsFor(room, me),
      done: room.phase === 'NIGHT' ? nightDone(room, me) : false,
      acted: room.acts[pid] || {},
      preview: me.role === 'phu-thuy' && room.wolvesDone ? room.wolfVictims[0] || null : null,
      notChatted: me.role === 'nguoi-noi-nhieu' && room.phase === 'DAY_VOTE'
        ? alive(room).filter(x => !x.chatted && x.id !== pid).map(x => x.id) : [],
      voteMuted: !!me.voteMuted, vote: room.votes[pid] || null,
      uses: me.uses,
    } : null,
  };
}

// ============================================================
// 8. STATE MACHINE
// ============================================================
const PHASE_HANDLER = {};

function transition(room, phase, secs = 0) {
  clearTimeout(timers.get(room.code));
  timers.delete(room.code);
  room.phase = phase;
  room.phaseEnds = secs ? now() + secs * 1000 : 0;
  if (phase === 'NIGHT') {
    room.nightNo += 1;
    room.acts = {}; room.passed = {}; room.wolfBites = {};
    room.wolvesDone = false; room.wolfVictims = [];
    addLog(room, `Đêm thứ ${room.nightNo} buông xuống.`, 'phase');
  }
  if (phase === 'DAY_MORNING') {
    room.dayNo += 1;
    room.votes = {};
    for (const p of room.players) p.chatted = false;
    addLog(room, `Ngày thứ ${room.dayNo}: trời sáng.`, 'phase');
  }
  if (secs) scheduleTimer(room);
  commit(room);
}

function startGame(room) {
  const n = room.players.length;
  let deck = [];
  for (const [r, c] of Object.entries(room.roles)) for (let i = 0; i < c; i++) deck.push(r);
  deck = shuffle(deck.slice(0, n));
  room.players.forEach((p, i) => {
    Object.assign(p, {
      role: deck[i], alive: true, privates: [], uses: {}, chatted: false, voteMuted: false,
      idol: null, lastProtect: null, shepherdUsed: false, drunkUsed: false, wonByLynch: false, heir: false,
    });
  });
  // Sói biết nhau, Kẻ cuồng tín biết ai là Sói
  const wolves = room.players.filter(isWolf);
  for (const p of room.players) {
    if (isWolf(p)) note(p, `Bầy Sói: ${wolves.map(w => w.name).join(', ')}.`);
    if (p.role === 'ke-cuong-tin') note(p, `Những con Sói là: ${wolves.map(w => w.name).join(', ')}. Bạn thắng khi bị treo cổ.`);
  }
  Object.assign(room, {
    nightNo: 0, dayNo: 0, acts: {}, passed: {}, wolfBites: {}, wolfVictims: [], wolvesDone: false,
    votes: {}, pendingHunters: [], next: null, charmed: [], cubRevenge: false, silentFor: null,
    witchHealUsed: false, witchPoisonUsed: false, winner: null, checkResult: null, log: [], chat: [], wolfChat: [],
  });
  addLog(room, 'Ván bắt đầu. Hãy giữ kín vai của mình.', 'phase');
  transition(room, 'NIGHT', TIME.NIGHT);
}

// ---------- ĐÊM ----------
function validateTargets(room, p, a, targets) {
  if (!Array.isArray(targets) || targets.length !== a.need) return 'Chọn đúng số mục tiêu.';
  if (new Set(targets).size !== targets.length) return 'Mục tiêu bị trùng.';
  for (const id of targets) {
    const t = byId(room, id);
    if (!t) return 'Mục tiêu không tồn tại.';
    if (a.id === 'view') { if (t.alive) return 'Chỉ xem được người đã chết.'; continue; }
    if (a.id === 'shoot') { if (!t.alive || t.id === p.id) return 'Mục tiêu không hợp lệ.'; continue; }
    if (!t.alive) return 'Mục tiêu đã chết.';
    if (a.id === 'protect') { if (t.id === p.lastProtect) return 'Không che cùng một người hai đêm liên tiếp.'; continue; }
    if (t.id === p.id) return 'Không thể chọn chính mình.';
    if (a.id === 'bite' && isWolf(t)) return 'Không cắn đồng bọn.';
    if (a.id === 'curse' && (!isVillage(t) || t.role === 'tien-tri')) return 'Không biến được người này.';
    if (a.id === 'charm' && room.charmed.includes(t.id)) return 'Người này đã bị mê.';
  }
  return null;
}

function nightAction(room, p, { action, targets }) {
  if (room.phase !== 'NIGHT') return 'Chưa đến ban đêm.';
  if (!p.alive) return 'Bạn đã chết.';
  if (action === 'pass') { room.passed[p.id] = true; return progressNight(room); }
  const a = actionsFor(room, p).find(x => x.id === action && x.kind === 'night');
  if (!a) return 'Hành động không khả dụng.';
  const err = validateTargets(room, p, a, targets || []);
  if (err) return err;
  room.acts[p.id] = room.acts[p.id] || {};
  // Phù thủy chỉ dùng một loại bình mỗi đêm
  if (a.group === 'witch') room.acts[p.id] = { [a.id]: { targets } };
  else room.acts[p.id][a.id] = { targets };
  if (a.id === 'bite') room.wolfBites[p.id] = targets[0];
  return progressNight(room);
}

function pickVictims(room) {
  const counts = {};
  for (const t of Object.values(room.wolfBites)) counts[t] = (counts[t] || 0) + 1;
  const sorted = Object.entries(counts).sort((a, b) => b[1] - a[1]).map(e => e[0]);
  return sorted.slice(0, room.cubRevenge ? 2 : 1);
}

function progressNight(room) {
  if (room.phase !== 'NIGHT') return null;
  const wolves = room.players.filter(p => p.alive && p.online && isWolf(p));
  if (!room.wolvesDone && wolves.every(w => room.wolfBites[w.id])) {
    room.wolvesDone = true;
    room.wolfVictims = pickVictims(room);
  }
  if (room.players.every(p => nightDone(room, p))) resolveNight(room);
  else commit(room);
  return null;
}

/** NIGHT RESOLVER: xử lý đúng thứ tự đã chốt rồi mới tính chết chóc. */
function resolveNight(room) {
  if (room.phase !== 'NIGHT') return;
  if (!room.wolvesDone) { room.wolvesDone = true; room.wolfVictims = pickVictims(room); }
  const find = role => alive(room).find(p => p.role === role);
  const act = (p, id) => (p && room.acts[p.id]?.[id]) || null;
  const deaths = [];
  const protectedIds = new Set();
  const savedIds = new Set();

  // 1. Bảo vệ che
  const guard = find('bao-ve');
  const gAct = act(guard, 'protect');
  if (gAct) { protectedIds.add(gAct.targets[0]); guard.lastProtect = gAct.targets[0]; }

  // 2. Phù thủy cứu / độc (mỗi đêm chỉ một bình)
  const witch = find('phu-thuy');
  if (witch && act(witch, 'heal') && !room.witchHealUsed && room.wolfVictims[0]) {
    room.witchHealUsed = true;
    savedIds.add(room.wolfVictims[0]);
  }
  const poison = act(witch, 'poison');
  if (poison && !room.witchPoisonUsed) {
    room.witchPoisonUsed = true;
    deaths.push([poison.targets[0], 'bị đầu độc']);
  }

  // 3. Cậu bé chăn cừu: bị cắn thì hủy đòn (1 lần/ván)
  let canceled = null;
  for (const vid of room.wolfVictims) {
    const v = byId(room, vid);
    if (v && v.role === 'cau-be-chan-cuu' && !v.shepherdUsed) { v.shepherdUsed = true; canceled = vid; break; }
  }

  // 4. Sói cắn (Hiệp sĩ chỉ phản đòn khi bị cắn thành công)
  for (const vid of room.wolfVictims) {
    const v = byId(room, vid);
    if (!v || !v.alive) continue;
    if (vid === canceled || protectedIds.has(vid) || savedIds.has(vid)) continue;
    deaths.push([vid, 'bị Sói cắn']);
    if (v.role === 'hiep-si') {
      const biter = room.players.find(w => w.alive && isWolf(w) && room.wolfBites[w.id] === vid);
      if (biter) deaths.push([biter.id, 'bị Hiệp Sĩ phản đòn']);
    }
  }

  // 5. Sói Tiên Tri soi
  const ws = find('soi-tien-tri');
  const wsAct = act(ws, 'check');
  if (wsAct) {
    const t = byId(room, wsAct.targets[0]);
    ws.uses.check = (ws.uses.check || 0) + 1;
    if (t) note(ws, `${t.name} là ${ROLES[t.role].name}.`);
  }

  // 6. Sói Nguyền biến Dân thành Sói Thường
  const cursed = find('soi-nguyen');
  const cAct = act(cursed, 'curse');
  if (cAct) {
    const t = byId(room, cAct.targets[0]);
    cursed.uses.curse = 1;
    if (t && t.alive && isVillage(t) && t.role !== 'tien-tri') {
      t.role = 'soi-thuong';
      note(t, 'Bạn đã bị Sói Nguyền biến thành Sói Thường. Bầy Sói đang chờ bạn.');
    }
  }

  // 7. Sói Im Lặng kích hoạt: Tiên Tri soi trúng nó sẽ thấy "Dân"
  const silent = find('soi-im-lang');
  if (act(silent, 'silent')) { silent.uses.silent = 1; room.silentFor = silent.id; }

  // 8. Tiên Tri soi
  const seer = find('tien-tri');
  const sAct = act(seer, 'check');
  if (sAct) {
    const t = byId(room, sAct.targets[0]);
    if (t) {
      const r = room.silentFor === t.id ? 'Dân' : isWolf(t) ? 'Sói' : isThird(t) ? 'Phe Thứ 3' : 'Dân';
      note(seer, `${t.name} thuộc phe: ${r}.`);
    }
  }
  room.silentFor = null;

  // 9. Nhà ngoại cảm xem vai người đã chết
  const medium = find('nha-ngoai-cam');
  const mAct = act(medium, 'view');
  if (mAct) {
    const t = byId(room, mAct.targets[0]);
    medium.uses.view = 1;
    if (t) note(medium, `${t.name} đã từng là ${ROLES[t.role].name}.`);
  }

  // 10. Kẻ săn người giết
  const killer = find('ke-san-nguoi');
  const kAct = act(killer, 'kill');
  if (kAct && !protectedIds.has(kAct.targets[0])) deaths.push([kAct.targets[0], 'bị Kẻ Săn Người giết']);

  // 11. Thổi sáo mê hoặc (cộng dồn)
  const piper = find('thoi-sao');
  const pAct = act(piper, 'charm');
  if (pAct) for (const id of pAct.targets) if (!room.charmed.includes(id)) room.charmed.push(id);

  // 12. Đêm 1: Đứa trẻ hoang dã chọn thần tượng
  const wild = find('dua-tre-hoang-da');
  const wAct = act(wild, 'idol');
  if (wAct) { wild.idol = wAct.targets[0]; note(wild, `Thần tượng của bạn là ${nameOf(room, wild.idol)}.`); }

  // ---- Kết toán ----
  room.cubRevenge = false;                       // Sói Con chết đêm nay sẽ bật lại trong killPlayer
  room.acts = {}; room.passed = {}; room.wolfBites = {}; room.wolfVictims = []; room.wolvesDone = false;
  for (const [id, cause] of deaths) killPlayer(room, id, cause);
  goAfterDeaths(room, 'DAY_MORNING');
}
const nameOf = (room, id) => byId(room, id)?.name ?? '?';

// ---------- CHẾT & HIỆU ỨNG ----------
/** Mọi cái chết đều đi qua đây để kích hoạt hiệu ứng liên quan. */
function killPlayer(room, pid, cause) {
  const p = byId(room, pid);
  if (!p || !p.alive) return;
  p.alive = false;
  addLog(room, `${p.name} ${cause}.`, 'death');
  if (p.role === 'tho-san') room.pendingHunters.push(p.id);
  if (p.role === 'soi-con') room.cubRevenge = true;              // đêm sau Sói cắn 2 mạng
  for (const w of room.players) {
    if (w.alive && w.role === 'dua-tre-hoang-da' && w.idol === p.id) {
      w.role = 'soi-thuong';
      note(w, 'Thần tượng của bạn đã chết. Bạn trở thành Sói Thường.');
    }
  }
  if (p.role === 'canh-sat-truong') {
    const heirs = alive(room);
    if (heirs.length) { const h = pickOne(heirs); h.heir = true; note(h, 'Bạn được truyền chức Cảnh Sát Trưởng: phiếu của bạn tính 2.'); }
  }
}

function goAfterDeaths(room, next) {
  room.next = next;
  if (room.pendingHunters.length) return transition(room, 'HUNTER', TIME.HUNTER);
  return enterCheckWin(room, next);
}

// ---------- KIỂM TRA THẮNG ----------
/**
 * Thứ tự ưu tiên:
 *  A. Thắng riêng Phe 3: Kẻ Gây Rối/Kẻ Cuồng Tín bị treo; Thổi Sáo mê hết; Kẻ Săn Người sống sót cuối cùng.
 *  B. Luật chung: hết Sói -> Dân thắng; Sói >= Dân -> Sói thắng.
 */
function checkWin(room) {
  const living = alive(room);
  const lynched = room.players.find(p => isThird(p) && p.wonByLynch);
  if (lynched) return { team: 'third', ids: [lynched.id], text: `${ROLES[lynched.role].name} đã thắng!` };
  const piper = living.find(p => p.role === 'thoi-sao');
  if (piper) {
    const others = living.filter(p => p.id !== piper.id);
    if (others.length && others.every(p => room.charmed.includes(p.id))) return { team: 'third', ids: [piper.id], text: 'Thổi Sáo đã mê hoặc cả làng!' };
  }
  const killer = living.find(p => p.role === 'ke-san-nguoi');
  if (killer && living.length === 1) return { team: 'third', ids: [killer.id], text: 'Kẻ Săn Người sống sót cuối cùng!' };
  const wolves = living.filter(isWolf).length;
  const folks = living.filter(p => !isWolf(p)).length;
  if (wolves === 0) return { team: 'village', ids: living.map(p => p.id), text: 'Phe Dân thắng!' };
  if (wolves >= folks) return { team: 'wolf', ids: living.filter(isWolf).map(p => p.id), text: 'Phe Sói thắng!' };
  return null;
}
function enterCheckWin(room, next) {
  room.checkResult = checkWin(room);
  room.next = next;
  transition(room, 'CHECK_WIN', TIME.CHECK);
}
function endGame(room) {
  clearTimeout(timers.get(room.code));
  room.winner = room.checkResult;
  room.phase = 'ENDED';
  room.phaseEnds = 0;
  addLog(room, 'Trò chơi kết thúc.', 'phase');
  commit(room);
}

// ---------- VOTE ----------
function resolveVote(room) {
  const tally = {};
  for (const [vid, tid] of Object.entries(room.votes)) {
    const v = byId(room, vid), t = byId(room, tid);
    if (!v || !v.alive || !t || !t.alive || v.voteMuted) continue;
    if (v.role === 'nguoi-noi-nhieu' && !v.chatted) continue;     // Người nói nhiều không chat: mất phiếu
    tally[tid] = (tally[tid] || 0) + (v.role === 'canh-sat-truong' || v.heir ? 2 : 1);
  }
  const sorted = Object.entries(tally).sort((a, b) => b[1] - a[1]);
  const top = sorted[0];
  const tie = sorted.length > 1 && sorted[1][1] === top[1];
  if (top && !tie && top[1] * 2 > alive(room).length) {
    const t = byId(room, top[0]);
    addLog(room, `${t.name} bị dân làng treo cổ.`, 'vote');
    if (t.role === 'nguoi-say-ruou' && !t.drunkUsed) {
      t.drunkUsed = true; t.voteMuted = true;
      addLog(room, `${t.name} sống sót nhờ say rượu, nhưng mất quyền bỏ phiếu.`);
    } else {
      if (t.role === 'ke-gay-roi' || t.role === 'ke-cuong-tin') t.wonByLynch = true;
      killPlayer(room, t.id, 'đã bị treo cổ');
    }
    return goAfterDeaths(room, 'NIGHT');
  }
  addLog(room, 'Không ai bị treo cổ hôm nay.');
  return enterCheckWin(room, 'NIGHT');
}

PHASE_HANDLER.NIGHT = room => resolveNight(room);
PHASE_HANDLER.DAY_MORNING = room => transition(room, 'DAY_DISCUSS', room.settings.discussSec);
PHASE_HANDLER.DAY_DISCUSS = room => { room.votes = {}; transition(room, 'DAY_VOTE', TIME.VOTE); };
PHASE_HANDLER.DAY_VOTE = room => resolveVote(room);
PHASE_HANDLER.HUNTER = room => { room.pendingHunters = []; goAfterDeaths(room, room.next || 'NIGHT'); };
PHASE_HANDLER.CHECK_WIN = room => {
  if (room.checkResult) return endGame(room);
  if (room.next === 'NIGHT') return transition(room, 'NIGHT', TIME.NIGHT);
  return transition(room, 'DAY_MORNING', TIME.MORNING);
};

// ============================================================
// 9. SOCKET
// ============================================================
const app = express();
app.get('/health', (req, res) => res.send('ok'));
app.use('/images', express.static(path.join(__dirname, 'images')));
app.get('/', (req, res) => res.sendFile(path.join(__dirname, 'index.html')));
const server = http.createServer(app);
const io = new Server(server);

const roomOf = socket => (socket.data.code ? loadRoom(socket.data.code) : null);
const meOf = (room, socket) => (room ? byId(room, socket.data.pid) : null);
const isHost = (room, socket) => !!room && room.hostId === socket.data.pid;
const cleanName = s => String(s || '').trim().slice(0, 16) || 'Người chơi';
const cleanAvatar = a => clamp(a, 0, 24) | 0;

function targetDeckSize(room) {
  return Math.max(room.players.length, room.settings?.maxPlayers || 8);
}

function refreshAuto(room) {
  if (room.auto) room.roles = balanceDeck(targetDeckSize(room));
}

function joinOrRejoin(socket, room, pid, name, avatar) {
  let p = byId(room, pid);
  if (p) { p.online = true; p.socketId = socket.id; }
  else {
    if (room.phase !== 'LOBBY') return 'Phòng đang chơi, không vào thêm được.';
    if (room.players.length >= room.settings.maxPlayers) return 'Phòng đã đủ người.';
    p = { id: pid, name: cleanName(name), avatar: cleanAvatar(avatar), role: null, alive: true, online: true, socketId: socket.id,
      privates: [], uses: {}, chatted: false, voteMuted: false };
    room.players.push(p);
    refreshAuto(room);
  }
  socket.data.code = room.code;
  socket.data.pid = pid;
  commit(room);
  // Gửi lại lịch sử chat khi vào lại
  socket.emit('chat-history', {
    village: room.chat.slice(-80),
    wolf: isWolf(p) && room.phase !== 'LOBBY' ? room.wolfChat.slice(-80) : [],
  });
  return null;
}

io.on('connection', socket => {
  socket.data.msgs = [];

  socket.on('create-room', async ({ pid, name, avatar } = {}, cb = () => {}) => {
    if (!pid) return cb({ ok: false, error: 'Thiếu mã người chơi.' });
    try {
      const code = await newCode();
      const room = {
        code, hostId: pid, phase: 'LOBBY', phaseEnds: 0, nightNo: 0, dayNo: 0, players: [],
        settings: { maxPlayers: 8, discussSec: DEFAULT_DISCUSS }, auto: true, roles: {},
        acts: {}, passed: {}, wolfBites: {}, wolfVictims: [], wolvesDone: false, votes: {},
        pendingHunters: [], charmed: [], cubRevenge: false, next: null, winner: null, checkResult: null,
        log: [], chat: [], wolfChat: [], witchHealUsed: false, witchPoisonUsed: false, updated: now(),
      };
      rooms.set(code, room);
      const err = joinOrRejoin(socket, room, pid, name, avatar);
      cb(err ? { ok: false, error: err } : { ok: true, code });
    } catch (e) { cb({ ok: false, error: 'Không tạo được phòng.' }); }
  });

  socket.on('join-room', async ({ code, pid, name, avatar } = {}, cb = () => {}) => {
    const room = await loadRoom(String(code || '').replace(/\D/g, ''));
    if (!room) return cb({ ok: false, error: 'Không tìm thấy phòng. Kiểm tra lại mã.' });
    const err = joinOrRejoin(socket, room, pid, name, avatar);
    cb(err ? { ok: false, error: err } : { ok: true, code: room.code });
  });

  // Vào lại sau F5 / mất mạng: không bị kick, giữ nguyên tên và vai
  socket.on('reconnect-room', async ({ code, pid } = {}, cb = () => {}) => {
    const room = await loadRoom(String(code || ''));
    const p = room && byId(room, pid);
    if (!p) return cb({ ok: false, error: 'Phòng đã hết hạn hoặc bạn không còn trong phòng.' });
    joinOrRejoin(socket, room, pid, p.name, p.avatar);
    cb({ ok: true, code: room.code });
  });

  socket.on('set-config', async (d = {}, cb = () => {}) => {
    const room = await roomOf(socket);
    if (!isHost(room, socket) || room.phase !== 'LOBBY') return cb({ ok: false, error: 'Chỉ chủ phòng chỉnh được ở sảnh chờ.' });
    if (d.maxPlayers != null) {
      const m = clamp(d.maxPlayers, MIN_PLAYERS, MAX_PLAYERS);
      if (m < room.players.length) return cb({ ok: false, error: `Đang có ${room.players.length} người.` });
      room.settings.maxPlayers = m;
      refreshAuto(room);
    }
    if (d.discussSec != null) room.settings.discussSec = clamp(d.discussSec, 30, 180);
    if (d.roles) {
      const limit = Math.max(room.players.length, room.settings.maxPlayers);
      const err = validateCounts(d.roles, limit, false);
      if (err) return cb({ ok: false, error: err });
      room.roles = d.roles; room.auto = false;
    }
    cb({ ok: true });
    commit(room);
  });

  socket.on('balance-roles', async (_, cb = () => {}) => {
    const room = await roomOf(socket);
    if (!isHost(room, socket) || room.phase !== 'LOBBY') return cb({ ok: false, error: 'Chỉ chủ phòng.' });
    room.auto = true;
    refreshAuto(room);
    cb({ ok: true });
    commit(room);
  });

  socket.on('start-game', async (_, cb = () => {}) => {
    const room = await roomOf(socket);
    if (!isHost(room, socket)) return cb({ ok: false, error: 'Chỉ chủ phòng mới bắt đầu được.' });
    if (room.phase !== 'LOBBY') return cb({ ok: false, error: 'Ván đã bắt đầu.' });
    const n = room.players.length;
    if (n < MIN_PLAYERS) return cb({ ok: false, error: `Cần ít nhất ${MIN_PLAYERS} người.` });
    if (room.auto) room.roles = balanceDeck(n);
    const err = validateCounts(room.roles, n, true);
    if (err) return cb({ ok: false, error: err });
    startGame(room);
    cb({ ok: true });
  });

  socket.on('night-action', async (d = {}, cb = () => {}) => {
    const room = await roomOf(socket);
    const p = meOf(room, socket);
    if (!p) return cb({ ok: false, error: 'Không tìm thấy phòng.' });
    const err = nightAction(room, p, d);
    cb(err ? { ok: false, error: err } : { ok: true });
  });

  socket.on('vote', async ({ target } = {}, cb = () => {}) => {
    const room = await roomOf(socket);
    const p = meOf(room, socket);
    const t = room && byId(room, target);
    if (!p || room.phase !== 'DAY_VOTE' || !actionsFor(room, p).some(a => a.id === 'vote')) return cb({ ok: false, error: 'Bạn không bỏ phiếu được lúc này.' });
    if (!t || !t.alive || t.id === p.id) return cb({ ok: false, error: 'Chọn một người khác còn sống.' });
    room.votes[p.id] = t.id;
    cb({ ok: true });
    commit(room);
  });

  socket.on('shoot', async ({ target } = {}, cb = () => {}) => {
    const room = await roomOf(socket);
    const p = meOf(room, socket);
    if (!p || room.phase !== 'HUNTER' || !room.pendingHunters.includes(p.id)) return cb({ ok: false, error: 'Bạn không được bắn lúc này.' });
    const t = byId(room, target);
    if (!t || !t.alive || t.id === p.id) return cb({ ok: false, error: 'Mục tiêu không hợp lệ.' });
    room.pendingHunters = room.pendingHunters.filter(id => id !== p.id);
    killPlayer(room, t.id, 'bị Thợ Săn bắn');
    cb({ ok: true });
    goAfterDeaths(room, room.next || 'NIGHT');
  });

  // Kỹ năng ban ngày: Người đưa thư, Người thổi kèn
  socket.on('ability', async ({ action, text } = {}, cb = () => {}) => {
    const room = await roomOf(socket);
    const p = meOf(room, socket);
    if (!p) return cb({ ok: false, error: 'Không tìm thấy phòng.' });
    const a = actionsFor(room, p).find(x => x.id === action && x.kind === 'day');
    if (!a) return cb({ ok: false, error: 'Kỹ năng không khả dụng.' });
    if (action === 'mail') {
      const msg = String(text || '').trim().slice(0, 200);
      if (!msg) return cb({ ok: false, error: 'Thư trống.' });
      p.uses.mail = (p.uses.mail || 0) + 1;
      broadcastChat(room, 'village', { from: 'Thư ẩn danh', text: msg, sys: true });
      cb({ ok: true });
      return commit(room);
    }
    if (action === 'trumpet') {
      p.uses.trumpet = 1;
      room.votes = {};
      addLog(room, 'Tiếng kèn vang lên! Bỏ phiếu được làm lại.', 'vote');
      cb({ ok: true });
      return transition(room, 'DAY_VOTE', TIME.VOTE);
    }
    cb({ ok: false, error: 'Kỹ năng không khả dụng.' });
  });

  socket.on('chat', async ({ text, channel } = {}, cb = () => {}) => {
    const room = await roomOf(socket);
    const p = meOf(room, socket);
    if (!p) return;
    const msg = String(text || '').trim().slice(0, 200);
    if (!msg) return;
    const t = now();
    socket.data.msgs = socket.data.msgs.filter(x => t - x < 10000);
    if (socket.data.msgs.length >= 6) return cb({ ok: false, error: 'Nhắn chậm lại một chút.' });
    socket.data.msgs.push(t);
    if (channel === 'wolf') {
      if (room.phase === 'LOBBY' || !isWolf(p) || !p.alive) return cb({ ok: false, error: 'Bạn không có kênh Sói.' });
      broadcastChat(room, 'wolf', { from: p.name, text: msg });
    } else {
      const ok = room.phase === 'LOBBY' || room.phase === 'ENDED' || (room.phase === 'DAY_DISCUSS' && p.alive);
      if (!ok) return cb({ ok: false, error: 'Bây giờ chưa nói chuyện được.' });
      p.chatted = true;
      broadcastChat(room, 'village', { from: p.name, text: msg });
      if (p.role === 'nguoi-noi-nhieu') commit(room);
    }
    cb({ ok: true });
  });

  socket.on('back-to-lobby', async (_, cb = () => {}) => {
    const room = await roomOf(socket);
    if (!room) return cb({ ok: false });
    if (room.phase === 'ENDED') {
      room.phase = 'LOBBY'; room.winner = null; room.log = []; room.chat = []; room.wolfChat = [];
      room.players = room.players.filter(p => p.online);
      if (!byId(room, room.hostId) && room.players[0]) room.hostId = room.players[0].id;
      for (const p of room.players) { p.role = null; p.alive = true; p.privates = []; }
      refreshAuto(room);
      commit(room);
    }
    cb({ ok: true });
  });

  socket.on('leave-room', async (_, cb = () => {}) => {
    const room = await roomOf(socket);
    if (room && room.phase === 'LOBBY') {
      room.players = room.players.filter(p => p.id !== socket.data.pid);
      if (room.hostId === socket.data.pid && room.players.length) room.hostId = room.players[0].id;
      refreshAuto(room);
      commit(room);
    } else if (room) {
      const p = meOf(room, socket);
      if (p) { p.online = false; p.socketId = null; }
      if (room.phase === 'NIGHT') progressNight(room); else commit(room);
    }
    socket.data.code = null;
    cb({ ok: true });
  });

  socket.on('disconnect', () => {
    const room = rooms.get(socket.data.code);
    const p = room && byId(room, socket.data.pid);
    if (!p || p.socketId !== socket.id) return;
    p.online = false;                 // Không kick: client sẽ làm mờ người này
    p.socketId = null;
    if (room.phase === 'NIGHT') progressNight(room); else commit(room);
  });
});

/** Gửi tin chat: kênh làng cho cả phòng, kênh Sói chỉ cho Sói. */
function broadcastChat(room, channel, msg) {
  const m = { id: randomUUID(), channel, ...msg };
  const list = channel === 'wolf' ? room.wolfChat : room.chat;
  list.push(m);
  if (list.length > 150) list.shift();
  for (const p of room.players) {
    if (!p.socketId) continue;
    if (channel === 'wolf' && !isWolf(p)) continue;
    io.to(p.socketId).emit('chat-msg', m);
  }
  saveRoom(room);
}

server.listen(PORT, () => console.log(`Ma Sói chạy ở cổng ${PORT}`));

setInterval(() => {
  const cutoff = now() - ROOM_TTL * 1000;
  for (const [code, room] of rooms) {
    if (room.updated < cutoff && !room.players.some(p => p.online)) {
      clearTimeout(timers.get(code)); timers.delete(code); rooms.delete(code);
    }
  }
}, 10 * 60 * 1000);
