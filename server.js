/**
 * ENGINE MA SÓI — BƯỚC 1
 * ------------------------------------------------------------
 * Server-authoritative: mọi kết quả (ai chết, ai được cứu, ai thắng)
 * do server tính. Client chỉ gửi ý định (action) và hiển thị state.
 *
 * Phases (state machine):
 *   LOBBY -> NIGHT -> DAY_MORNING -> DAY_DISCUSS -> DAY_VOTE -> (HUNTER) -> CHECK_WIN -> NIGHT ...
 *   CHECK_WIN có thể dẫn tới ENDED.
 *
 * Thứ tự xử lý ban đêm (Night Resolver), đã chốt:
 *   1. Bảo vệ che
 *   2. Phù thủy cứu / độc
 *   3. Cậu bé chăn cừu (hủy đòn cắn)
 *   4. Sói cắn (Hiệp sĩ phản đòn nếu cắn thành công)
 *   5. Sói Tiên tri soi
 *   6. Sói Nguyền biến đổi (sau khi cắn)
 *   7. Tiên tri soi
 *   8. Nhà ngoại cảm xem vai người đã chết
 *   9. Kẻ săn người giết
 *  10. Người thổi sáo mê hoặc
 *  11. Kẻ cuồng tín chọn Thánh, Đứa trẻ chọn thần tượng (đêm 1)
 *  → Sau đó tính chết/chóc, kích hoạt hiệu ứng chết (Thợ săn, Sói Con, Thánh...)
 *
 * Lưu ý: "Sói Im Lặng" kích hoạt ban đêm, khi Tiên tri soi đúng người đó sẽ ra "Dân".
 *
 * Cách chạy: npm install && npm start  (cần biến môi trường REDIS_URL để giữ phòng khi F5/restart)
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
const ROOM_TTL = 6 * 60 * 60;          // giây, phòng tự xóa sau 6 giờ không hoạt động
const MIN_PLAYERS = 5;
const MAX_PLAYERS = 20;

// Thời gian từng phase (giây). Theo chốt: thảo luận 90s, vote 30s.
const TIME = {
  MORNING: 5,      // thông báo người chết
  DISCUSS: 90,     // thảo luận
  VOTE: 30,        // bỏ phiếu
  NIGHT: 60,       // đêm (chưa chốt trong spec, tạm 60s)
  HUNTER: 20,      // Thợ săn chọn người bắn
  CHECK_WIN: 3,    // thời gian hiển thị kiểm tra thắng thua
};

// ============================================================
// 2. ĐỊNH NGHĨA 23 VAI (id trùng tên file ảnh trong public/cards/)
// ============================================================
const ROLE_DEFS = {
  // Phe Sói (5)
  'wolf-normal':  { name: 'Sói Thường',        team: 'wolf' },
  'wolf-cub':     { name: 'Sói Con',           team: 'wolf' },
  'wolf-cursed':  { name: 'Sói Nguyền',        team: 'wolf' },
  'wolf-seer':    { name: 'Sói Tiên Tri',      team: 'wolf' },
  'wolf-silent':  { name: 'Sói Im Lặng',       team: 'wolf' },
  // Phe Dân (14)
  'villager':     { name: 'Dân Làng',          team: 'village' },
  'seer':         { name: 'Tiên Tri',          team: 'village' },
  'witch':        { name: 'Phù Thủy',          team: 'village' },
  'guardian':     { name: 'Bảo Vệ',            team: 'village' },
  'hunter':       { name: 'Thợ Săn',           team: 'village' },
  'sheriff':      { name: 'Cảnh Sát Trưởng',   team: 'village' },
  'wild-child':   { name: 'Đứa Trẻ Hoang Dã',  team: 'village' },
  'shepherd-boy': { name: 'Cậu Bé Chăn Cừu',   team: 'village' },
  'messenger':    { name: 'Người Đưa Thư',     team: 'village' },
  'talkative':    { name: 'Người Nói Nhiều',   team: 'village' },
  'trumpeter':    { name: 'Người Thổi Kèn',    team: 'village' },
  'drunkard':     { name: 'Người Say Rượu',    team: 'village' },
  'knight':       { name: 'Hiệp Sĩ',           team: 'village' },
  'medium':       { name: 'Nhà Ngoại Cảm',     team: 'village' },
  // Phe Thứ Ba (4)
  'piper':        { name: 'Người Thổi Sáo',    team: 'third' },
  'serial-killer':{ name: 'Kẻ Săn Người',      team: 'third' },
  'jester':       { name: 'Kẻ Gây Rối',        team: 'third' },
  'cultist':      { name: 'Kẻ Cuồng Tín',      team: 'third' },
};

const WOLF_UNIQUE = ['wolf-cub', 'wolf-cursed', 'wolf-seer', 'wolf-silent'];
const VILLAGE_POOL = [
  'witch', 'hunter', 'sheriff', 'wild-child', 'shepherd-boy', 'messenger',
  'talkative', 'trumpeter', 'drunkard', 'knight', 'medium',
];
const THIRD_POOL = ['piper', 'serial-killer', 'jester', 'cultist'];

// Số lần dùng tối đa của các kỹ năng (trong cả ván)
const USES = {
  'wolf-seer': 2,      // Sói Tiên Tri soi 2 lần
  'wolf-silent': 1,    // Sói Im Lặng kích hoạt 1 lần
  'wolf-cursed': 1,    // Sói Nguyền biến đổi 1 lần
  'medium': 1,         // Nhà ngoại cảm xem 1 lần
  'messenger': 2,      // Người đưa thư gửi 2 tin
  'trumpeter': 1,      // Người thổi kèn hủy vote 1 lần
};

// ============================================================
// 3. TIỆN ÍCH
// ============================================================
const now = () => Date.now();
const teamOf = p => ROLE_DEFS[p.role]?.team;
const isWolf = p => teamOf(p) === 'wolf';
const isVillage = p => teamOf(p) === 'village';
const isThird = p => teamOf(p) === 'third';
const aliveOf = room => room.players.filter(p => p.alive);
const byId = (room, id) => room.players.find(p => p.id === id);
const nameOf = (room, id) => byId(room, id)?.name ?? '?';

function shuffle(arr) {
  const a = arr.slice();
  for (let i = a.length - 1; i > 0; i--) {
    const j = randomInt(i + 1);
    [a[i], a[j]] = [a[j], a[i]];
  }
  return a;
}
const pickOne = arr => arr[randomInt(arr.length)];
const clamp = (v, lo, hi) => Math.min(hi, Math.max(lo, Number(v) || lo));

function addLog(room, text, kind = 'info') {
  room.log.push({ id: randomUUID(), text, kind });
  if (room.log.length > 200) room.log.shift();
}
function addPrivate(p, text) {
  p.privates.push(text);
  if (p.privates.length > 30) p.privates.shift();
}

// ============================================================
// 4. CÂN BẰNG BÀI — tự tạo danh sách vai theo số người
// ============================================================
/**
 * Trả về mảng role id dài đúng bằng n.
 * - Sói: 1 (<=5), 2 (6-8), 3 (9-12), 4 (13-16), 5 (17-20)
 * - Phe 3: 0 (<8), 1 (8-15), 2 (>=16)
 * - Từ 9 người: có thể có Sói đặc biệt (tối đa wolves-1)
 * - Vai Dân đặc biệt: floor(n/3)-1, luôn có Tiên Tri và Bảo Vệ khi n>=6
 */
function balanceRoles(n) {
  const wolves = n <= 5 ? 1 : n <= 8 ? 2 : n <= 12 ? 3 : n <= 16 ? 4 : 5;
  const third = n < 8 ? 0 : n < 16 ? 1 : 2;
  const list = [];

  const wolfSpecialCount = n >= 9 ? Math.min(wolves - 1, WOLF_UNIQUE.length) : 0;
  const wolfSpecials = shuffle(WOLF_UNIQUE).slice(0, wolfSpecialCount);
  for (let i = 0; i < wolves - wolfSpecials.length; i++) list.push('wolf-normal');
  list.push(...wolfSpecials);

  const villageSlots = Math.max(0, Math.floor(n / 3) - 1);
  const village = [];
  if (n >= 6 && villageSlots >= 1) village.push('seer');
  if (n >= 6 && villageSlots >= 2) village.push('guardian');
  const pool = shuffle(VILLAGE_POOL);
  while (village.length < villageSlots && pool.length) village.push(pool.pop());
  list.push(...village);

  list.push(...shuffle(THIRD_POOL).slice(0, third));
  while (list.length < n) list.push('villager');
  return shuffle(list.slice(0, n));
}

/** Kiểm tra bộ bài do host chọn tay. Trả về lỗi (string) hoặc null. */
function validateRoleCounts(counts, n) {
  let total = 0, wolves = 0;
  for (const [role, c] of Object.entries(counts)) {
    if (!ROLE_DEFS[role]) return `Không có vai ${role}.`;
    if (c < 0 || c > 10) return 'Số lượng không hợp lệ.';
    if (c > 1 && role !== 'wolf-normal' && role !== 'villager') return 'Vai này chỉ được có 1 lá.';
    total += c;
    if (ROLE_DEFS[role].team === 'wolf') wolves += c;
  }
  if (total > n) return `Đang chọn ${total} lá cho ${n} người, cần bớt lá.`;
  if (wolves < 1) return 'Phải có ít nhất 1 Sói.';
  if (wolves >= n - wolves) return 'Số Sói phải ít hơn số dân.';
  return null;
}

// ============================================================
// 5. LƯU TRỮ (Redis) + TIMER
// ============================================================
const redis = REDIS_URL ? new Redis(REDIS_URL) : null;
if (!redis) console.warn('Chưa có REDIS_URL: phòng sẽ mất khi server khởi động lại.');

const rooms = new Map();   // code -> room (bộ nhớ)
const timers = new Map();  // code -> timeout handle (không lưu xuống Redis)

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
  // Khôi phục đếm ngược sau khi server restart
  if (TIMED[room.phase]) scheduleTimer(room);
  return room;
}

async function newCode() {
  for (let tries = 0; tries < 50; tries++) {
    const code = String(randomInt(100000, 1000000)); // 6 chữ số
    if (!(await loadRoom(code))) return code;
  }
  throw new Error('Không tạo được mã phòng.');
}

function scheduleTimer(room) {
  clearTimeout(timers.get(room.code));
  const delay = Math.max(0, room.phaseEnds - now());
  timers.set(room.code, setTimeout(() => {
    timers.delete(room.code);
    const h = TIMED[room.phase];
    if (h) h(room);
  }, delay));
}

/** Gửi state riêng cho từng người chơi (bí mật vai được giữ đúng). */
function broadcast(room) {
  for (const p of room.players) {
    if (p.socketId) io.to(p.socketId).emit('state', viewFor(room, p.id));
  }
}

async function commit(room) {
  await saveRoom(room);
  broadcast(room);
}

// ============================================================
// 6. VIEW — mỗi người chỉ thấy phần của mình
// ============================================================
function viewFor(room, pid) {
  const me = byId(room, pid);
  const ended = room.phase === 'ENDED';
  const tally = {};
  for (const t of Object.values(room.votes)) tally[t] = (tally[t] || 0) + 1;

  return {
    code: room.code,
    phase: room.phase,
    phaseEnds: room.phaseEnds,
    serverNow: now(),
    nightNo: room.nightNo,
    dayNo: room.dayNo,
    hostId: room.hostId,
    max: MAX_PLAYERS,
    roles: room.roles,
    winner: room.winner,
    lynchedId: room.lynchedId,
    tally: room.phase === 'DAY_VOTE' ? tally : {},
    players: room.players.map(p => ({
      id: p.id, name: p.name, avatar: p.avatar, alive: p.alive, online: p.online,
      // Vai chỉ công khai khi ván kết thúc; người chết không lộ vai
      role: ended ? p.role : null,
    })),
    log: room.log,
    chat: room.chat.slice(-60),
    me: me ? {
      id: me.id,
      role: room.phase === 'LOBBY' ? null : me.role,
      team: me.role ? teamOf(me) : null,
      alive: me.alive,
      privates: me.privates,
      pack: isWolf(me) ? room.players.filter(isWolf).map(x => x.id) : [],
      canAct: canActNow(room, me),
      pendingAct: room.acts[me.id] || null,
      hunter: room.pendingHunters.includes(me.id),
      vote: room.votes[me.id] || null,
      voteMuted: !!me.voteMuted,
      uses: me.uses,
      witchItems: me.role === 'witch' ? { healUsed: !!room.witchHealUsed, poisonUsed: !!room.witchPoisonUsed } : null,
      preview: me.role === 'witch' && room.wolvesDone && room.wolfVictims.length ? room.wolfVictims[0] : null,
      notChatted: me.role === 'talkative' && room.phase === 'DAY_VOTE'
        ? aliveOf(room).filter(p => !p.chatted && p.id !== me.id).map(p => p.id)
        : null,
    } : null,
  };
}

// ============================================================
// 7. KHỞI TẠO VÁN & STATE MACHINE
// ============================================================
const TIMED = {};   // phase -> hàm xử lý khi hết giờ (điền bên dưới)

function transition(room, phase, secs = 0) {
  clearTimeout(timers.get(room.code));
  timers.delete(room.code);
  room.phase = phase;
  room.phaseEnds = secs ? now() + secs * 1000 : 0;
  if (phase === 'NIGHT') {
    room.nightNo += 1;
    room.acts = {};
    room.wolfBites = {};
    room.wolvesDone = false;
    room.wolfVictims = [];
    addLog(room, `Đêm thứ ${room.nightNo} buông xuống.`);
  }
  if (phase === 'DAY_MORNING') {
    room.dayNo += 1;
    room.votes = {};
    for (const p of room.players) p.chatted = false;
  }
  if (secs) scheduleTimer(room);
  commit(room);
}

function startGame(room) {
  const n = room.players.length;
  // Dùng đúng bảng vai đang hiển thị ở sảnh chờ (tự cân bằng hoặc host chọn tay).
  // Thiếu thì bù Dân Làng cho đủ n.
  let list = [];
  for (const [role, c] of Object.entries(room.roles)) for (let i = 0; i < c; i++) list.push(role);
  while (list.length < n) list.push('villager');
  list = shuffle(list.slice(0, n));
  room.players.forEach((p, i) => {
    p.role = list[i];
    p.alive = true;
    p.privates = [];
    p.lastProtect = null;
    p.chatted = false;
    p.voteMuted = false;
    p.uses = {};
    p.saint = null;
    p.idol = null;
    p.wolfCurseDone = false;
    p.shepherdUsed = false;
    p.drunkardUsed = false;
  });
  Object.assign(room, {
    nightNo: 0, dayNo: 0, acts: {}, wolfBites: {}, wolfVictims: [], wolvesDone: false,
    votes: {}, pendingHunters: [], next: null, charmed: [], cubRevenge: false,
    chat: [], log: [], winner: null, lynchedId: null,
    witchHealUsed: false, witchPoisonUsed: false, silentActive: null,
  });
  addLog(room, 'Ván bắt đầu. Hãy giữ kín vai của mình.');
  transition(room, 'NIGHT', TIME.NIGHT);
}

// ============================================================
// 8. HÀNH ĐỘNG BAN ĐÊM — kiểm tra hợp lệ rồi ghi vào room.acts
// ============================================================
/** Người này còn hành động nào trong đêm nay không? */
function canActNow(room, p) {
  if (room.phase !== 'NIGHT' || !p.alive) return false;
  const r = p.role;
  if (isWolf(p)) return room.acts[p.id] == null;
  switch (r) {
    case 'guardian': return room.acts[p.id] == null;
    case 'witch': return room.wolvesDone && (!room.witchHealUsed || !room.witchPoisonUsed) && room.acts[p.id] == null;
    case 'seer': return room.acts[p.id] == null;
    case 'wolf-seer': return (p.uses['wolf-seer'] || 0) < USES['wolf-seer'] && room.acts[p.id] == null;
    case 'wolf-silent': return (p.uses['wolf-silent'] || 0) < USES['wolf-silent'] && room.acts[p.id] == null;
    case 'wolf-cursed': return room.nightNo >= 2 && !p.wolfCurseDone && room.acts[p.id] == null;
    case 'medium': return (p.uses.medium || 0) < USES.medium && room.acts[p.id] == null
      && aliveOf(room).length < room.players.length;
    case 'serial-killer': return room.nightNo >= 2 && room.acts[p.id] == null;
    case 'piper': return room.acts[p.id] == null;
    case 'cultist': return room.nightNo === 1 && !p.saint && room.acts[p.id] == null;
    case 'wild-child': return room.nightNo === 1 && !p.idol && room.acts[p.id] == null;
    default: return false;
  }
}

function handleNightAction(room, p, { type, target, targets }) {
  if (room.phase !== 'NIGHT') return 'Chưa đến ban đêm.';
  if (!canActNow(room, p)) return 'Bạn không có hành động nào lúc này.';
  const ok = id => {
    const t = byId(room, id);
    return t && t.alive && t.id !== p.id;
  };
  const okAny = id => { const t = byId(room, id); return t && t.alive; };

  // Sói cắn: chỉ nhận một người không phải Sói
  if (isWolf(p)) {
    if (type !== 'bite' || !okAny(target) || isWolf(byId(room, target))) return 'Mục tiêu không hợp lệ.';
    room.wolfBites[p.id] = target;
    room.acts[p.id] = { type, target };
    return maybeResolveWolves(room);
  }

  switch (p.role) {
    case 'guardian': {
      if (type !== 'protect' || !okAny(target)) return 'Mục tiêu không hợp lệ.';
      if (target === p.lastProtect) return 'Không che cùng một người hai đêm liên tiếp.';
      room.acts[p.id] = { type, target };
      break;
    }
    case 'witch': {
      if (type === 'heal') {
        if (room.witchHealUsed) return 'Bạn đã dùng bình cứu.';
        room.acts[p.id] = { type };
      } else if (type === 'poison') {
        if (room.witchPoisonUsed) return 'Bạn đã dùng bình độc.';
        if (!okAny(target)) return 'Mục tiêu không hợp lệ.';
        room.acts[p.id] = { type, target };
      } else return 'Hành động không hợp lệ.';
      break;
    }
    case 'seer': {
      if (type !== 'check' || !ok(target)) return 'Mục tiêu không hợp lệ.';
      room.acts[p.id] = { type, target };
      break;
    }
    case 'wolf-seer': {
      if (type !== 'check' || !ok(target)) return 'Mục tiêu không hợp lệ.';
      room.acts[p.id] = { type, target };
      break;
    }
    case 'wolf-silent': {
      if (type !== 'activate') return 'Hành động không hợp lệ.';
      room.acts[p.id] = { type };
      break;
    }
    case 'wolf-cursed': {
      const t = byId(room, target);
      if (type !== 'curse' || !t || !t.alive || !isVillage(t) || t.role === 'seer') {
        return 'Không thể biến người này (không biến Tiên Tri, không biến Sói).';
      }
      room.acts[p.id] = { type, target };
      break;
    }
    case 'medium': {
      const t = byId(room, target);
      if (type !== 'view' || !t || t.alive) return 'Chỉ xem được vai của người đã chết.';
      room.acts[p.id] = { type, target };
      break;
    }
    case 'serial-killer': {
      if (type !== 'kill' || !ok(target)) return 'Mục tiêu không hợp lệ.';
      room.acts[p.id] = { type, target };
      break;
    }
    case 'piper': {
      const list = Array.isArray(targets) ? targets.slice(0, 3) : [];
      if (type !== 'charm' || list.length === 0 || new Set(list).size !== list.length || !list.every(ok)) {
        return 'Chọn tối đa 3 người khác nhau còn sống.';
      }
      room.acts[p.id] = { type, targets: list };
      break;
    }
    case 'cultist': {
      if (type !== 'saint' || !ok(target)) return 'Chọn một người làm Thánh.';
      room.acts[p.id] = { type, target };
      break;
    }
    case 'wild-child': {
      if (type !== 'idol' || !ok(target)) return 'Chọn một người làm thần tượng.';
      room.acts[p.id] = { type, target };
      break;
    }
    default:
      return 'Vai này không có hành động ban đêm.';
  }
  return maybeResolveNight(room);
}

/** Khi tất cả sói đã cắn (hoặc hết giờ), chốt nạn nhân. Phù thủy chỉ được hành động sau bước này. */
function maybeResolveWolves(room) {
  const wolves = room.players.filter(p => p.alive && isWolf(p));
  const liveWolves = wolves.filter(p => p.online);
  if (!room.wolvesDone && liveWolves.every(w => room.acts[w.id])) {
    room.wolvesDone = true;
    room.wolfVictims = pickVictims(room, wolves);
  }
  return maybeResolveNight(room);
}

/** Sói cắn 1 người (2 người nếu Sói Con vừa chết đêm trước). Chọn theo số phiếu. */
function pickVictims(room, wolves) {
  const counts = {};
  for (const w of wolves) {
    const t = room.wolfBites[w.id];
    if (t) counts[t] = (counts[t] || 0) + 1;
  }
  const sorted = Object.entries(counts).sort((a, b) => b[1] - a[1]);
  if (!sorted.length) return [];
  const want = room.cubRevenge ? 2 : 1;
  const result = [];
  for (const [id] of sorted) {
    if (result.length >= want) break;
    result.push(id);
  }
  return result;
}

/** Đêm kết thúc khi mọi vai có hành động đã làm xong. */
function maybeResolveNight(room) {
  if (room.phase !== 'NIGHT') return null;
  const waiting = room.players.some(p => p.alive && p.online && canActNow(room, p));
  if (!waiting) resolveNight(room);
  else commit(room);
  return null;
}

// ============================================================
// 9. NIGHT RESOLVER — tính kết quả đêm theo đúng thứ tự đã chốt
// ============================================================
function resolveNight(room) {
  if (room.phase !== 'NIGHT') return;
  const actOf = p => room.acts[p.id] || null;
  const alivePlayers = () => aliveOf(room);
  const find = role => alivePlayers().find(p => p.role === role);
  const deaths = [];           // [playerId, nguyênNhân]
  const protectedIds = new Set();
  const savedIds = new Set();  // cứu khỏi cắn (phù thủy/bảo vệ/cậu bé)
  let knightRetaliation = [];  // ghi nhận Hiệp sĩ phản đòn

  // ---- 1. Bảo vệ che ----
  const guardian = find('guardian');
  if (guardian && actOf(guardian)?.target) {
    protectedIds.add(actOf(guardian).target);
    guardian.lastProtect = actOf(guardian).target;
  }

  // ---- 2. Phù thủy cứu / độc (1 hành động/đêm, nên không dùng 2 bình cùng đêm) ----
  const witch = find('witch');
  const wAct = witch && actOf(witch);
  const victimFromWolves = room.wolfVictims[0] || null;
  if (wAct?.type === 'heal' && victimFromWolves && !room.witchHealUsed) {
    room.witchHealUsed = true;
    savedIds.add(victimFromWolves);
  }
  if (wAct?.type === 'poison' && !room.witchPoisonUsed) {
    room.witchPoisonUsed = true;
    deaths.push([wAct.target, 'bị đầu độc']);
  }

  // ---- 3. Cậu bé chăn cừu: nếu bị Sói cắn thì hủy đòn cắn (1 lần/ván) ----
  const shepherd = room.wolfVictims.map(id => byId(room, id)).find(p => p && p.role === 'shepherd-boy' && !p.shepherdUsed);
  let cancelBite = null;
  if (shepherd) {
    shepherd.shepherdUsed = true;
    cancelBite = shepherd.id;
  }

  // ---- 4. Sói cắn ----
  for (const vid of room.wolfVictims) {
    const v = byId(room, vid);
    if (!v || !v.alive) continue;
    if (vid === cancelBite || protectedIds.has(vid) || savedIds.has(vid)) continue;
    if (v.role === 'knight') {
      // Hiệp sĩ bị cắn thành công: Hiệp sĩ chết và một Sói cắn phản đòn chết cùng
      deaths.push([vid, 'bị Sói cắn']);
      const biter = room.players.find(p => p.alive && isWolf(p) && room.wolfBites[p.id] === vid);
      if (biter) knightRetaliation.push(biter.id);
      continue;
    }
    deaths.push([vid, 'bị Sói cắn']);
  }
  for (const wid of knightRetaliation) deaths.push([wid, 'bị Hiệp sĩ phản đòn']);

  // ---- 5. Sói Tiên Tri soi ----
  const wolfSeer = find('wolf-seer');
  const wsAct = wolfSeer && actOf(wolfSeer);
  if (wsAct?.type === 'check') {
    const t = byId(room, wsAct.target);
    if (t) {
      wolfSeer.uses['wolf-seer'] = (wolfSeer.uses['wolf-seer'] || 0) + 1;
      addPrivate(wolfSeer, `Vai của ${t.name} là ${ROLE_DEFS[t.role].name}.`);
    }
  }

  // ---- 6. Sói Nguyền biến đổi Dân thành Sói Thường ----
  const cursed = find('wolf-cursed');
  const cAct = cursed && actOf(cursed);
  if (cAct?.type === 'curse') {
    const t = byId(room, cAct.target);
    if (t && t.alive && isVillage(t) && t.role !== 'seer') {
      t.role = 'wolf-normal';
      cursed.wolfCurseDone = true;
      cursed.uses['wolf-cursed'] = 1;
      addPrivate(t, 'Bạn đã bị Sói Nguyền biến thành Sói Thường.');
    }
  }

  // ---- Sói Im Lặng kích hoạt (ảnh hưởng Tiên Tri đêm nay) ----
  const silent = find('wolf-silent');
  if (silent && actOf(silent)?.type === 'activate') {
    silent.uses['wolf-silent'] = 1;
    room.silentActive = silent.id;
  }

  // ---- 7. Tiên Tri soi ----
  const seer = find('seer');
  const sAct = seer && actOf(seer);
  if (sAct?.type === 'check') {
    const t = byId(room, sAct.target);
    if (t) {
      let result;
      if (room.silentActive === t.id) result = 'Dân';           // Sói Im Lặng được kích hoạt
      else if (isWolf(t)) result = 'Sói';
      else if (isThird(t)) result = 'Phe Thứ Ba';
      else result = 'Dân';
      addPrivate(seer, `${t.name} là: ${result}.`);
    }
  }
  room.silentActive = null;

  // ---- 8. Nhà ngoại cảm xem vai người đã chết ----
  const medium = find('medium');
  const mAct = medium && actOf(medium);
  if (mAct?.type === 'view') {
    const t = byId(room, mAct.target);
    if (t && !t.alive) {
      medium.uses.medium = (medium.uses.medium || 0) + 1;
      addPrivate(medium, `Vai của ${t.name} là ${ROLE_DEFS[t.role].name}.`);
    }
  }

  // ---- 9. Kẻ săn người giết ----
  const killer = find('serial-killer');
  const kAct = killer && actOf(killer);
  if (kAct?.type === 'kill') {
    const t = byId(room, kAct.target);
    if (t && t.alive && !protectedIds.has(t.id)) deaths.push([t.id, 'bị Kẻ Săn Người giết']);
  }

  // ---- 10. Người thổi sáo mê hoặc (cộng dồn) ----
  const piper = find('piper');
  const pAct = piper && actOf(piper);
  if (pAct?.type === 'charm') {
    for (const id of pAct.targets) {
      if (!room.charmed.includes(id)) room.charmed.push(id);
    }
  }

  // ---- 11. Đêm 1: Kẻ cuồng tín chọn Thánh, Đứa trẻ chọn thần tượng ----
  const cultist = find('cultist');
  const cuAct = cultist && actOf(cultist);
  if (cuAct?.type === 'saint') cultist.saint = cuAct.target;
  const wild = find('wild-child');
  const wcAct = wild && actOf(wild);
  if (wcAct?.type === 'idol') wild.idol = wcAct.target;

  // ---- Kết toán: áp dụng chết chóc và hiệu ứng liên quan ----
  // Sói Con: nếu chết đêm này hoặc bị treo, đêm sau Sói được cắn 2 mạng
  room.cubRevenge = false;
  const pendingDeaths = deaths.filter(([id]) => byId(room, id)?.alive);
  room.acts = {};
  room.wolfBites = {};
  room.wolfVictims = [];
  room.wolvesDone = false;

  addLog(room, 'Trời sáng. Đang kiểm tra đêm qua...');
  for (const [id, cause] of pendingDeaths) killPlayer(room, id, cause);
  if (room.phase === 'NIGHT') goAfterDeaths(room, 'DAY_MORNING');
}

// ============================================================
// 10. CHẾT CHÓC, HIỆU ỨNG KHI CHẾT
// ============================================================
/**
 * Hàm duy nhất giết người. Mọi cách chết đều đi qua đây để
 * kích hoạt hiệu ứng: Thợ săn bắn, Sói Con, Thánh, Thần tượng, Cảnh sát trưởng.
 */
function killPlayer(room, pid, cause) {
  const p = byId(room, pid);
  if (!p || !p.alive) return;
  p.alive = false;
  addLog(room, `${p.name} ${cause}.`, 'death');

  // Thợ săn: được bắn một người khi chết
  if (p.role === 'hunter') room.pendingHunters.push(p.id);

  // Sói Con chết: đêm sau Sói cắn 2 mạng
  if (p.role === 'wolf-cub') room.cubRevenge = true;

  // Thần tượng của Đứa trẻ hoang dã chết: Đứa trẻ thành Sói Thường
  for (const w of room.players) {
    if (w.alive && w.role === 'wild-child' && w.idol === p.id) {
      w.role = 'wolf-normal';
      addPrivate(w, `Thần tượng của bạn đã chết. Bạn trở thành Sói Thường.`);
    }
    // Thánh của Kẻ cuồng tín chết: Kẻ cuồng tín thành Sói Thường
    if (w.alive && w.role === 'cultist' && w.saint === p.id) {
      w.role = 'wolf-normal';
      addPrivate(w, `Thánh của bạn đã chết. Bạn trở thành Sói Thường.`);
    }
  }

  // Cảnh sát trưởng chết: truyền chức (tự động chọn ngẫu nhiên người sống)
  if (p.role === 'sheriff') {
    const heirs = aliveOf(room).filter(x => x.id !== p.id);
    if (heirs.length) {
      const heir = pickOne(heirs);
      heir.sheriffHeir = true;
      addPrivate(heir, 'Bạn được truyền chức Cảnh Sát Trưởng: phiếu bầu của bạn được tính 2 phiếu.');
    }
  }
}

/** Sau khi có người chết: nếu có Thợ săn thì bắn, không thì sang phase tiếp theo sau khi kiểm tra thắng. */
function goAfterDeaths(room, nextPhase) {
  if (room.pendingHunters.length) {
    room.next = nextPhase;
    return transition(room, 'HUNTER', TIME.HUNTER);
  }
  return enterCheckWin(room, nextPhase);
}

// ============================================================
// 11. CHECK WIN — kiểm tra thắng theo thứ tự ưu tiên đã chốt
// ============================================================
/**
 * Thứ tự ưu tiên:
 *  A. Thắng riêng phe Thứ Ba trước:
 *     - Kẻ gây rối bị treo cổ
 *     - Người thổi sáo mê hết người sống
 *     - Kẻ săn người sống sót cuối cùng
 *  B. Luật chung:
 *     - Sói thắng khi số Sói còn sống >= số Dân còn sống
 *     - Dân thắng khi hết Sói và hết Phe Thứ Ba
 * Trả về { winner, ids } hoặc null.
 */
function checkWin(room) {
  const living = aliveOf(room);

  // A1. Kẻ gây rối bị treo cổ
  const jester = room.players.find(p => p.role === 'jester' && p.wonByLynch);
  if (jester) return { winner: 'jester', ids: [jester.id] };

  // A2. Người thổi sáo mê hết người sống
  const piper = living.find(p => p.role === 'piper');
  if (piper) {
    const others = living.filter(p => p.id !== piper.id);
    if (others.length && others.every(p => room.charmed.includes(p.id))) {
      return { winner: 'piper', ids: [piper.id] };
    }
  }

  // A3. Kẻ săn người sống sót cuối cùng
  const killer = living.find(p => p.role === 'serial-killer');
  if (killer && living.length === 1) return { winner: 'serial-killer', ids: [killer.id] };

  // B. Luật chung
  const wolves = living.filter(isWolf).length;
  const villagers = living.filter(isVillage).length;
  const third = living.filter(isThird).length;
  if (wolves === 0 && third === 0) return { winner: 'village', ids: living.map(p => p.id) };
  if (wolves >= villagers) return { winner: 'wolf', ids: living.filter(isWolf).map(p => p.id) };
  return null;
}

/** Trạng thái CHECK_WIN: hiện kết quả kiểm tra vài giây rồi mới sang phase tiếp theo. */
function enterCheckWin(room, nextPhase) {
  const result = checkWin(room);
  transition(room, 'CHECK_WIN', TIME.CHECK_WIN);
  room.next = nextPhase;
  room.checkResult = result;
  if (result) {
    room.winner = result;
  }
  return null;
}

function endGame(room) {
  clearTimeout(timers.get(room.code));
  timers.delete(room.code);
  room.phase = 'ENDED';
  room.phaseEnds = 0;
  addLog(room, 'Trò chơi kết thúc.');
  commit(room);
}

// ============================================================
// 12. CÁC PHASE HẸN GIỜ
// ============================================================
TIMED.NIGHT = room => {
  // Hết giờ: ai chưa hành động thì coi như bỏ qua. Sói chưa cắn thì không ai chết.
  if (!room.wolvesDone) {
    room.wolvesDone = true;
    room.wolfVictims = pickVictims(room, room.players.filter(p => p.alive && isWolf(p)));
  }
  resolveNight(room);
};

TIMED.DAY_MORNING = room => transition(room, 'DAY_DISCUSS', TIME.DISCUSS);

TIMED.DAY_DISCUSS = room => transition(room, 'DAY_VOTE', TIME.VOTE);

TIMED.DAY_VOTE = room => resolveVote(room);

TIMED.HUNTER = room => {
  // Hết giờ mà Thợ săn chưa bắn: bỏ qua lượt
  room.pendingHunters = [];
  goAfterDeaths(room, room.next || 'NIGHT');
};

TIMED.CHECK_WIN = room => {
  if (room.checkResult) return endGame(room);
  transition(room, room.next || 'NIGHT', room.next === 'NIGHT' ? TIME.NIGHT : TIME.MORNING);
};

// ============================================================
// 13. VOTE — treo cổ
// ============================================================
function resolveVote(room) {
  const tally = {};
  for (const [voterId, targetId] of Object.entries(room.votes)) {
    const voter = byId(room, voterId);
    const target = byId(room, targetId);
    if (!voter || !voter.alive || !target || !target.alive) continue;
    if (voter.voteMuted) continue;
    if (voter.role === 'talkative' && !voter.chatted) continue;   // Người nói nhiều chưa chat: mất phiếu
    const weight = voter.sheriffHeir || voter.role === 'sheriff' ? 2 : 1;
    tally[targetId] = (tally[targetId] || 0) + weight;
  }
  const alive = aliveOf(room).length;
  const entries = Object.entries(tally).sort((a, b) => b[1] - a[1]);
  const top = entries[0];
  const tie = entries.length > 1 && entries[1][1] === top?.[1];

  if (top && !tie && top[1] * 2 > alive) {
    const target = byId(room, top[0]);
    room.lynchedId = target.id;
    addLog(room, `${target.name} bị dân làng đưa ra treo cổ.`, 'vote');

    // Người say rượu lần đầu bị treo: sống sót nhưng mất quyền vote
    if (target.role === 'drunkard' && !target.drunkardUsed) {
      target.drunkardUsed = true;
      target.voteMuted = true;
      addLog(room, `${target.name} may mắn sống sót, nhưng không còn được bỏ phiếu.`);
    } else {
      if (target.role === 'jester') target.wonByLynch = true;
      killPlayer(room, target.id, 'bị treo cổ');
    }
    return goAfterDeaths(room, 'NIGHT');
  }
  addLog(room, 'Không ai bị treo cổ hôm nay.');
  return enterCheckWin(room, 'NIGHT');
}

/** Người thổi kèn: hủy kết quả vote, bắt vote lại (1 lần/ván). */
function trumpetCancel(room, p) {
  if (room.phase !== 'DAY_DISCUSS' && room.phase !== 'DAY_VOTE') return 'Chỉ dùng được khi thảo luận hoặc bỏ phiếu.';
  if ((p.uses.trumpeter || 0) >= USES.trumpeter) return 'Bạn đã dùng hết lượt.';
  p.uses.trumpeter = (p.uses.trumpeter || 0) + 1;
  room.votes = {};
  addLog(room, 'Tiếng kèn vang lên! Bỏ phiếu được làm lại.');
  transition(room, 'DAY_VOTE', TIME.VOTE);
  return null;
}

// ============================================================
// 14. KẾT NỐI SOCKET + SỰ KIỆN
// ============================================================
const app = express();
app.get('/health', (req, res) => res.send('ok'));
app.get('/', (req, res) => res.sendFile(path.join(__dirname, 'public', 'index.html')));
const server = http.createServer(app);
const io = new Server(server, { cors: { origin: '*' } });

io.on('connection', socket => {
  socket.data.code = null;
  socket.data.pid = null;
  socket.data.msgTimes = [];

  // Tạo phòng
  socket.on('create_room', async ({ playerId, name, avatar } = {}, cb = () => {}) => {
    try {
      const code = await newCode();
      const room = {
        code, hostId: playerId, phase: 'LOBBY', phaseEnds: 0, nightNo: 0, dayNo: 0,
        players: [], roles: {}, customRoles: false, log: [], chat: [], acts: {}, votes: {},
        wolfBites: {}, wolfVictims: [], wolvesDone: false, pendingHunters: [], charmed: [],
        cubRevenge: false, next: null, winner: null, lynchedId: null, updated: now(),
      };
      rooms.set(code, room);
      joinOrRejoin(socket, room, playerId, name, avatar);
      cb({ ok: true, code, playerId });
    } catch (e) {
      cb({ error: 'Không tạo được phòng.' });
    }
  });

  // Vào phòng bằng mã 6 số
  socket.on('join_room', async ({ code, playerId, name, avatar } = {}, cb = () => {}) => {
    const room = await loadRoom(String(code || '').replace(/\D/g, ''));
    if (!room) return cb({ error: 'Không tìm thấy phòng. Kiểm tra lại mã.' });
    const result = joinOrRejoin(socket, room, playerId, name, avatar);
    if (result.error) return cb({ error: result.error });
    cb({ ok: true, code: room.code, playerId });
  });

  // Vào lại sau F5 hoặc mất mạng (dùng playerId lưu trong localStorage)
  socket.on('reconnect_room', async ({ code, playerId } = {}, cb = () => {}) => {
    const room = await loadRoom(String(code || ''));
    if (!room) return cb({ error: 'Phòng đã hết hạn.' });
    const p = byId(room, playerId);
    if (!p) return cb({ error: 'Bạn không còn trong phòng này.' });
    joinOrRejoin(socket, room, playerId, p.name, p.avatar);
    cb({ ok: true });
  });

  // Host chọn bài thủ công (tuỳ chọn). Không gọi thì dùng cân bằng tự động.
  socket.on('set_roles', async ({ counts } = {}, cb = () => {}) => {
    const room = await roomOf(socket);
    if (!isHost(room, socket)) return cb({ error: 'Chỉ chủ phòng.' });
    if (room.phase !== 'LOBBY') return cb({ error: 'Chỉ chỉnh bài lúc sảnh chờ.' });
    const err = validateRoleCounts(counts || {}, room.players.length);
    if (err) return cb({ error: err });
    room.roles = counts;
    room.customRoles = true;
    cb({ ok: true });
    commit(room);
  });

  // Host bấm "Cân bằng bài": tự tính theo số người
  socket.on('balance_roles', async (_, cb = () => {}) => {
    const room = await roomOf(socket);
    if (!isHost(room, socket)) return cb({ error: 'Chỉ chủ phòng.' });
    if (room.phase !== 'LOBBY') return cb({ error: 'Chỉ cân bằng lúc sảnh chờ.' });
    const list = balanceRoles(room.players.length);
    room.roles = list.reduce((acc, r) => ({ ...acc, [r]: (acc[r] || 0) + 1 }), {});
    room.customRoles = false;
    cb({ ok: true });
    commit(room);
  });

  // Bắt đầu ván (chỉ Host)
  socket.on('start_game', async (_, cb = () => {}) => {
    const room = await roomOf(socket);
    if (!isHost(room, socket)) return cb({ error: 'Chỉ chủ phòng mới bắt đầu được.' });
    if (room.phase !== 'LOBBY') return cb({ error: 'Ván đã bắt đầu.' });
    const n = room.players.length;
    if (n < MIN_PLAYERS || n > MAX_PLAYERS) return cb({ error: `Cần từ ${MIN_PLAYERS} đến ${MAX_PLAYERS} người.` });
    if (room.customRoles) {
      const err = validateRoleCounts(room.roles, n);
      if (err) return cb({ error: err });
    }
    startGame(room);
    cb({ ok: true });
  });

  // Hành động ban đêm
  socket.on('night_action', async (action = {}, cb = () => {}) => {
    const room = await roomOf(socket);
    const p = meOf(room, socket);
    if (!room || !p) return cb({ error: 'Không tìm thấy phòng.' });
    const err = handleNightAction(room, p, action);
    if (err) return cb({ error: err });
    cb({ ok: true });
  });

  // Chat: ban ngày, người còn sống. Người bị treo được nói trăn trối (phase ngắn ngay sau treo).
  socket.on('chat', async ({ text } = {}, cb = () => {}) => {
    const room = await roomOf(socket);
    const p = meOf(room, socket);
    if (!room || !p) return;
    if (room.phase !== 'DAY_DISCUSS' || !p.alive) return cb({ error: 'Chỉ nói được lúc thảo luận.' });
    const msg = String(text || '').trim().slice(0, 200);
    if (!msg) return;
    const t = now();
    socket.data.msgTimes = socket.data.msgTimes.filter(x => t - x < 10000);
    if (socket.data.msgTimes.length >= 5) return cb({ error: 'Nhắn chậm lại một chút.' });
    socket.data.msgTimes.push(t);
    p.chatted = true;
    room.chat.push({ id: randomUUID(), name: p.name, text: msg });
    if (room.chat.length > 150) room.chat.shift();
    cb({ ok: true });
    commit(room);
  });

  // Người đưa thư: gửi tin ẩn danh công khai (2 lần/ván)
  socket.on('messenger', async ({ text } = {}, cb = () => {}) => {
    const room = await roomOf(socket);
    const p = meOf(room, socket);
    if (!room || !p || p.role !== 'messenger' || !p.alive) return cb({ error: 'Không gửi được.' });
    if (room.phase !== 'DAY_DISCUSS') return cb({ error: 'Chỉ gửi được lúc thảo luận.' });
    if ((p.uses.messenger || 0) >= USES.messenger) return cb({ error: 'Bạn đã hết lượt gửi tin.' });
    const msg = String(text || '').trim().slice(0, 200);
    if (!msg) return cb({ error: 'Tin nhắn trống.' });
    p.uses.messenger = (p.uses.messenger || 0) + 1;
    room.chat.push({ id: randomUUID(), name: 'Thư ẩn danh', text: msg, anonymous: true });
    cb({ ok: true });
    commit(room);
  });

  // Người thổi kèn: hủy vote, bắt vote lại
  socket.on('trumpet', async (_, cb = () => {}) => {
    const room = await roomOf(socket);
    const p = meOf(room, socket);
    if (!room || !p || p.role !== 'trumpeter' || !p.alive) return cb({ error: 'Không dùng được.' });
    const err = trumpetCancel(room, p);
    cb(err ? { error: err } : { ok: true });
  });

  // Bỏ phiếu treo cổ
  socket.on('vote', async ({ target } = {}, cb = () => {}) => {
    const room = await roomOf(socket);
    const p = meOf(room, socket);
    if (!room || !p || room.phase !== 'DAY_VOTE' || !p.alive || p.voteMuted) return cb({ error: 'Không thể bỏ phiếu.' });
    const t = byId(room, target);
    if (!t || !t.alive || t.id === p.id) return cb({ error: 'Chọn một người khác còn sống.' });
    room.votes[p.id] = t.id;
    cb({ ok: true });
    commit(room);
  });

  // Thợ săn bắn khi chết
  socket.on('shoot', async ({ target } = {}, cb = () => {}) => {
    const room = await roomOf(socket);
    const p = meOf(room, socket);
    if (!room || !p || room.phase !== 'HUNTER' || !room.pendingHunters.includes(p.id)) {
      return cb({ error: 'Bạn không có quyền bắn lúc này.' });
    }
    const t = byId(room, target);
    if (!t || !t.alive || t.id === p.id) return cb({ error: 'Mục tiêu không hợp lệ.' });
    room.pendingHunters = room.pendingHunters.filter(id => id !== p.id);
    addLog(room, `Thợ săn bắn một người.`, 'death');
    killPlayer(room, t.id, 'bị Thợ săn bắn');
    cb({ ok: true });
    goAfterDeaths(room, room.next || 'NIGHT');
  });

  // Rời phòng (chỉ khi còn ở sảnh chờ; trong ván thì chỉ đánh dấu offline)
  socket.on('leave_room', async (_, cb = () => {}) => {
    const room = await roomOf(socket);
    if (room && room.phase === 'LOBBY') {
      room.players = room.players.filter(p => p.id !== socket.data.pid);
      if (room.hostId === socket.data.pid && room.players.length) room.hostId = room.players[0].id;
      await commit(room);
    }
    socket.data.code = null;
    cb({ ok: true });
  });

  // Mất mạng: không kick, chỉ đánh dấu offline (UI sẽ làm mờ)
  socket.on('disconnect', async () => {
    const room = rooms.get(socket.data.code);
    if (!room) return;
    const p = byId(room, socket.data.pid);
    if (!p || p.socketId !== socket.id) return;
    p.online = false;
    p.socketId = null;
    if (room.phase === 'NIGHT') maybeResolveNight(room);
    else await commit(room);
  });
});

// ---------- Hàm hỗ trợ socket ----------
function joinOrRejoin(socket, room, playerId, name, avatar) {
  let p = byId(room, playerId);
  if (p) {
    p.online = true;
    p.socketId = socket.id;
  } else {
    if (room.phase !== 'LOBBY') return { error: 'Phòng đang chơi, không vào thêm được.' };
    if (room.players.length >= MAX_PLAYERS) return { error: 'Phòng đã đủ người.' };
    p = {
      id: playerId,
      name: String(name || 'Người chơi').trim().slice(0, 16) || 'Người chơi',
      avatar: String(avatar || '👤').slice(0, 300000),
      role: null, alive: true, online: true, socketId: socket.id,
      privates: [], uses: {}, chatted: false, voteMuted: false,
    };
    room.players.push(p);
    if (!room.hostId) room.hostId = playerId;
    if (!room.customRoles) room.roles = countRoles(balanceRoles(room.players.length));
  }
  socket.data.code = room.code;
  socket.data.pid = playerId;
  commit(room);
  return { ok: true };
}

async function roomOf(socket) {
  return socket.data.code ? loadRoom(socket.data.code) : null;
}
function meOf(room, socket) {
  return room ? byId(room, socket.data.pid) : null;
}
function isHost(room, socket) {
  return !!room && room.hostId === socket.data.pid;
}

server.listen(PORT, () => console.log(`Engine Ma Sói chạy ở cổng ${PORT}`));

// Dọn phòng cũ trong bộ nhớ (Redis đã có TTL)
setInterval(() => {
  const cutoff = now() - ROOM_TTL * 1000;
  for (const [code, room] of rooms) {
    if (room.updated < cutoff && !room.players.some(p => p.online)) {
      clearTimeout(timers.get(code));
      timers.delete(code);
      rooms.delete(code);
    }
  }
}, 10 * 60 * 1000);
