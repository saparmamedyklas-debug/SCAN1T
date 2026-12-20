// Единый API комнат ScanIt. Состояние хранится в Redis (Upstash REST) в одном хэше r:<КОД>:
//   room — настройки/фаза/раунд/слово/таймер, p:<id> — игрок (JSON), s:<id> — время последней активности, x:* — смешные провалы ИИ.
// Раунды, таймер и очки считает сервер, поэтому игра не зависит от вкладки хоста.
// Без переменных Upstash работает in-memory (только для `vercel dev`: на Vercel инстансы не делят память).
import { judge } from "./_vision.js";
export const config = { api: { bodyParser: { sizeLimit: "4mb" } } };

const URL_ = process.env.UPSTASH_REDIS_REST_URL || process.env.KV_REST_API_URL;
const TOKEN = process.env.UPSTASH_REDIS_REST_TOKEN || process.env.KV_REST_API_TOKEN;
const MEM = globalThis.__scanit || (globalThis.__scanit = { h: new Map(), k: new Map() });
const ACTIVE = 30000, TTL = 21600, MAXP = 12;
const CLASSIC = ["кружка","ключ","носок","ложка","растение","книга","пульт","ручка","телефон","очки","подушка","тарелка","часы","расчёска","зарядка","бутылка","полотенце","ножницы","обувь","рюкзак","яблоко","лампа","зеркало","монета","шапка"];
const COND = ["что-то синее","что-то круглое","то, чем можно что-то открыть","предмет на букву К","что-то мягкое","что-то блестящее","что-то, что можно съесть","что-то с кнопками","что-то деревянное","что-то красное","предмет на букву С","что-то, что можно надеть","то, чем можно писать","что-то тёплое","что-то из стекла"];
const OPT = { rounds: [3, 5, 7, 10], time: [30, 45, 60], mode: ["normal", "fast", "first"], kind: ["classic", "cond"] };
const ALPHA = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
const genCode = () => Array.from({ length: 5 }, () => ALPHA[Math.floor(Math.random() * ALPHA.length)]).join("");

// ---- хранилище ----
function mem([c, ...a]) {
  c = c.toUpperCase();
  if (c === "HGETALL") { const h = MEM.h.get(a[0]); return h ? Object.entries(h).flat() : []; }
  if (c === "HSET") { const h = MEM.h.get(a[0]) || {}; for (let i = 1; i < a.length; i += 2) h[a[i]] = String(a[i + 1]); MEM.h.set(a[0], h); return 1; }
  if (c === "HDEL") { const h = MEM.h.get(a[0]); if (h) for (const f of a.slice(1)) delete h[f]; return 1; }
  if (c === "SET") { if (a.includes("NX") && MEM.k.has(a[0])) return null; MEM.k.set(a[0], a[1]); return "OK"; }
  return "OK";
}
async function pipe(cmds) {
  if (!URL_) return cmds.map(mem);
  const r = await fetch(URL_.replace(/\/$/, "") + "/pipeline", { method: "POST", headers: { Authorization: "Bearer " + TOKEN, "Content-Type": "application/json" }, body: JSON.stringify(cmds) });
  const j = await r.json();
  if (!Array.isArray(j)) throw new Error("Хранилище недоступно: проверьте ключи Upstash");
  return j.map((x) => { if (x.error) throw new Error(x.error); return x.result; });
}
async function load(code) {
  const [flat] = await pipe([["HGETALL", "r:" + code]]);
  if (!flat || !flat.length) return null;
  const h = {}; for (let i = 0; i < flat.length; i += 2) h[flat[i]] = flat[i + 1];
  if (!h.room) return null;
  const R = { code, room: JSON.parse(h.room), players: {}, seen: {}, fails: [], failKeys: [] };
  for (const k in h) {
    if (k.startsWith("p:")) R.players[k.slice(2)] = JSON.parse(h[k]);
    else if (k.startsWith("s:")) R.seen[k.slice(2)] = +h[k];
    else if (k.startsWith("x:")) { R.fails.push(JSON.parse(h[k])); R.failKeys.push(k); }
  }
  return R;
}
const saveRoom = (c, r) => ["HSET", "r:" + c, "room", JSON.stringify(r)];
const savePl = (c, id, p) => ["HSET", "r:" + c, "p:" + id, JSON.stringify(p)];
const touch = (c, id, t) => ["HSET", "r:" + c, "s:" + id, t];

// ---- логика ----
const active = (R, id, now) => now - (R.seen[id] || 0) < ACTIVE;
function effHost(R, now) { // хост = создатель, а если он пропал — самый ранний из активных игроков
  const h = R.room.host;
  if (R.players[h] && active(R, h, now)) return h;
  const ids = Object.keys(R.players).filter((i) => active(R, i, now)).sort((a, b) => R.players[a].j - R.players[b].j);
  return ids[0] || h;
}
function startRoundCmds(R, now) {
  const r = R.room, st = r.settings, list = st.kind === "cond" ? COND : CLASSIC;
  let pool = list.filter((w) => !r.used.includes(w)); if (!pool.length) { r.used = []; pool = list; }
  r.word = pool[Math.floor(Math.random() * pool.length)]; r.used.push(r.word);
  r.round++; r.phase = "round"; r.startAt = now; r.endsAt = now + st.time * 1000;
  const cmds = [saveRoom(R.code, r)];
  for (const [id, p] of Object.entries(R.players)) { p.found = false; p.gain = 0; cmds.push(savePl(R.code, id, p)); }
  return cmds;
}
async function advance(R, now, force) { // ленивый переход фаз; блокировка SET NX не даёт сделать его дважды
  const r = R.room; let kind = null;
  const act = Object.keys(R.players).filter((id) => active(R, id, now));
  if (r.phase === "round" && (now >= r.endsAt || (act.length && act.every((id) => R.players[id].found)))) kind = "results";
  else if (r.phase === "results" && (force || now >= r.endsAt)) kind = r.round >= r.settings.rounds ? "final" : "start";
  if (!kind) return false;
  const [ok] = await pipe([["SET", `l:${R.code}:${r.gen}:${r.round}:${r.phase}`, "1", "NX", "EX", "120"]]);
  if (!ok) return false;
  if (kind === "results") { r.phase = "results"; r.endsAt = now + 6000; await pipe([saveRoom(R.code, r)]); }
  else if (kind === "final") { r.phase = "final"; await pipe([saveRoom(R.code, r)]); }
  else await pipe(startRoundCmds(R, now));
  return true;
}
function view(R, me, now) {
  const r = R.room, host = effHost(R, now), pl = {};
  const ids = Object.keys(R.players).filter((id) => id === me || active(R, id, now)).sort((a, b) => R.players[a].j - R.players[b].j);
  for (const id of ids) { const p = R.players[id]; pl[id] = { name: p.name, score: p.score, found: !!p.found, gain: p.gain || 0, host: id === host }; }
  const fails = [...R.fails].sort((a, b) => b.r.length - a.r.length).slice(0, 3);
  return { code: R.code, phase: r.phase, round: r.round, word: r.phase === "lobby" ? "" : r.word, endsAt: r.endsAt, settings: r.settings, host, players: pl, fails };
}

export default async function handler(req, res) {
  const fail = (s, e, m) => res.status(s).json({ error: e, message: m });
  if (req.method !== "POST") return fail(405, "method", "POST only");
  try {
    const b = typeof req.body === "string" ? JSON.parse(req.body) : req.body || {};
    const action = b.action, id = String(b.id || ""), now = Date.now();
    if (!/^[a-z0-9]{4,16}$/.test(id)) return fail(400, "bad_id", "Некорректный id");
    const name = String(b.name || "").trim().slice(0, 16) || "Игрок";
    const reply = async (R, extra) => { if (!R) return fail(404, "not_found", "Комната не найдена"); const t = Date.now(); return res.json({ state: view(R, id, t), now: t, storage: URL_ ? "redis" : "memory", ...extra }); };

    if (action === "create") {
      let code, n = 0; do { code = genCode(); } while ((await load(code)) && ++n < 8);
      const room = { code, host: id, phase: "lobby", round: 0, word: "", used: [], endsAt: 0, startAt: 0, gen: 0, settings: { rounds: 5, time: 45, mode: "normal", kind: "classic" } };
      await pipe([saveRoom(code, room), savePl(code, id, { name, score: 0, found: false, gain: 0, j: now }), touch(code, id, now), ["EXPIRE", "r:" + code, TTL]]);
      return reply(await load(code));
    }

    const code = String(b.code || "").trim().toUpperCase();
    if (!/^[A-Z0-9]{4,6}$/.test(code)) return fail(404, "not_found", "Комната не найдена");
    let R = await load(code);
    if (!R) return fail(404, "not_found", "Комната не найдена");

    if (action === "join") {
      if (!R.players[id] && Object.keys(R.players).filter((i) => active(R, i, now)).length >= MAXP) return fail(409, "room_full", "Комната заполнена");
      const p = R.players[id] || { score: 0, found: false, gain: 0, j: now }; p.name = name;
      await pipe([savePl(code, id, p), touch(code, id, now), ["EXPIRE", "r:" + code, TTL]]);
      return reply(await load(code));
    }
    if (!R.players[id]) return fail(403, "not_in_room", "Вы не в этой комнате");
    const isHost = () => effHost(R, now) === id;
    const needHost = () => fail(403, "not_host", "Это может делать только хост");

    if (action === "state") {
      if (await advance(R, now)) R = await load(code);
      if (b.hb) { await pipe([touch(code, id, now)]); R.seen[id] = now; }
      return reply(R);
    }
    if (action === "leave") { await pipe([["HDEL", "r:" + code, "p:" + id, "s:" + id]]); return res.json({ ok: true }); }
    if (action === "settings") {
      if (!isHost()) return needHost();
      if (R.room.phase === "lobby" && OPT[b.k] && OPT[b.k].includes(b.v)) { R.room.settings[b.k] = b.v; await pipe([saveRoom(code, R.room)]); }
      return reply(await load(code));
    }
    if (action === "start") {
      if (!isHost()) return needHost();
      if (R.room.phase === "lobby") await pipe(startRoundCmds(R, now));
      return reply(await load(code));
    }
    if (action === "next") {
      if (!isHost()) return needHost();
      if (R.room.phase === "results") await advance(R, now, true);
      return reply(await load(code));
    }
    if (action === "again") {
      if (!isHost()) return needHost();
      if (R.room.phase === "final") {
        const r = R.room; r.gen++; r.round = 0; r.phase = "lobby"; r.used = [];
        const cmds = [saveRoom(code, r)];
        for (const [pid, p] of Object.entries(R.players)) { p.score = 0; p.gain = 0; p.found = false; cmds.push(savePl(code, pid, p)); }
        if (R.failKeys.length) cmds.push(["HDEL", "r:" + code, ...R.failKeys]);
        await pipe(cmds);
      }
      return reply(await load(code));
    }
    if (action === "submit") {
      const img = String(b.image || "");
      if (img.length < 100 || img.length > 5_000_000) return fail(400, "bad_image", "Некорректное фото");
      if (await advance(R, now)) R = await load(code);
      const r = R.room, late = (reason) => reply(R, { result: { found: false, reason } });
      const grace = r.phase === "results" && r.settings.mode !== "first" && now - (r.endsAt - 6000) < 5000 && +b.el <= r.settings.time * 1000 + 500;
      if (r.phase !== "round" && !grace) return late("Раунд уже закончился");
      if (R.players[id].found) return late("Уже засчитано");
      const word = r.word, round = r.round, gen = r.gen;
      const v = await judge(word, img);
      R = await load(code);
      if (!R || R.room.round !== round || R.room.gen !== gen || !R.players[id]) return reply(R, { result: { found: false, reason: "Раунд уже сменился" } });
      const r2 = R.room, p = R.players[id];
      if (p.found) return reply(R, { result: { found: false, reason: "Уже засчитано" } });
      if (v.error) return reply(R, { result: { found: false, reason: v.reason } });
      if (!v.found) {
        await pipe([["HSET", "r:" + code, "x:" + Date.now() + Math.random().toString(36).slice(2, 6), JSON.stringify({ n: p.name, w: word, r: v.reason })]]);
        return reply(await load(code), { result: { found: false, reason: v.reason } });
      }
      if (r2.settings.mode === "first") {
        if (r2.phase !== "round") return reply(R, { result: { found: false, reason: "Кто-то был быстрее!" } });
        const [ok] = await pipe([["SET", `f:${code}:${gen}:${round}`, "1", "NX", "EX", "300"]]);
        if (!ok) return reply(await load(code), { result: { found: false, reason: "Кто-то был быстрее!" } });
      }
      const el = Math.max(0, Math.min(Number.isFinite(+b.el) ? +b.el : 1e9, now - r2.startAt));
      const pts = r2.settings.mode === "fast" && el <= 10000 ? 2 : 1;
      p.found = true; p.score += pts; p.gain = pts;
      const cmds = [savePl(code, id, p)];
      if (r2.settings.mode === "first") { r2.phase = "results"; r2.endsAt = Date.now() + 6000; cmds.push(saveRoom(code, r2)); }
      await pipe(cmds);
      return reply(await load(code), { result: { found: true, reason: v.reason, pts } });
    }
    return fail(400, "bad_action", "Неизвестное действие");
  } catch (e) {
    return res.status(500).json({ error: "server", message: e.message || "Ошибка сервера" });
  }
}
