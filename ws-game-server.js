import http from "http";
import crypto from "crypto";
import { WebSocketServer } from "ws";

// Render fournit PORT. WS_GAME_PORT reste accepté pour les installations locales.
const PORT = Number(process.env.PORT || process.env.WS_GAME_PORT || 3001);
const TICK_MS = 100; // 10 Hz : limite le trafic sortant Render
const ROOM_IDLE_TTL_MS = 180_000;
const WS_SECRET = String(process.env.PASSION_MINI_WS_SECRET || "");

const rooms = new Map();

function sendError(ws, message, code = 1008) {
  try {
    if (ws.readyState === 1) ws.send(JSON.stringify({ type: "error", message }));
    ws.close(code, "Request rejected");
  } catch (_) {}
}

function verifyAuthToken(token) {
  if (WS_SECRET.length < 32 || typeof token !== "string" || token.length > 4096) return null;
  try {
    const parts = token.split(".");
    if (parts.length !== 2) return null;
    const payload = parts[0];
    const suppliedSignature = parts[1];
    const expected = crypto.createHmac("sha256", WS_SECRET).update(payload).digest("hex");
    const a = Buffer.from(suppliedSignature, "hex");
    const b = Buffer.from(expected, "hex");
    if (a.length !== b.length || !crypto.timingSafeEqual(a, b)) return null;

    const normalized = payload.replace(/-/g, "+").replace(/_/g, "/");
    const claims = JSON.parse(Buffer.from(normalized, "base64").toString("utf8"));
    if (!Number.isSafeInteger(Number(claims.uid)) || Number(claims.uid) <= 0) return null;
    if (!Number.isSafeInteger(Number(claims.host)) || Number(claims.host) <= 0) return null;
    if (!Number.isSafeInteger(Number(claims.exp)) || Number(claims.exp) <= Math.floor(Date.now() / 1000)) return null;
    if (Number(claims.exp) > Math.floor(Date.now() / 1000) + 43_200 + 60) return null;
    if (!/^[a-z0-9_-]{3,64}$/i.test(String(claims.room || ""))) return null;

    let course = null;
    if (claims.course && typeof claims.course === "object") {
      const courseSeq = Math.round(finiteNumber(claims.course.courseSeq, 0, 0, 2_000_000_000));
      if (courseSeq > 0) {
        course = {
          mode: String(claims.course.mode || "single").slice(0, 32),
          target: String(claims.course.target || "dijon").slice(0, 160),
          raceStartAt: finiteNumber(claims.course.raceStartAt, 0, 0, 10_000_000_000),
          courseSeq
        };
      }
    }
    return {
      userId: Number(claims.uid),
      roomCode: String(claims.room),
      hostUserId: Number(claims.host),
      course
    };
  } catch (_) {
    return null;
  }
}

function finiteNumber(value, fallback, min, max) {
  const n = Number(value);
  return Number.isFinite(n) ? Math.max(min, Math.min(max, n)) : fallback;
}

function getOrCreateRoom(roomCode, auth) {
  let room = rooms.get(roomCode);
  if (!room) {
    room = {
      roomCode,
      hostUserId: auth.hostUserId,
      courseSeq: auth.course ? auth.course.courseSeq : 0,
      activeCourse: auth.course,
      raceEndAt: null,
      ais: null,
      aiSeq: 0,
      players: new Map(),
      updatedAt: Date.now()
    };
    rooms.set(roomCode, room);
  }
  return room;
}

function buildPublicPlayersList(room) {
  const list = [...room.players.values()].sort((a, b) => a.joinedAt - b.joinedAt);
  return list.map((p, idx) => ({
    slotIndex: idx,
    userId: p.userId,
    name: p.name,
    vehicle: p.vehicle || null
  }));
}

function computeOfficialStandings(room) {
  const list = [...room.players.values()];
  list.sort((a, b) => {
    const aFin = a.finishedAt !== null;
    const bFin = b.finishedAt !== null;
    if (aFin !== bFin) return aFin ? -1 : 1;
    if (aFin && bFin && a.finishedAt !== b.finishedAt) return a.finishedAt - b.finishedAt;
    const aDist = Number.isFinite(a.totalDistance) && a.totalDistance > 0
      ? a.totalDistance : (a.lap * 100000) + (a.progress * 10000);
    const bDist = Number.isFinite(b.totalDistance) && b.totalDistance > 0
      ? b.totalDistance : (b.lap * 100000) + (b.progress * 10000);
    if (Math.abs(bDist - aDist) > 0.5) return bDist - aDist;
    return a.userId - b.userId;
  });

  return list.map((p, idx) => ({
    userId: p.userId,
    name: p.name,
    rank: idx + 1,
    lap: p.lap,
    progress: p.progress,
    finishedAt: p.finishedAt
  }));
}

function broadcastToRoom(room, payloadObj) {
  const msg = JSON.stringify(payloadObj);
  for (const p of room.players.values()) {
    if (p.ws && p.ws.readyState === 1) {
      try { p.ws.send(msg); } catch (_) {}
    }
  }
}

function sanitizeAiStates(ais) {
  if (!Array.isArray(ais)) return null;
  return ais.slice(0, 12).map((ai) => ({
    n: String(ai?.n || "IA").slice(0, 80),
    s: finiteNumber(ai?.s, 0, -1_000_000, 1_000_000),
    l: finiteNumber(ai?.l, 0, -500, 500),
    v: finiteNumber(ai?.v, 0, -500, 500),
    lap: Math.round(finiteNumber(ai?.lap, 1, 1, 100)),
    p: finiteNumber(ai?.p, 0, 0, 1),
    fin: Boolean(ai?.fin),
    finAt: finiteNumber(ai?.finAt, 0, 0, 1_000_000_000_000)
  }));
}

function removePlayerConnection(ws, boundRoomCode, boundUserId) {
  if (!boundRoomCode || !boundUserId) return;
  const room = rooms.get(boundRoomCode);
  if (!room) return;

  // Une ancienne socket ne doit jamais supprimer l'état de sa reconnexion.
  const current = room.players.get(boundUserId);
  if (!current || current.ws !== ws) return;

  room.players.delete(boundUserId);
  room.updatedAt = Date.now();

  if (room.players.size === 0) {
    rooms.delete(boundRoomCode);
    return;
  }

  // Le rôle d'hôte est fixé par le lobby PHP. Ne pas l'élire ici :
  // PHP et WebSocket doivent conserver exactement la même autorité.
  // Si l'hôte revient, son jeton signé rétablit sa connexion et son rôle.
  broadcastToRoom(room, {
    type: "room_players",
    roomCode: boundRoomCode,
    hostUserId: room.hostUserId,
    players: buildPublicPlayersList(room)
  });
}

const server = http.createServer((req, res) => {
  if (req.url === "/health") {
    res.writeHead(200, { "Content-Type": "application/json", "Cache-Control": "no-store" });
    res.end(JSON.stringify({
      ok: true,
      authenticated: WS_SECRET.length >= 32,
      rooms: rooms.size,
      uptimeSec: Math.round(process.uptime())
    }));
    return;
  }
  res.writeHead(404);
  res.end();
});

const wss = new WebSocketServer({
  server,
  maxPayload: 65_536,
  perMessageDeflate: false
});

wss.on("connection", (ws) => {
  let boundRoomCode = null;
  let boundUserId = null;

  ws.on("message", (raw) => {
    let data;
    try { data = JSON.parse(raw.toString()); } catch (_) { return; }
    if (!data || typeof data !== "object" || Array.isArray(data)) return;

    const nowMs = Date.now();
    const nowSec = nowMs / 1000;

    // 1. Connexion authentifiée à une salle.
    if (data.type === "join_room") {
      const roomCode = String(data.roomCode || "").trim();
      const auth = verifyAuthToken(data.authToken);
      if (!auth) {
        sendError(ws, "Authentification WebSocket invalide ou expirée.");
        return;
      }
      const authenticatedUserId = auth.userId;
      if (auth.roomCode !== roomCode) {
        sendError(ws, "Ce jeton n'est pas valable pour cette salle.");
        return;
      }
      if (!/^[a-z0-9_-]{3,64}$/i.test(roomCode)) {
        sendError(ws, "Code de salle invalide.");
        return;
      }
      if (boundRoomCode && (boundRoomCode !== roomCode || boundUserId !== authenticatedUserId)) {
        sendError(ws, "Cette connexion est déjà associée à une autre salle.");
        return;
      }

      boundRoomCode = roomCode;
      boundUserId = authenticatedUserId;
      const room = getOrCreateRoom(roomCode, auth);
      if (room.courseSeq === 0 && auth.course && auth.course.courseSeq > 0) {
        room.courseSeq = auth.course.courseSeq;
        room.activeCourse = auth.course;
      }
      room.updatedAt = nowMs;

      const existing = room.players.get(authenticatedUserId);
      if (existing?.ws && existing.ws !== ws && existing.ws.readyState === 1) {
        try { existing.ws.close(4001, "Reconnected on another socket"); } catch (_) {}
      }

      if (!existing && room.players.size >= 9) {
        sendError(ws, "Cette salle est complète.");
        return;
      }

      room.players.set(authenticatedUserId, {
        ws,
        userId: authenticatedUserId,
        name: String(data.name || existing?.name || "Pilote").slice(0, 80),
        vehicle: data.vehicle || existing?.vehicle || null,
        joinedAt: existing?.joinedAt || nowMs,
        seq: existing?.seq || 0,
        x: existing?.x ?? null,
        y: existing?.y ?? null,
        vx: existing?.vx ?? 0,
        vy: existing?.vy ?? 0,
        angle: existing?.angle ?? 0,
        av: existing?.av ?? 0,
        speed: existing?.speed ?? 0,
        lap: existing?.lap ?? 1,
        progress: existing?.progress ?? 0,
        totalDistance: existing?.totalDistance ?? 0,
        finishedAt: existing?.finishedAt ?? null,
        updatedAtMs: existing?.updatedAtMs || nowMs,
        sampleTimeMs: existing?.sampleTimeMs || nowMs
      });

      broadcastToRoom(room, {
        type: "room_players",
        roomCode,
        hostUserId: room.hostUserId,
        players: buildPublicPlayersList(room)
      });

      if (room.activeCourse) {
        try {
          ws.send(JSON.stringify({
            type: "course_selected",
            roomCode,
            hostUserId: room.hostUserId,
            selectedCourse: room.activeCourse
          }));
        } catch (_) {}
      }
      return;
    }

    // Aucun message métier n'est accepté avant join_room ni depuis une socket remplacée.
    if (!boundRoomCode || !boundUserId) return;
    const room = rooms.get(boundRoomCode);
    if (!room) return;
    const boundPlayer = room.players.get(boundUserId);
    if (!boundPlayer || boundPlayer.ws !== ws) return;

    // 2. Seul l'hôte connecté peut lancer une nouvelle manche.
    if (data.type === "course_selected") {
      if (boundUserId !== room.hostUserId) {
        sendError(ws, "Seul l’organisateur peut choisir le circuit.");
        return;
      }
      const requestedRoom = String(data.room_code || boundRoomCode);
      if (requestedRoom !== boundRoomCode || !data.selectedCourse || typeof data.selectedCourse !== "object") return;

      const sc = data.selectedCourse;
      const newSeq = Math.round(finiteNumber(sc.courseSeq, room.courseSeq + 1, 1, 2_000_000_000));
      if (newSeq <= room.courseSeq) return;

      room.courseSeq = newSeq;
      room.activeCourse = {
        mode: String(sc.mode || "single").slice(0, 32),
        target: String(sc.target || "dijon").slice(0, 160),
        raceStartAt: finiteNumber(sc.raceStartAt, nowSec + 4.2, nowSec, nowSec + 60),
        courseSeq: newSeq
      };
      room.raceEndAt = null;
      room.ais = null;
      room.aiSeq = 0;
      room.updatedAt = nowMs;

      for (const p of room.players.values()) {
        p.seq = 0;
        p.x = null; p.y = null;
        p.vx = 0; p.vy = 0;
        p.angle = 0; p.av = 0; p.speed = 0;
        p.lap = 1; p.progress = 0; p.totalDistance = 0;
        p.finishedAt = null;
        p.updatedAtMs = nowMs;
        p.sampleTimeMs = nowMs;
      }

      broadcastToRoom(room, {
        type: "course_selected",
        roomCode: boundRoomCode,
        hostUserId: room.hostUserId,
        selectedCourse: room.activeCourse
      });
      return;
    }

    // 3. Télémétrie : seules les données du joueur authentifié et de la manche active sont admises.
    if (data.type === "telemetry") {
      const requestedRoom = String(data.room_code || boundRoomCode);
      if (requestedRoom !== boundRoomCode) return;

      const clientSeq = Math.round(finiteNumber(data.seq, -1, 0, 2_000_000_000));
      const clientCourseSeq = Math.round(finiteNumber(data.course_seq, -1, 0, 2_000_000_000));
      if (clientCourseSeq !== room.courseSeq || clientSeq <= boundPlayer.seq) return;

      const x = finiteNumber(data.x, NaN, -5000, 5000);
      const y = finiteNumber(data.y, NaN, -5000, 5000);
      if (!Number.isFinite(x) || !Number.isFinite(y)) return;

      room.updatedAt = nowMs;
      boundPlayer.seq = clientSeq;
      boundPlayer.x = x;
      boundPlayer.y = y;
      boundPlayer.vx = finiteNumber(data.vx, 0, -1000, 1000);
      boundPlayer.vy = finiteNumber(data.vy, 0, -1000, 1000);
      boundPlayer.angle = finiteNumber(data.angle, 0, -100, 100);
      boundPlayer.av = finiteNumber(data.av, 0, -100, 100);
      boundPlayer.speed = finiteNumber(data.speed, 0, -500, 500);
      boundPlayer.lap = Math.round(finiteNumber(data.lap, 1, 1, 100));
      boundPlayer.progress = finiteNumber(data.progress, 0, 0, 1);
      boundPlayer.totalDistance = finiteNumber(
        data.total_distance,
        ((boundPlayer.lap - 1) * 100000) + (boundPlayer.progress * 10000),
        0,
        100_000_000
      );
      boundPlayer.updatedAtMs = nowMs;
      const clientSampleTime = finiteNumber(data.client_time, nowMs, nowMs - 1500, nowMs);
      boundPlayer.sampleTimeMs = Math.max(boundPlayer.sampleTimeMs + 1, clientSampleTime);

      if (data.finished && boundPlayer.finishedAt === null) {
        boundPlayer.finishedAt = nowSec;
      }

      if (boundUserId === room.hostUserId && Array.isArray(data.ais)) {
        room.ais = sanitizeAiStates(data.ais);
        room.aiSeq = clientSeq;
      }

      const shouldTriggerEnd = Boolean(data.finished) ||
        (Boolean(data.any_finished) && boundUserId === room.hostUserId);
      if (shouldTriggerEnd && room.raceEndAt === null) {
        room.raceEndAt = nowSec + 30.0;
      }
      return;
    }
  });

  ws.on("close", () => removePlayerConnection(ws, boundRoomCode, boundUserId));
  ws.on("error", () => removePlayerConnection(ws, boundRoomCode, boundUserId));
});

// Le serveur diffuse un état commun à 25 Hz. Il ne simule pas encore la physique.
setInterval(() => {
  const nowMs = Date.now();
  const nowSec = nowMs / 1000;

  for (const [roomCode, room] of rooms.entries()) {
    if (nowMs - room.updatedAt > ROOM_IDLE_TTL_MS) {
      rooms.delete(roomCode);
      continue;
    }

    const standings = computeOfficialStandings(room);
    const raceEnded = room.raceEndAt !== null && nowSec >= room.raceEndAt;

    for (const receiver of room.players.values()) {
      if (!receiver.ws || receiver.ws.readyState !== 1) continue;

      const peers = [];
      for (const other of room.players.values()) {
        if (other.userId === receiver.userId) continue;
        peers.push({
          userId: other.userId,
          name: other.name,
          vehicle: other.vehicle,
          seq: other.seq,
          x: other.x,
          y: other.y,
          vx: other.vx,
          vy: other.vy,
          angle: other.angle,
          av: other.av,
          speed: other.speed,
          lap: other.lap,
          progress: other.progress,
          finishedAt: other.finishedAt,
          updatedAt: other.updatedAtMs,
          sampleTimeMs: other.sampleTimeMs
        });
      }

      try {
        receiver.ws.send(JSON.stringify({
          type: "state",
          roomCode,
          courseSeq: room.courseSeq,
          serverNow: nowSec,
          hostUserId: room.hostUserId,
          activeCourse: room.activeCourse,
          raceEndAt: room.raceEndAt,
          raceEnded,
          selfFinishedAt: receiver.finishedAt,
          standings,
          peers,
          ais: receiver.userId === room.hostUserId ? null : room.ais,
          aiSeq: room.aiSeq
        }));
      } catch (_) {}
    }
  }
}, TICK_MS);

server.listen(PORT, "0.0.0.0", () => {
  console.log(`[Passion Mini Racing WS] Serveur temps réel actif sur le port ${PORT}`);
});
