import http from "http";
import { WebSocketServer } from "ws";

const PORT = Number(process.env.PORT || process.env.WS_GAME_PORT || 3001);
const TICK_MS = 40; // 25 Hz en memoire vive (aucune requete MySQL pendant la course)
const ROOM_IDLE_TTL_MS = 180_000;

// Etat en RAM : roomCode -> { hostUserId, courseSeq, activeCourse, raceEndAt, ais, aiSeq, players: Map<userId, PlayerState>, updatedAt }
const rooms = new Map();

function getOrCreateRoom(roomCode, userId) {
  let room = rooms.get(roomCode);
  if (!room) {
    room = {
      roomCode,
      hostUserId: userId,
      courseSeq: 0,
      activeCourse: null,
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
    if (aFin && bFin && a.finishedAt !== b.finishedAt) {
      return a.finishedAt - b.finishedAt;
    }
    // Distance continue (tours + abscisse sur le circuit) pour un classement coherent entre tous les ecrans
    const aDist = Number.isFinite(a.totalDistance) && a.totalDistance > 0
      ? a.totalDistance
      : (a.lap * 100000) + (a.progress * 10000);
    const bDist = Number.isFinite(b.totalDistance) && b.totalDistance > 0
      ? b.totalDistance
      : (b.lap * 100000) + (b.progress * 10000);
    if (Math.abs(bDist - aDist) > 0.5) {
      return bDist - aDist;
    }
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
      try {
        p.ws.send(msg);
      } catch (_) {}
    }
  }
}

const server = http.createServer((req, res) => {
  if (req.url === "/health") {
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ ok: true, rooms: rooms.size, uptimeSec: Math.round(process.uptime()) }));
    return;
  }
  res.writeHead(404);
  res.end();
});

const wss = new WebSocketServer({ server });

wss.on("connection", (ws) => {
  let boundRoomCode = null;
  let boundUserId = null;

  ws.on("message", (raw) => {
    let data;
    try {
      data = JSON.parse(raw.toString());
    } catch {
      return;
    }
    if (!data || typeof data !== "object") return;

    const nowSec = Date.now() / 1000;

    // 1. Entree ou mise a jour d'un pilote dans le salon en memoire
    if (data.type === "join_room") {
      const roomCode = String(data.roomCode || "").trim();
      const userId = Number(data.userId || 0);
      if (!roomCode || !userId) return;

      boundRoomCode = roomCode;
      boundUserId = userId;
      const room = getOrCreateRoom(roomCode, userId);
      room.updatedAt = Date.now();

      const existing = room.players.get(userId);
      room.players.set(userId, {
        ws,
        userId,
        name: String(data.name || existing?.name || "Pilote"),
        vehicle: data.vehicle || existing?.vehicle || null,
        joinedAt: existing?.joinedAt || Date.now(),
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
        finishedAt: existing?.finishedAt ?? null
      });

      if (!room.hostUserId || !room.players.has(room.hostUserId)) {
        const firstPlayer = [...room.players.values()].sort((a, b) => a.joinedAt - b.joinedAt)[0];
        if (firstPlayer) room.hostUserId = firstPlayer.userId;
      }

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

    // 2. L'hote lance un circuit ou une manche suivante : reset de l'etat de course en RAM
    if (data.type === "course_selected") {
      const roomCode = String(data.room_code || boundRoomCode || "");
      const room = rooms.get(roomCode);
      if (!room || !data.selectedCourse) return;

      const sc = data.selectedCourse;
      const newSeq = Number(sc.courseSeq || (room.courseSeq + 1));
      room.courseSeq = newSeq;
      room.activeCourse = {
        mode: String(sc.mode || "single"),
        target: String(sc.target || "dijon"),
        raceStartAt: sc.raceStartAt ? Number(sc.raceStartAt) : (nowSec + 4.2),
        courseSeq: newSeq
      };
      room.raceEndAt = null;
      room.ais = null;
      room.aiSeq = 0;
      room.updatedAt = Date.now();

      for (const p of room.players.values()) {
        p.seq = 0;
        p.x = null;
        p.y = null;
        p.vx = 0;
        p.vy = 0;
        p.angle = 0;
        p.av = 0;
        p.speed = 0;
        p.lap = 1;
        p.progress = 0;
        p.totalDistance = 0;
        p.finishedAt = null;
      }

      broadcastToRoom(room, {
        type: "course_selected",
        roomCode,
        hostUserId: room.hostUserId,
        selectedCourse: room.activeCourse
      });
      return;
    }

    // 3. Telemetrie temps reel pendant la course (100% en memoire vive)
    if (data.type === "telemetry") {
      const roomCode = String(data.room_code || boundRoomCode || "");
      const room = rooms.get(roomCode);
      if (!room || !boundUserId) return;

      const p = room.players.get(boundUserId);
      if (!p) return;

      const clientSeq = Number(data.seq || 0);
      const clientCourseSeq = Number(data.course_seq || 0);

      if (clientCourseSeq > room.courseSeq) {
        room.courseSeq = clientCourseSeq;
      }
      if (clientCourseSeq !== room.courseSeq) return;
      if (clientSeq < p.seq) return;

      room.updatedAt = Date.now();
      p.seq = clientSeq;
      p.x = Number(data.x ?? p.x ?? 0);
      p.y = Number(data.y ?? p.y ?? 0);
      p.vx = Number(data.vx ?? 0);
      p.vy = Number(data.vy ?? 0);
      p.angle = Number(data.angle ?? 0);
      p.av = Number(data.av ?? 0);
      p.speed = Number(data.speed ?? 0);
      p.lap = Math.max(1, Number(data.lap ?? 1));
      p.progress = Number(data.progress ?? 0);
      p.totalDistance = Number(data.total_distance ?? ((p.lap - 1) * 100000 + p.progress * 10000));

      if (data.finished && p.finishedAt === null) {
        p.finishedAt = nowSec;
      }

      if (boundUserId === room.hostUserId && Array.isArray(data.ais)) {
        room.ais = data.ais;
        room.aiSeq = clientSeq;
      }

      const shouldTriggerEnd = Boolean(data.finished) || (Boolean(data.any_finished) && boundUserId === room.hostUserId);
      if (shouldTriggerEnd && room.raceEndAt === null) {
        room.raceEndAt = nowSec + 30.0;
      }
    }
  });

  ws.on("close", () => {
    if (!boundRoomCode || !boundUserId) return;
    const room = rooms.get(boundRoomCode);
    if (!room) return;

    room.players.delete(boundUserId);
    if (room.players.size === 0) {
      rooms.delete(boundRoomCode);
      return;
    }

    if (room.hostUserId === boundUserId) {
      const nextHost = [...room.players.values()].sort((a, b) => a.joinedAt - b.joinedAt)[0];
      if (nextHost) room.hostUserId = nextHost.userId;
    }

    broadcastToRoom(room, {
      type: "room_players",
      roomCode: boundRoomCode,
      hostUserId: room.hostUserId,
      players: buildPublicPlayersList(room)
    });
  });
});

// Diffusion cadencee a 25 Hz (40 ms) a tous les joueurs de chaque salle active
setInterval(() => {
  const nowMs = Date.now();
  const nowSec = nowMs / 1000;

  for (const [roomCode, room] of rooms.entries()) {
    if (nowMs - room.updatedAt > ROOM_IDLE_TTL_MS) {
      rooms.delete(roomCode);
      continue;
    }

    const standings = computeOfficialStandings(room);
    const raceEnded = (room.raceEndAt !== null && nowSec >= room.raceEndAt);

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
          finishedAt: other.finishedAt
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
  console.log(`[Passion Mini Racing WS] Serveur temps reel actif sur http://127.0.0.1:${PORT}`);
});
