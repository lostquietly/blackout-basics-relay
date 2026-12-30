"use strict";

const http = require("http");
const { WebSocketServer, WebSocket } = require("ws");

const PORT = parseInt(process.env.PORT || "8080", 10);
const CODE_ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
const MAX_ROOM_PLAYERS = 8;
const HEARTBEAT_MS = 20000;

/**
 * rooms: Map<roomCode, {
 *   room_code: string,
 *   room_name: string,
 *   host_name: string,
 *   is_public: boolean,
 *   max_players: number,
 *   difficulty: string,
 *   game_mode: string,
 *   null_mode: boolean,
 *   infection_mode: boolean,
 *   in_progress: boolean,
 *   nextPeerId: number,
 *   hostPeerId: number,
 *   joinOrder: number[],
 *   peers: Map<number, WebSocket>
 * }>
 */
const rooms = new Map();

function sanitizeStr(val, fallback, maxLen) {
  if (typeof val !== "string") return fallback;
  const cleaned = val.replace(/[\r\n\t\x00-\x1f]/g, " ").trim().slice(0, maxLen);
  return cleaned.length > 0 ? cleaned : fallback;
}

function generateRoomCode() {
  for (let attempt = 0; attempt < 64; attempt++) {
    let suffix = "";
    for (let i = 0; i < 4; i++) {
      suffix += CODE_ALPHABET[Math.floor(Math.random() * CODE_ALPHABET.length)];
    }
    const code = "BB-" + suffix;
    if (!rooms.has(code)) return code;
  }
  return "BB-" + String(Date.now()).slice(-4);
}

function normalizeRoomCode(raw) {
  if (typeof raw !== "string") return "";
  let s = raw.trim().toUpperCase().replace(/[^A-Z0-9-]/g, "");
  if (s.length === 4 && !s.startsWith("BB-")) {
    s = "BB-" + s;
  } else if (s.startsWith("BB") && !s.startsWith("BB-") && s.length === 6) {
    s = "BB-" + s.slice(2);
  }
  return s;
}

function sendJson(ws, obj) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    try {
      ws.send(JSON.stringify(obj));
    } catch (_err) {
      // Ignore send errors on closing sockets
    }
  }
}

function serializePublicRoom(room) {
  return {
    room_code: room.room_code,
    room_name: room.room_name,
    host_name: room.host_name,
    players: room.peers.size,
    max_players: room.max_players,
    difficulty: room.difficulty,
    game_mode: room.game_mode,
    null_mode: room.null_mode,
    infection_mode: room.infection_mode,
    in_progress: room.in_progress,
  };
}

function listPublicRooms() {
  const out = [];
  for (const room of rooms.values()) {
    if (room.is_public && room.peers.size > 0) {
      out.push(serializePublicRoom(room));
    }
  }
  return out;
}

function removePeerFromRoom(ws) {
  if (!ws.roomCode) return;
  const code = ws.roomCode;
  const pid = ws.peerId;
  ws.roomCode = null;
  ws.peerId = 0;

  const room = rooms.get(code);
  if (!room) return;

  room.peers.delete(pid);
  room.joinOrder = room.joinOrder.filter((id) => id !== pid);

  if (room.peers.size === 0) {
    rooms.delete(code);
    return;
  }

  let promotedPeerId = 0;
  if (pid === room.hostPeerId && room.joinOrder.length > 0) {
    promotedPeerId = room.joinOrder[0];
    room.hostPeerId = promotedPeerId;
  }

  for (const otherWs of room.peers.values()) {
    sendJson(otherWs, {
      type: "peer_left",
      peer_id: pid,
      host_peer_id: room.hostPeerId,
      host_migrated_to: promotedPeerId,
    });
  }
}

const server = http.createServer((req, res) => {
  const urlPath = (req.url || "/").split("?")[0];
  if (req.method === "GET" && (urlPath === "/" || urlPath === "/health")) {
    const body = JSON.stringify({
      ok: true,
      service: "Blackout Basics Global Relay",
      rooms: rooms.size,
    });
    res.writeHead(200, {
      "Content-Type": "application/json",
      "Access-Control-Allow-Origin": "*",
    });
    res.end(body);
    return;
  }
  res.writeHead(404, { "Content-Type": "text/plain" });
  res.end("Not Found");
});

const wss = new WebSocketServer({
  server,
  maxPayload: 1024 * 1024, // 1 MiB max frame
});

wss.on("connection", (ws) => {
  ws.isAlive = true;
  ws.roomCode = null;
  ws.peerId = 0;

  ws.on("pong", () => {
    ws.isAlive = true;
  });

  ws.on("message", (data, isBinary) => {
    ws.isAlive = true;

    // 1. Binary WebSocket Frame (Godot RPC Relay):
    // [4-byte LE int32 target_peer][4-byte LE int32 sender_peer][payload bytes]
    if (isBinary) {
      if (!ws.roomCode || ws.peerId <= 0) return;
      const room = rooms.get(ws.roomCode);
      if (!room) return;

      const buf = Buffer.isBuffer(data) ? data : Buffer.from(data);
      if (buf.length < 8) return;

      const targetPeer = buf.readInt32LE(0);
      // Copy & overwrite sender_peer with authenticated socket's real peer_id (prevents spoofing!)
      const outFrame = Buffer.from(buf);
      outFrame.writeInt32LE(ws.peerId, 4);

      if (targetPeer === 0) {
        // Broadcast to all OTHER peers in the same room
        for (const [otherId, otherWs] of room.peers.entries()) {
          if (otherId !== ws.peerId && otherWs.readyState === WebSocket.OPEN) {
            otherWs.send(outFrame, { binary: true });
          }
        }
      } else if (targetPeer > 0) {
        // Direct send to specific peer_id in the same room
        const destWs = room.peers.get(targetPeer);
        if (destWs && destWs.readyState === WebSocket.OPEN) {
          destWs.send(outFrame, { binary: true });
        }
      } else {
        // Negative target_peer: broadcast to all OTHER peers EXCEPT abs(target_peer)
        const excludedId = Math.abs(targetPeer);
        for (const [otherId, otherWs] of room.peers.entries()) {
          if (
            otherId !== ws.peerId &&
            otherId !== excludedId &&
            otherWs.readyState === WebSocket.OPEN
          ) {
            otherWs.send(outFrame, { binary: true });
          }
        }
      }
      return;
    }

    // 2. Text JSON Control Messages
    let msg;
    try {
      msg = JSON.parse(data.toString("utf8"));
    } catch (_err) {
      return;
    }
    if (!msg || typeof msg !== "object") return;

    const type = String(msg.type || "");

    if (type === "ping") {
      sendJson(ws, { type: "pong" });
      return;
    }

    if (type === "list_rooms") {
      sendJson(ws, { type: "room_list", rooms: listPublicRooms() });
      return;
    }

    if (type === "create_room") {
      removePeerFromRoom(ws);
      const code = generateRoomCode();
      const maxP = Math.max(2, Math.min(MAX_ROOM_PLAYERS, parseInt(msg.max_players, 10) || 6));
      const room = {
        room_code: code,
        room_name: sanitizeStr(msg.room_name, "Blackout Basics Room", 32),
        host_name: sanitizeStr(msg.host_name, "Host", 24),
        is_public: msg.is_public !== false,
        max_players: maxP,
        difficulty: sanitizeStr(msg.difficulty, "NORMAL", 12),
        game_mode: msg.game_mode === "INFINITE" ? "INFINITE" : "STANDARD",
        null_mode: Boolean(msg.null_mode),
        infection_mode: Boolean(msg.infection_mode),
        in_progress: false,
        nextPeerId: 2,
        hostPeerId: 1,
        joinOrder: [1],
        peers: new Map([[1, ws]]),
      };
      rooms.set(code, room);
      ws.roomCode = code;
      ws.peerId = 1;

      sendJson(ws, {
        type: "room_created",
        room_code: code,
        peer_id: 1,
        room: serializePublicRoom(room),
      });
      return;
    }

    if (type === "update_room") {
      if (!ws.roomCode) return;
      const room = rooms.get(ws.roomCode);
      if (!room || ws.peerId !== room.hostPeerId) return;

      if (typeof msg.room_name === "string") {
        room.room_name = sanitizeStr(msg.room_name, room.room_name, 32);
      }
      if (typeof msg.host_name === "string") {
        room.host_name = sanitizeStr(msg.host_name, room.host_name, 24);
      }
      if (typeof msg.is_public === "boolean") room.is_public = msg.is_public;
      if (typeof msg.difficulty === "string") {
        room.difficulty = sanitizeStr(msg.difficulty, room.difficulty, 12);
      }
      if (typeof msg.game_mode === "string") {
        room.game_mode = msg.game_mode === "INFINITE" ? "INFINITE" : "STANDARD";
      }
      if (typeof msg.null_mode === "boolean") room.null_mode = msg.null_mode;
      if (typeof msg.infection_mode === "boolean") room.infection_mode = msg.infection_mode;
      if (typeof msg.in_progress === "boolean") room.in_progress = msg.in_progress;
      if (msg.max_players !== undefined) {
        room.max_players = Math.max(
          2,
          Math.min(MAX_ROOM_PLAYERS, parseInt(msg.max_players, 10) || room.max_players)
        );
      }
      return;
    }

    if (type === "join_room") {
      removePeerFromRoom(ws);
      const code = normalizeRoomCode(msg.room_code);
      const room = rooms.get(code);
      if (!room) {
        sendJson(ws, { type: "error", reason: "Room not found or expired." });
        return;
      }
      if (room.in_progress) {
        sendJson(ws, { type: "error", reason: "Match already in progress." });
        return;
      }
      if (room.peers.size >= room.max_players) {
        sendJson(ws, { type: "error", reason: "Room is full." });
        return;
      }

      const existingPeers = Array.from(room.peers.keys());
      const newPeerId = room.nextPeerId++;
      room.peers.set(newPeerId, ws);
      room.joinOrder.push(newPeerId);
      ws.roomCode = code;
      ws.peerId = newPeerId;

      sendJson(ws, {
        type: "room_joined",
        room_code: code,
        peer_id: newPeerId,
        peers: existingPeers,
        room: serializePublicRoom(room),
      });

      for (const [otherId, otherWs] of room.peers.entries()) {
        if (otherId !== newPeerId) {
          sendJson(otherWs, {
            type: "peer_joined",
            peer_id: newPeerId,
          });
        }
      }
      return;
    }

    if (type === "leave_room") {
      removePeerFromRoom(ws);
      sendJson(ws, { type: "left_room" });
      return;
    }
  });

  ws.on("close", () => {
    removePeerFromRoom(ws);
  });

  ws.on("error", () => {
    removePeerFromRoom(ws);
  });
});

// 20-second heartbeat so idle Render / proxy connections never drop
const heartbeatTimer = setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) {
      removePeerFromRoom(ws);
      ws.terminate();
      continue;
    }
    ws.isAlive = false;
    try {
      ws.ping();
    } catch (_err) {
      // Ignore
    }
  }
}, HEARTBEAT_MS);

wss.on("close", () => {
  clearInterval(heartbeatTimer);
});

server.listen(PORT, "0.0.0.0", () => {
  console.log(`Blackout Basics Relay listening on port ${PORT}`);
});
