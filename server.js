"use strict";

const http = require("http");
const crypto = require("crypto");
const { WebSocketServer } = require("ws");

const PORT = Number(process.env.PORT) || 8787;
const PROTOCOL = 1;
const MAX_PLAYERS = 4;
const CODE_LENGTH = 5;
const CODE_ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
const MAX_ROOMS = Number(process.env.MAX_ROOMS) || 200;
const HELLO_TIMEOUT_MS = 10000;
const PING_MS = 25000;
const MAX_PAYLOAD = 32 * 1024 * 1024;

const rooms = new Map();

const server = http.createServer((request, response) => {
  response.writeHead(200, { "content-type": "text/plain" });
  response.end(`Small Town relay OK, ${rooms.size} room(s)\n`);
});

const wss = new WebSocketServer({ server, maxPayload: MAX_PAYLOAD, perMessageDeflate: false });

function newCode() {
  for (let attempt = 0; attempt < 100; attempt++) {
    let code = "";
    for (let index = 0; index < CODE_LENGTH; index++) {
      code += CODE_ALPHABET[crypto.randomInt(CODE_ALPHABET.length)];
    }
    if (!rooms.has(code)) return code;
  }
  return null;
}

function sendJson(socket, message) {
  if (socket.readyState === socket.OPEN) socket.send(JSON.stringify(message));
}

function refuse(socket, reason) {
  sendJson(socket, { op: "error", reason });
  socket.close(4000, Buffer.from(reason).subarray(0, 123).toString());
}

function frame(peerId, payload) {
  const header = Buffer.allocUnsafe(4);
  header.writeInt32LE(peerId, 0);
  return Buffer.concat([header, payload]);
}

function forward(socket, data) {
  if (data.length < 4 || !socket.room) return;
  const room = socket.room;
  const payload = data.subarray(4);
  if (socket.peerId !== 1) {
    if (room.host.readyState === room.host.OPEN) room.host.send(frame(socket.peerId, payload));
    return;
  }
  const target = data.readInt32LE(0);
  const out = frame(1, payload);
  for (const [peerId, client] of room.clients) {
    if (target === 0 || target === peerId || (target < 0 && -target !== peerId)) {
      if (client.readyState === client.OPEN) client.send(out);
    }
  }
}

function host(socket) {
  if (rooms.size >= MAX_ROOMS) return refuse(socket, "The online server is full. Try again later.");
  const code = newCode();
  if (!code) return refuse(socket, "The online server is full. Try again later.");
  const room = { code, host: socket, clients: new Map(), locked: false };
  rooms.set(code, room);
  socket.room = room;
  socket.peerId = 1;
  sendJson(socket, { op: "hosted", code });
  console.log(`room ${code} opened (${rooms.size} total)`);
}

function join(socket, message) {
  const code = String(message.code || "").toUpperCase();
  const room = rooms.get(code);
  if (!room) return refuse(socket, `No game with code ${code}. Check the code with the host.`);
  if (room.locked) return refuse(socket, "That game is not accepting players.");
  if (room.clients.size >= MAX_PLAYERS - 1) return refuse(socket, `That game is full (${MAX_PLAYERS} players).`);
  const peerId = Number(message.id);
  if (!Number.isInteger(peerId) || peerId < 2 || peerId > 2147483647 || room.clients.has(peerId)) {
    return refuse(socket, "Could not join, please try again.");
  }
  room.clients.set(peerId, socket);
  socket.room = room;
  socket.peerId = peerId;
  sendJson(socket, { op: "joined", id: peerId });
  sendJson(room.host, { op: "peer_connected", id: peerId });
  console.log(`room ${code}: player ${peerId} joined (${room.clients.size + 1} players)`);
}

function control(socket, text) {
  let message;
  try {
    message = JSON.parse(text);
  } catch {
    return;
  }
  if (!socket.room) {
    clearTimeout(socket.helloTimer);
    if (message.v !== PROTOCOL) return refuse(socket, "Your game version does not match the online server. Update the game.");
    if (message.op === "host") return host(socket);
    if (message.op === "join") return join(socket, message);
    return refuse(socket, "Unknown request.");
  }
  const room = socket.room;
  if (socket.peerId !== 1) return;
  if (message.op === "kick") {
    const client = room.clients.get(Number(message.id));
    if (client) refuse(client, "The host removed you from the game.");
  } else if (message.op === "lock") {
    room.locked = Boolean(message.locked);
  }
}

function closed(socket) {
  clearTimeout(socket.helloTimer);
  const room = socket.room;
  if (!room) return;
  socket.room = null;
  if (socket.peerId === 1) {
    rooms.delete(room.code);
    for (const client of room.clients.values()) refuse(client, "The host closed the game.");
    room.clients.clear();
    console.log(`room ${room.code} closed (${rooms.size} total)`);
  } else if (room.clients.get(socket.peerId) === socket) {
    room.clients.delete(socket.peerId);
    sendJson(room.host, { op: "peer_disconnected", id: socket.peerId });
    console.log(`room ${room.code}: player ${socket.peerId} left`);
  }
}

wss.on("connection", (socket) => {
  socket.alive = true;
  socket.room = null;
  socket.helloTimer = setTimeout(() => socket.terminate(), HELLO_TIMEOUT_MS);
  socket.on("pong", () => {
    socket.alive = true;
  });
  socket.on("message", (data, isBinary) => {
    socket.alive = true;
    if (isBinary) forward(socket, data);
    else control(socket, data.toString());
  });
  socket.on("close", () => closed(socket));
  socket.on("error", () => socket.terminate());
});

setInterval(() => {
  for (const socket of wss.clients) {
    if (!socket.alive) {
      socket.terminate();
      continue;
    }
    socket.alive = false;
    socket.ping();
  }
}, PING_MS);

server.listen(PORT, () => console.log(`Small Town relay listening on port ${PORT}`));
