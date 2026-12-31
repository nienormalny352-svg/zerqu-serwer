// Serwer pośredni ZerquGroup: trzyma grupy w pamięci i przekazuje wiadomości tylko w obrębie grupy.
const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;
const MAX_MEMBERS = 30;
const MAX_WAYPOINTS = 200;
const rooms = new Map(); // kod -> { password, members: Set<ws>, waypoints: Map<id, wp> }

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('ZerquGroup dziala');
});
const wss = new WebSocketServer({ server, maxPayload: 4096 });

const send = (ws, msg) => ws.readyState === 1 && ws.send(JSON.stringify(msg));
const str = (v, max) => (typeof v === 'string' ? v.slice(0, max) : '');
const num = (v) => (Number.isFinite(v) && Math.abs(v) <= 3.1e7 ? v : null);

function broadcast(room, msg, except) {
  for (const member of room.members) if (member !== except) send(member, msg);
}

function members(room) {
  broadcast(room, { type: 'MEMBERS', count: room.members.size });
}

function leave(ws) {
  const room = rooms.get(ws.room);
  if (!room) return;
  room.members.delete(ws);
  broadcast(room, { type: 'LOCATION_STOP', uuid: ws.uuid });
  ws.room = null;
  if (room.members.size === 0) rooms.delete(room.code);
  else members(room);
}

function enter(ws, msg) {
  const code = str(msg.group, 32).trim();
  const password = str(msg.password, 32);
  const name = str(msg.name, 16);
  const uuid = str(msg.uuid, 36);
  if (!code || !name || !uuid) return send(ws, { type: 'ERROR', message: 'Brak nazwy grupy lub gracza' });

  let room = rooms.get(code);
  if (msg.type === 'CREATE' && room && !msg.rejoin) return send(ws, { type: 'ERROR', message: 'Taka grupa już istnieje' });
  if (msg.type === 'JOIN' && !room && !msg.rejoin) return send(ws, { type: 'ERROR', message: 'Nie ma takiej grupy' });
  if (room && room.password !== password) return send(ws, { type: 'ERROR', message: 'Złe hasło' });
  if (room && room.members.size >= MAX_MEMBERS && !room.members.has(ws)) return send(ws, { type: 'ERROR', message: 'Grupa jest pełna' });

  if (ws.room !== code) leave(ws);
  if (!room) {
    room = { code, password, members: new Set(), waypoints: new Map() };
    rooms.set(code, room);
  }
  ws.room = code;
  ws.uuid = uuid;
  ws.playerName = name;
  room.members.add(ws);
  send(ws, { type: 'JOINED', group: code, waypoints: [...room.waypoints.values()] });
  members(room);
}

wss.on('connection', (ws) => {
  ws.alive = true;
  ws.budget = 40;
  ws.on('pong', () => (ws.alive = true));
  ws.on('error', () => {});
  ws.on('close', () => leave(ws));

  ws.on('message', (data) => {
    if (ws.budget-- <= 0) return; // ochrona przed spamem
    let msg;
    try { msg = JSON.parse(data); } catch { return; }
    if (!msg || typeof msg !== 'object') return;

    if (msg.type === 'CREATE' || msg.type === 'JOIN') return enter(ws, msg);
    if (msg.type === 'PING') return send(ws, { type: 'PONG' });

    const room = rooms.get(ws.room);
    if (!room) return;

    switch (msg.type) {
      case 'LEAVE':
        leave(ws);
        break;
      case 'WAYPOINT': {
        const x = num(msg.x), y = num(msg.y), z = num(msg.z);
        const id = str(msg.id, 36);
        if (x === null || y === null || z === null || !id) return;
        const old = room.waypoints.get(id);
        if (old && old.uuid !== ws.uuid) return;
        if (!old && room.waypoints.size >= MAX_WAYPOINTS) return;
        const wp = { id, uuid: ws.uuid, name: ws.playerName, x, y, z, dimension: str(msg.dimension, 64), server: str(msg.server, 128) };
        room.waypoints.set(id, wp);
        broadcast(room, { type: 'WAYPOINT', ...wp });
        break;
      }
      case 'WAYPOINT_REMOVE': {
        const wp = room.waypoints.get(str(msg.id, 36));
        if (!wp || wp.uuid !== ws.uuid) return; // usuwać może tylko autor
        room.waypoints.delete(wp.id);
        broadcast(room, { type: 'WAYPOINT_REMOVE', id: wp.id });
        break;
      }
      case 'LOCATION_UPDATE': {
        const x = num(msg.x), y = num(msg.y), z = num(msg.z);
        if (x === null || y === null || z === null) return;
        broadcast(room, { type: 'LOCATION_UPDATE', uuid: ws.uuid, name: ws.playerName, x, y, z,
          dimension: str(msg.dimension, 64), server: str(msg.server, 128) }, ws);
        break;
      }
      case 'LOCATION_STOP':
        broadcast(room, { type: 'LOCATION_STOP', uuid: ws.uuid }, ws);
        break;
    }
  });
});

setInterval(() => { for (const ws of wss.clients) ws.budget = 40; }, 1000);
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.alive) { ws.terminate(); continue; }
    ws.alive = false;
    ws.ping();
  }
}, 30000);

server.listen(PORT, () => console.log('ZerquGroup na porcie ' + PORT));
