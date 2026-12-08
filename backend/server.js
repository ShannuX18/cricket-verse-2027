import 'dotenv/config';
import { createHash } from 'node:crypto';
import express from 'express';
import cors from 'cors';
import http from 'node:http';
import { Server } from 'socket.io';
import { createClient } from '@supabase/supabase-js';
import {
  actAuction,
  clientAuctionState,
  createAuction,
  persistableAuction,
  releaseAuctionPlayer,
  restoreAuction,
  tickAuction
} from './auction-engine.js';

const PORT = Number(process.env.PORT || 3001);
const configuredOrigins = process.env.FRONTEND_ORIGINS;
const origins = (configuredOrigins || 'http://localhost:5500')
  .split(',').map(x => x.trim()).filter(Boolean);
const isProductionOrigin = origin => {
  try {
    const url = new URL(origin);
    return url.protocol === 'https:' &&
      url.origin === origin &&
      !['localhost', '127.0.0.1', '::1'].includes(url.hostname) &&
      !url.hostname.endsWith('.localhost');
  } catch {
    return false;
  }
};
if (process.env.NODE_ENV === 'production' &&
  (!configuredOrigins || !origins.length || origins.some(origin => !isProductionOrigin(origin)))) {
  console.error('FRONTEND_ORIGINS must contain exact public HTTPS origins in production.');
  process.exit(1);
}
const supabaseUrl = process.env.SUPABASE_URL;
const serviceKey = process.env.SUPABASE_SERVICE_ROLE_KEY;
if (!supabaseUrl || !serviceKey) {
  console.error('Missing SUPABASE_URL or SUPABASE_SERVICE_ROLE_KEY in environment.');
  process.exit(1);
}
const db = createClient(supabaseUrl, serviceKey, { auth: { persistSession: false } });
const app = express();
app.use(cors({ origin: origins, credentials: true }));
app.use(express.json({ limit: '2mb' }));
const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: origins, methods: ['GET', 'POST'], credentials: true },
  maxHttpBufferSize: 2e6,
  pingInterval: 25000,
  pingTimeout: 20000
});

// Online membership is ephemeral; room state and room ownership are persisted in Supabase.
const members = new Map(); // roomCode -> Map(socketId -> { id, name, role, presence })
const sockets = new Map(); // socketId -> roomCode
const disconnectTimers = new Map();
const auctions = new Map(); // roomCode -> authoritative auction context
const roomQueues = new Map();
const queuedTicks = new Set();
const RECONNECT_GRACE_MS = 45000;
const cleanCode = v => String(v || '').toLowerCase().trim();
const validCode = v => /^[a-z0-9]{4}$/.test(v);
const safeName = v => String(v || 'Player').trim().slice(0, 16) || 'Player';
const roomKey = (kind, code) => `${kind}-${code}`;
const hostKeyHash = token => createHash('sha256').update(String(token || '')).digest('hex');
const sendError = (ack, code, message) => ack?.({ ok: false, error: { code, message } });

async function getRoom(code) {
  const { data, error } = await db.from('cv_rooms').select('*').eq('room_code', code).maybeSingle();
  if (error) throw error;
  return data;
}
function peerList(code) { return [...(members.get(code)?.values() || [])].map(m => ({ peer: m.id, name: m.name, sameTab: false, presence: { ...(m.presence || {}), online: m.connected !== false } })); }
function broadcastPeers(code) {
  const room = members.get(code);
  if (!room) return;
  for (const [sid] of room) io.to(sid).emit('room:peers', peerList(code));
}

function enqueueRoom(code, task) {
  const previous = roomQueues.get(code) || Promise.resolve();
  const current = previous.then(task, task);
  roomQueues.set(code, current);
  return current.finally(() => {
    if (roomQueues.get(code) === current) roomQueues.delete(code);
  });
}

function publicAuctionState(context, now = Date.now()) {
  return clientAuctionState(context, now);
}

async function persistAuction(code, context) {
  const snapshot = persistableAuction(context);
  const state = context.state;
  const humanCount = state.teams.reduce((total, team) => total + (team.ns?.length || (team.pk ? 1 : 0)), 0);
  const presence = {
    hostPlayerId: state.hpk,
    host: {
      c: code, n: state.hn, k: humanCount, mx: state.cfg.maxH,
      ph: state.phase, m: state.cfg.mode, b: state.cfg.blind ? 1 : 0
    }
  };
  const { data, error } = await db.from('cv_rooms')
    .update({ state: snapshot, presence, host_name: state.hn, updated_at: new Date().toISOString() })
    .eq('room_code', code)
    .eq('room_kind', 'ipl')
    .select('room_code')
    .maybeSingle();
  if (error) throw error;
  if (!data) throw new Error('Auction room disappeared before its state was saved');
  auctions.set(code, context);
  io.to(roomKey('ipl', code)).emit('room:state', {
    peer: context.state.hpk,
    data: snapshot.client
  });
}

async function restoreRoomAuction(room) {
  if (room.room_kind !== 'ipl' || !room.state) return null;
  const context = restoreAuction(room.room_code, room.state);
  auctions.set(room.room_code, context);
  return context;
}

async function restoreOpenAuctions() {
  const { data, error } = await db.from('cv_rooms').select('room_code,room_kind,state')
    .eq('is_open', true).eq('room_kind', 'ipl').not('state', 'is', null);
  if (error) throw error;
  for (const room of data || []) {
    try {
      await restoreRoomAuction(room);
    } catch (restoreError) {
      console.error(`Could not restore auction room ${room.room_code}`, restoreError);
    }
  }
}

app.get('/health', (_req, res) => res.json({ ok: true, service: 'cricket-verse-realtime', timestamp: new Date().toISOString() }));
app.get('/api/rooms', async (_req, res) => {
  const { data, error } = await db.from('cv_rooms').select('room_code,room_kind,host_name,presence,updated_at,is_open').eq('is_open', true).order('updated_at', { ascending: false }).limit(50);
  if (error) return res.status(500).json({ error: 'Could not load rooms' });
  res.json({ rooms: data || [] });
});

io.on('connection', socket => {
  socket.on('room:join', async (input = {}, ack) => {
    try {
      const kind = input.kind === 'trn' ? 'trn' : 'ipl';
      const code = cleanCode(input.code);
      const playerId = String(input.playerId || '').slice(0, 80);
      const name = safeName(input.name);
      const asHost = !!input.asHost;
      const hostKey = asHost ? hostKeyHash(input.hostToken) : null;
      if (!validCode(code) || !playerId || (asHost && !/^[a-f0-9]{64}$/.test(String(input.hostToken || '')))) {
        return sendError(ack, 'bad_request', 'Invalid room code, player id, or host credential');
      }
      let room = await getRoom(code);
      if (asHost && !room && input.createIfMissing !== false) {
        const { data, error } = await db.from('cv_rooms').insert({
          room_code: code, room_kind: kind, host_id: hostKey, host_name: name,
          presence: { hostPlayerId: playerId, host: { c: code, n: name, k: 1, mx: 10, ph: 'waiting', m: kind } },
          last_host_seen_at: new Date().toISOString()
        }).select('*').single();
        if (error) return sendError(ack, error.code === '23505' ? 'room_exists' : 'database_error', 'Could not create room');
        room = data;
      } else if (!room || !room.is_open || room.room_kind !== kind) {
        return sendError(ack, 'room_not_found', 'Room not found or closed');
      }
      if (asHost && room.host_id !== hostKey) return sendError(ack, 'host_conflict', 'This room belongs to another host device');
      const savedHostId = room.state?.engine?.hpk || room.state?.hpk || room.state?.client?.hpk;
      if (!asHost && (room.presence?.hostPlayerId === playerId || savedHostId === playerId)) {
        return sendError(ack, 'use_host_rejoin', 'Use the host recovery option for this room');
      }
      if (kind === 'ipl' && room.state && !auctions.has(code)) await restoreRoomAuction(room);

      await socket.join(roomKey(kind, code));
      sockets.set(socket.id, code);
      if (!members.has(code)) members.set(code, new Map());
      const roomMembers = members.get(code);
      let priorMember = null;
      for (const [priorSocketId, prior] of roomMembers) {
        if (prior.id !== playerId) continue;
        priorMember = prior;
        clearTimeout(disconnectTimers.get(priorSocketId));
        disconnectTimers.delete(priorSocketId);
        roomMembers.delete(priorSocketId);
        sockets.delete(priorSocketId);
        io.sockets.sockets.get(priorSocketId)?.leave(roomKey(kind, code));
      }
      roomMembers.set(socket.id, { id: playerId, name, role: asHost ? 'host' : 'guest', hostKey, presence: priorMember?.presence || {}, connected: true });
      if (asHost) {
        await db.from('cv_rooms').update({ host_name: name, last_host_seen_at: new Date().toISOString(), updated_at: new Date().toISOString() }).eq('room_code', code);
      }
      const context = kind === 'ipl' ? auctions.get(code) : null;
      const savedState = context ? publicAuctionState(context) : room.state || null;
      const hostPlayerId = context?.state?.hpk || savedState?.hpk || room.state?.engine?.hpk
        || room.state?.client?.hpk || room.state?.hpk || room.presence?.hostPlayerId || null;
      ack?.({ ok: true, code, kind, role: asHost ? 'host' : 'guest', state: savedState, hostPlayerId, peers: peerList(code) });
      broadcastPeers(code);
      if (savedState) socket.emit('room:state', { peer: hostPlayerId, data: savedState, restored: true });
    } catch (err) {
      console.error('room:join', err);
      sendError(ack, 'server_error', 'Could not join room');
    }
  });

  socket.on('room:state', async (data, ack) => {
    const code = sockets.get(socket.id);
    if (!code) return sendError(ack, 'not_in_room', 'Join a room first');
    try {
      const member = members.get(code)?.get(socket.id);
      if (!member || member.role !== 'host') return sendError(ack, 'not_host', 'Only the host can publish auction state');
      if (!data || typeof data !== 'object') return sendError(ack, 'bad_state', 'Invalid room state');
      const room = await getRoom(code);
      if (room?.room_kind === 'ipl') return sendError(ack, 'server_authoritative', 'Auction state is managed by the server');
      const { error } = await db.from('cv_rooms').update({ state: data, updated_at: new Date().toISOString(), last_host_seen_at: new Date().toISOString() }).eq('room_code', code).eq('host_id', member.hostKey);
      if (error) return sendError(ack, 'database_error', 'Could not save room state');
      io.to(roomKey(room.room_kind, code)).emit('room:state', { peer: member.id, data });
      ack?.({ ok: true });
    } catch (err) { console.error('room:state', err); sendError(ack, 'server_error', 'Could not save state'); }
  });

  socket.on('room:auction:create', async (input = {}, ack) => {
    const code = sockets.get(socket.id);
    const member = code && members.get(code)?.get(socket.id);
    if (!member || member.role !== 'host') return sendError(ack, 'not_host', 'Only the room host can start the auction');
    try {
      await enqueueRoom(code, async () => {
        const room = await getRoom(code);
        if (!room || room.room_kind !== 'ipl' || room.host_id !== member.hostKey) {
          return sendError(ack, 'not_host', 'This auction room belongs to another host');
        }
        let context = auctions.get(code);
        let resumed = !!context;
        if (!context && room.state) {
          context = await restoreRoomAuction(room);
          resumed = !!context;
        }
        if (!context) context = createAuction(code, input.cfg || {}, member.id, member.name);
        context.state.hn = member.name;
        await persistAuction(code, context);
        ack?.({ ok: true, resumed, state: publicAuctionState(context) });
      });
    } catch (err) {
      console.error('room:auction:create', err);
      sendError(ack, 'database_error', 'Could not create or restore the auction');
    }
  });

  socket.on('room:act', async (data, ack) => {
    const code = sockets.get(socket.id);
    const member = code && members.get(code)?.get(socket.id);
    if (!member) return sendError(ack, 'not_in_room', 'Join a room first');
    try {
      await enqueueRoom(code, async () => {
        const room = await getRoom(code);
        if (room?.room_kind === 'ipl') {
          const current = auctions.get(code) || (room.state ? await restoreRoomAuction(room) : null);
          if (!current) return sendError(ack, 'auction_not_ready', 'The host has not initialized the auction');
          const context = restoreAuction(code, persistableAuction(current));
          if (!actAuction(context, data, member.id)) return sendError(ack, 'invalid_action', 'That auction action is not valid now');
          await persistAuction(code, context);
          ack?.({ ok: true });
          return;
        }
        const roomMembers = members.get(code);
        for (const [sid, target] of roomMembers) if (target.role === 'host') io.to(sid).emit('room:act', { peer: member.id, data });
        ack?.({ ok: true });
      });
    } catch (err) {
      console.error('room:act', err);
      sendError(ack, 'server_error', 'Could not apply auction action');
    }
  });

  socket.on('room:chat', (data, ack) => {
    const code = sockets.get(socket.id);
    const member = code && members.get(code)?.get(socket.id);
    if (!member) return sendError(ack, 'not_in_room', 'Join a room first');
    const room = members.get(code);
    const packet = { peer: member.id, name: member.name, data };
    for (const [sid] of room) io.to(sid).emit('room:chat', packet);
    ack?.({ ok: true });
  });

  socket.on('room:presence', async (presence = {}, ack) => {
    const code = sockets.get(socket.id);
    const member = code && members.get(code)?.get(socket.id);
    if (!member) return sendError(ack, 'not_in_room', 'Join a room first');
    member.presence = presence && typeof presence === 'object' ? presence : {};
    if (member.role === 'host') {
      const { data: room } = await db.from('cv_rooms').select('presence,room_kind').eq('room_code', code).maybeSingle();
      const merged = { ...(room?.presence || {}), ...member.presence };
      await db.from('cv_rooms').update({ presence: merged, host_name: member.name, last_host_seen_at: new Date().toISOString(), updated_at: new Date().toISOString() }).eq('room_code', code);
    }
    broadcastPeers(code);
    ack?.({ ok: true });
  });

  socket.on('room:kick', async (input = {}, ack) => {
    const code = sockets.get(socket.id);
    const member = code && members.get(code)?.get(socket.id);
    if (!member || member.role !== 'host') return sendError(ack, 'not_host', 'Only the host can remove a player');
    const roomMembers = members.get(code);
    const target = [...(roomMembers?.entries() || [])]
      .find(([, candidate]) => candidate.id === input.peer && candidate.role !== 'host');
    if (!target) return sendError(ack, 'player_not_found', 'Player is not in this room');
    const [targetSocketId] = target;
    const targetSocket = io.sockets.sockets.get(targetSocketId);
    targetSocket?.emit('room:kick', { by: member.id });
    targetSocket?.leave(roomKey('ipl', code));
    targetSocket?.leave(roomKey('trn', code));
    sockets.delete(targetSocketId);
    clearTimeout(disconnectTimers.get(targetSocketId));
    disconnectTimers.delete(targetSocketId);
    await removeMember(code, targetSocketId, true);
    ack?.({ ok: true });
  });

  socket.on('room:leave', async (_data, ack) => {
    await leaveSocket(socket, true);
    ack?.({ ok: true });
  });

  socket.on('disconnect', () => disconnectSocket(socket));
});

function disconnectSocket(socket) {
  const code = sockets.get(socket.id);
  if (!code) return;
  sockets.delete(socket.id);
  const member = members.get(code)?.get(socket.id);
  if (!member) return;
  member.connected = false;
  const timer = setTimeout(() => {
    disconnectTimers.delete(socket.id);
    removeMember(code, socket.id).catch(err => console.error('disconnect cleanup', err));
  }, RECONNECT_GRACE_MS);
  disconnectTimers.set(socket.id, timer);
  broadcastPeers(code);
}

async function leaveSocket(socket, explicit = false) {
  const code = sockets.get(socket.id);
  if (!code) return;
  sockets.delete(socket.id);
  clearTimeout(disconnectTimers.get(socket.id));
  disconnectTimers.delete(socket.id);
  await removeMember(code, socket.id, explicit);
}

async function removeMember(code, socketId, explicit = false) {
  const room = members.get(code);
  const member = room?.get(socketId);
  room?.delete(socketId);
  if (room && room.size === 0) members.delete(code);
  if (explicit && member?.role === 'guest' && auctions.has(code)) {
    try {
      await enqueueRoom(code, async () => {
        const current = auctions.get(code);
        if (!current) return;
        const context = restoreAuction(code, persistableAuction(current));
        if (releaseAuctionPlayer(context, member.id)) await persistAuction(code, context);
      });
    } catch (err) {
      console.error(`Could not release departing auction player from ${code}`, err);
    }
  }
  // Keep the saved room and state after host disconnection for credentialed recovery.
  broadcastPeers(code);
}

setInterval(() => {
  for (const [code] of auctions) {
    if (queuedTicks.has(code)) continue;
    queuedTicks.add(code);
    enqueueRoom(code, async () => {
      try {
        const current = auctions.get(code);
        if (!current) return;
        const now = Date.now();
        const context = restoreAuction(code, persistableAuction(current, now), now);
        if (tickAuction(context, now)) await persistAuction(code, context);
      } finally {
        queuedTicks.delete(code);
      }
    }).catch(err => {
      queuedTicks.delete(code);
      console.error(`Auction timer failed for room ${code}`, err);
    });
  }
}, 200);

async function startServer() {
  try {
    await restoreOpenAuctions();
  } catch (err) {
    console.error('Could not restore saved auctions; room joins will attempt recovery from Supabase', err);
  }
  server.listen(PORT, () => console.log(`Cricket Verse Socket.IO server listening on ${PORT}`));
}

startServer();
