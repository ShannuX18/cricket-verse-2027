
import 'dotenv/config';
import { createHash, randomBytes, timingSafeEqual } from 'node:crypto';
import express from 'express';
import cors from 'cors';
import http from 'node:http';
import { Server } from 'socket.io';
import { createClient } from '@supabase/supabase-js';
import attachRoomPassword from './cv-room-password.js';
import {
  actAuction,
  clientAuctionState,
  createAuction,
  persistableAuction,
  renameAuctionPlayer,
  transferAuctionHost,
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
attachRoomPassword(io);

// Online membership is ephemeral; room state and room ownership are persisted in Supabase.
const members = new Map(); // roomCode -> Map(socketId -> { id, name, role, presence })
const sockets = new Map(); // socketId -> roomCode
const disconnectTimers = new Map();
const auctions = new Map(); // roomCode -> authoritative auction context
const roomRosters = new Map(); // roomCode -> Map(playerId -> persisted presence)
const roomQueues = new Map();
const legacyRecoveryRequests = new Map(); // requestId -> one-time host approval request
const queuedTicks = new Set();
const DIRECTORY_EPOCH = Date.now();
let directorySequence = 0;
let directoryQueue = Promise.resolve();
const RECONNECT_GRACE_MS = 45000;
// A host refresh includes the compulsory name prompt, which routinely takes longer than a few
// seconds. Hand host authority to a participant only after a realistic reconnect window; the
// server-side auction keeps running in the meantime, so nothing stalls while the host returns.
const HOST_RECONNECT_GRACE_MS = Math.max(1000, Number(process.env.HOST_RECONNECT_GRACE_MS) || 60000);
// Timer heartbeats are broadcast every second but only persisted when the auction actually
// changed, or at most this often, so Supabase writes no longer delay live updates.
const HEARTBEAT_PERSIST_MS = 10000;
const LEGACY_RECOVERY_TIMEOUT_MS = 2 * 60 * 1000;
const OFFLINE_ROSTER_RETENTION_MS = 30 * 24 * 60 * 60 * 1000;
const cleanCode = v => String(v || '').toLowerCase().trim();
const validCode = v => /^[a-z0-9]{4}$/.test(v);
const safeName = v => String(v || 'Player').trim().slice(0, 16) || 'Player';
const roomKey = (kind, code) => `${kind}-${code}`;
const hostKeyHash = token => createHash('sha256').update(String(token || '')).digest('hex');
const rejoinTokenHash = token => createHash('sha256').update(String(token || '')).digest('hex');
const validRejoinToken = token => typeof token === 'string' && /^[a-f0-9]{64}$/.test(token);
const hashesMatch = (left, right) => {
  if (typeof left !== 'string' || typeof right !== 'string' || !/^[a-f0-9]{64}$/.test(left)
    || !/^[a-f0-9]{64}$/.test(right)) return false;
  return timingSafeEqual(Buffer.from(left, 'hex'), Buffer.from(right, 'hex'));
};
const sendError = (ack, code, message) => ack?.({ ok: false, error: { code, message } });
const isMissingFranchiseClaimFunction = error => ['PGRST202', '42883'].includes(error?.code)
  || /claim_auction_franchise.{0,100}(not found|does not exist)/i.test(error?.message || '');
const validRoomKinds = new Set(['ipl', 'trn']);

function finishLegacyRecoveryRequest(requestId, result) {
  const request = legacyRecoveryRequests.get(requestId);
  if (!request) return false;
  clearTimeout(request.timer);
  legacyRecoveryRequests.delete(requestId);
  io.to(request.guestSocketId).emit('room:legacy:result', { requestId, ...result });
  return true;
}

function cancelLegacyRecoveryRequestsForSocket(socketId) {
  for (const [requestId, request] of legacyRecoveryRequests) {
    if (request.guestSocketId === socketId || request.hostSocketId === socketId) {
      finishLegacyRecoveryRequest(requestId, {
        ok: false, error: { code: 'request_cancelled', message: 'The host or requester disconnected. Try again.' }
      });
    }
  }
}

async function getRoom(code) {
  const { data, error } = await db.from('cv_rooms').select('*').eq('room_code', code).maybeSingle();
  if (error) throw error;
  return data;
}
function rosterFor(room) {
  const roster = roomRosters.get(room.room_code) || new Map();
  for (const player of Array.isArray(room.presence?.players) ? room.presence.players : []) {
    if (!player || typeof player.id !== 'string' || !player.id || player.id.length > 80) continue;
    roster.set(player.id, {
      id: player.id,
      name: safeName(player.name),
      role: player.role === 'host' ? 'host' : 'guest',
      online: player.online === true,
      left: player.left === true,
      lastSeenAt: typeof player.lastSeenAt === 'string' ? player.lastSeenAt : null,
      disconnectedAt: typeof player.disconnectedAt === 'string' ? player.disconnectedAt : null,
      ...(typeof player.credentialHash === 'string' && /^[a-f0-9]{64}$/.test(player.credentialHash)
        ? { credentialHash: player.credentialHash } : {}),
      ...(Number.isInteger(player.franchise) && player.franchise >= 0
        ? { franchise: player.franchise } : {})
    });
  }
  const hostId = room.presence?.hostPlayerId;
  if (typeof hostId === 'string' && hostId && !roster.has(hostId)) {
    roster.set(hostId, {
      id: hostId, name: safeName(room.host_name), role: 'host', online: false,
      lastSeenAt: null, disconnectedAt: null
    });
  }
  roomRosters.set(room.room_code, roster);
  return roster;
}
function peerList(code) {
  const roster = new Map(roomRosters.get(code) || []);
  for (const member of members.get(code)?.values() || []) {
    roster.set(member.id, {
      id: member.id, name: member.name, role: member.role,
      online: member.connected !== false, left: false
    });
  }
  return [...roster.values()].filter(player => !player.left).map(player => ({
    peer: player.id,
    name: player.name,
    sameTab: false,
    presence: {
      role: player.role,
      online: player.online === true,
      lastSeenAt: player.lastSeenAt || null,
      disconnectedAt: player.disconnectedAt || null
    }
  }));
}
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

const persistedSignatures = new Map(); // roomCode -> { signature, savedAt }
const VOLATILE_STATE_KEYS = new Set(['sw', 'swRun', 'swS', 'openIn', 'left']);
function auctionSignature(context) {
  return JSON.stringify(context.state, (key, value) => VOLATILE_STATE_KEYS.has(key) ? undefined : value);
}
function emitAuctionState(code, context) {
  io.to(roomKey('ipl', code)).emit('room:state', {
    peer: context.state.hpk,
    data: clientAuctionState(context)
  });
}

// Non-claim auction changes are committed to the authoritative in-memory engine and broadcast
// to every participant immediately; the Supabase write follows. Franchise claims still persist
// first through the row-locked RPC so duplicate ownership is impossible.
async function commitAuction(code, context, { persist = true } = {}) {
  auctions.set(code, context);
  emitAuctionState(code, context);
  if (!persist) return true;
  try {
    await persistAuction(code, context, null, { broadcast: false });
  } catch (error) {
    persistedSignatures.delete(code); // the next timer tick retries the save
    console.error(`Could not save auction room ${code}; it will be retried`, error);
  }
  return true;
}

async function persistAuction(code, context, claim = null, { broadcast = true } = {}) {
  const snapshot = persistableAuction(context);
  const state = context.state;
  const humanCount = state.teams.reduce((total, team) => total + (team.ns?.length || (team.pk ? 1 : 0)), 0);
  const room = await getRoom(code);
  if (!room) throw new Error('Auction room disappeared before its state was saved');
  const roster = rosterFor(room);
  const stateOwner = (team, id) => (Array.isArray(team.ns) && team.ns.length
    ? team.ns : team.pk ? [{ pk: team.pk }] : []).some(owner => owner.pk === id);
  for (const [id, player] of roster) {
    if (player.role !== 'guest') continue;
    const franchise = state.teams.findIndex(team => stateOwner(team, id));
    roster.set(id, { ...player, franchise: franchise >= 0 ? franchise : null });
  }
  const presence = {
    ...(room.presence || {}),
    hostPlayerId: state.hpk,
    host: {
      c: code, n: state.hn, k: humanCount, mx: state.cfg.maxH,
      ph: state.phase, m: state.cfg.mode, b: state.cfg.blind ? 1 : 0
    },
    players: [...roster.values()]
  };
  const updatedAt = new Date().toISOString();
  if (claim) {
    const { data, error } = await db.rpc('claim_auction_franchise', {
      p_room_code: code,
      p_team_index: claim.teamIndex,
      p_franchise_index: claim.franchiseIndex,
      p_player_id: claim.playerId,
      p_state: snapshot,
      p_presence: presence,
      p_host_name: state.hn,
      p_updated_at: updatedAt
    });
    if (error) throw error;
    if (data !== true) return false;
  } else {
    const { data, error } = await db.from('cv_rooms')
      .update({
        state: snapshot, presence, host_name: state.hn,
        is_open: room.is_open && state.phase !== 'done', updated_at: updatedAt
      })
      .eq('room_code', code)
      .eq('room_kind', 'ipl')
      .select('room_code')
      .maybeSingle();
    if (error) throw error;
    if (!data) throw new Error('Auction room disappeared before its state was saved');
  }
  auctions.set(code, context);
  persistedSignatures.set(code, { signature: auctionSignature(context), savedAt: Date.now() });
  if (broadcast) {
    io.to(roomKey('ipl', code)).emit('room:state', {
      peer: state.hpk,
      data: snapshot.client
    });
  }
  if (state.phase === 'done') await publishPublicRooms();
  return true;
}

async function broadcastFranchiseAvailability(code) {
  const room = await getRoom(code);
  if (!room?.is_open) return;
  let context = room.room_kind === 'ipl' ? auctions.get(code) : null;
  if (room.room_kind === 'ipl' && room.state && !context) context = await restoreRoomAuction(room);
  if (!context) return;
  const roster = rosterFor(room);
  const occupied = new Set([...(members.get(code)?.values() || [])].map(member => member.id));
  const state = publicAuctionState(context);
  const availableCandidates = [...roster.values()]
    .filter(player => player.role === 'guest' && !occupied.has(player.id))
    .map(player => {
      const teamIndex = auctionTeamIndex(context.state, player.id);
      if (teamIndex < 0) return null;
      return {
        playerId: player.id,
        name: player.name,
        online: player.online,
        teamIndex,
        franchiseIndex: Number.isInteger(context.state.teams[teamIndex]?.bs)
          ? context.state.teams[teamIndex].bs : teamIndex,
        state,
        available: true
      };
    })
    .filter(Boolean);
  io.to(roomKey(room.room_kind, code)).emit('room:franchise:update', { availableCandidates });
}

async function publicRooms(now = Date.now()) {
  const { data, error } = await db.from('cv_rooms')
    .select('room_code,room_kind,host_name,presence,updated_at,is_open,state')
    .eq('is_open', true)
    .order('updated_at', { ascending: false })
    .limit(1000);
  if (error) throw error;
  const unique = new Map();
  for (const room of data || []) {
    const hasConnectedPlayer = [...(members.get(room.room_code)?.values() || [])]
      .some(member => member.connected !== false);
    const updatedAt = Date.parse(room.updated_at);
    const host = room.presence?.host;
    const phase = room.state?.engine?.phase || room.state?.client?.phase || room.state?.phase || host?.ph;
    if (!hasConnectedPlayer
      || !validCode(room.room_code) || !validRoomKinds.has(room.room_kind) || room.is_open !== true
      || !Number.isFinite(updatedAt) || updatedAt > now + 5 * 60 * 1000
      || !host || host.c !== room.room_code || typeof host.n !== 'string' || !host.n.trim()
      || phase === 'done' || phase === 'completed') continue;
    if (!unique.has(room.room_code)) unique.set(room.room_code, room);
  }
  return [...unique.values()].slice(0, 50).map(room => {
    const host = room.presence.host;
    return {
      room_code: room.room_code,
      room_kind: room.room_kind,
      host_name: safeName(room.host_name),
      updated_at: room.updated_at,
      presence: {
        host: {
          c: room.room_code,
          n: safeName(host.n),
          k: Math.max(0, Number(host.k) || 0),
          mx: Math.max(0, Number(host.mx) || 0),
          ph: String(host.ph || 'waiting').slice(0, 10),
          m: String(host.m || 'mini').slice(0, 6),
          b: host.b ? 1 : 0
        }
      }
    };
  });
}

function queuePublicRoomSnapshot(target = null) {
  const current = directoryQueue.then(async () => {
    const snapshot = {
      rooms: await publicRooms(),
      revision: { epoch: DIRECTORY_EPOCH, sequence: ++directorySequence }
    };
    target?.emit('rooms:update', snapshot);
    return snapshot;
  });
  directoryQueue = current.then(() => undefined, () => undefined);
  return current;
}

function publishPublicRooms(target = io) {
  return queuePublicRoomSnapshot(target);
}

async function saveParticipantPresence(room, member, online, now = Date.now(), extraPresence = {}) {
  const roster = rosterFor(room);
  const previous = roster.get(member.id);
  const timestamp = new Date(now).toISOString();
  const participant = {
    id: member.id,
    name: safeName(member.name),
    role: member.role === 'host' ? 'host' : 'guest',
    online,
    left: member.left === true,
    lastSeenAt: timestamp,
    disconnectedAt: online ? null : previous?.disconnectedAt || timestamp,
    ...((member.credentialHash || previous?.credentialHash)
      ? { credentialHash: member.credentialHash || previous.credentialHash } : {}),
    ...(Number.isInteger(member.franchise) ? { franchise: member.franchise }
      : Number.isInteger(previous?.franchise) ? { franchise: previous.franchise } : {})
  };
  roster.set(member.id, participant);
  const presence = {
    ...(room.presence || {}),
    ...extraPresence,
    ...(member.role === 'host' ? { hostPlayerId: member.id } : {}),
    ...(member.role === 'host' && online ? { hostTransferPending: false } : {}),
    players: [...roster.values()]
  };
  const update = {
    presence,
    updated_at: timestamp,
    ...(member.role === 'host'
      ? { host_name: participant.name, last_host_seen_at: timestamp }
      : {})
  };
  const { data, error } = await db.from('cv_rooms').update(update)
    .eq('room_code', room.room_code).select('room_code').maybeSingle();
  if (error) throw error;
  if (!data) throw new Error('Room disappeared before participant presence was saved');
  room.presence = presence;
  room.updated_at = timestamp;
  return participant;
}

async function setParticipantPresence(code, member, online) {
  return enqueueRoom(code, async () => {
    if (!online && [...(members.get(code)?.values() || [])]
      .some(current => current.id === member.id && current !== member && current.connected !== false)) return;
    const room = await getRoom(code);
    if (!room) return;
    await saveParticipantPresence(room, member, online);
  });
}

async function cleanupClosedRoomPresence() {
  const cutoff = Date.now() - OFFLINE_ROSTER_RETENTION_MS;
  const { data, error } = await db.from('cv_rooms').select('room_code,presence,is_open')
    .eq('is_open', false).limit(1000);
  if (error) throw error;
  for (const room of data || []) {
    const roster = rosterFor(room);
    let changed = false;
    for (const [id, player] of roster) {
      const disconnectedAt = Date.parse(player.disconnectedAt);
      if (player.online || !Number.isFinite(disconnectedAt) || disconnectedAt > cutoff) continue;
      roster.delete(id);
      changed = true;
    }
    if (!changed) continue;
    const presence = { ...(room.presence || {}), players: [...roster.values()] };
    const { error: updateError } = await db.from('cv_rooms').update({ presence })
      .eq('room_code', room.room_code);
    if (updateError) throw updateError;
  }
}

async function restoreRoomPresence() {
  const { data, error } = await db.from('cv_rooms')
    .select('room_code,room_kind,host_name,presence,is_open,updated_at')
    .eq('is_open', true).limit(1000);
  if (error) throw error;
  const timestamp = new Date().toISOString();
  for (const room of data || []) {
    const roster = rosterFor(room);
    let changed = false;
    for (const [id, player] of roster) {
      if (!player.online) continue;
      roster.set(id, { ...player, online: false, disconnectedAt: timestamp });
      changed = true;
    }
    if (!changed) continue;
    const presence = { ...(room.presence || {}), players: [...roster.values()] };
    const { error: updateError } = await db.from('cv_rooms').update({ presence })
      .eq('room_code', room.room_code);
    if (updateError) throw updateError;
  }
}

async function restoreRoomAuction(room) {
  if (room.room_kind !== 'ipl' || !room.state) return null;
  const context = restoreAuction(room.room_code, room.state);
  auctions.set(room.room_code, context);
  return context;
}

function auctionTeamIndex(state, playerId) {
  return state?.teams?.findIndex(team =>
    (Array.isArray(team.ns) && team.ns.length ? team.ns : team.pk ? [{ pk: team.pk }] : [])
      .some(owner => owner.pk === playerId)) ?? -1;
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

// Public-only Supabase Auth configuration for the frontend browser client.
// Never exposes SUPABASE_SERVICE_ROLE_KEY.
app.get('/api/auth-config', (_req, res) => {
  res.set('Cache-Control', 'no-store');
  const anonKey = (process.env.SUPABASE_ANON_KEY || process.env.SUPABASE_PUBLISHABLE_KEY || '').trim();
  const isSecret = anonKey.startsWith('sb_secret_');
  let isServiceRole = false;
  const jwtParts = anonKey.split('.');
  if (jwtParts.length === 3) {
    try {
      const payload = JSON.parse(Buffer.from(jwtParts[1], 'base64url').toString('utf8'));
      isServiceRole = payload?.role === 'service_role';
    } catch { /* ignore non-JWT publishable keys */ }
  }
  if (!supabaseUrl || !anonKey || isSecret || isServiceRole || anonKey === serviceKey) {
    return res.json({ enabled: false, supabaseUrl: null, supabaseAnonKey: null });
  }
  res.json({ enabled: true, supabaseUrl: supabaseUrl.replace(/\/$/, ''), supabaseAnonKey: anonKey });
});
app.get('/api/rooms', async (_req, res) => {
  try {
    res.set('Cache-Control', 'no-store');
    res.json(await queuePublicRoomSnapshot());
  } catch (error) {
    console.error('rooms:list', error);
    res.set('Cache-Control', 'no-store');
    res.status(500).json({ error: 'Could not load rooms' });
  }
});

// Direct room-code lookup. Unlike the public directory, a room stays joinable by its code even
// while nobody is connected to this backend (for example right after a restart) or when it falls
// outside the 50 most recent public rooms.
app.get('/api/rooms/:code', async (req, res) => {
  res.set('Cache-Control', 'no-store');
  const code = cleanCode(req.params.code);
  if (!validCode(code)) return res.status(400).json({ error: 'Invalid room code' });
  try {
    const room = await getRoom(code);
    const phase = room?.state?.engine?.phase || room?.state?.client?.phase || room?.state?.phase
      || room?.presence?.host?.ph;
    if (!room || room.is_open !== true || !validRoomKinds.has(room.room_kind)
      || phase === 'done' || phase === 'completed') {
      return res.status(404).json({ error: 'Room not found or closed' });
    }
    res.json({ room_code: room.room_code, room_kind: room.room_kind });
  } catch (error) {
    console.error('rooms:lookup', error);
    res.status(500).json({ error: 'Could not look up room' });
  }
});

io.on('connection', socket => {
  publishPublicRooms(socket).catch(err => console.error('rooms:initial snapshot', err));

  socket.on('room:recover', async (input = {}, ack) => {
    try {
      const kind = input.kind === 'trn' ? 'trn' : 'ipl';
      const code = cleanCode(input.code);
      const credentials = Array.isArray(input.credentials) ? input.credentials.slice(0, 10) : [];
      if (!validCode(code) || !credentials.every(entry => validRejoinToken(entry?.rejoinToken))) {
        return sendError(ack, 'bad_request', 'Invalid room code or recovery credential');
      }
      const candidates = await enqueueRoom(code, async () => {
        const room = await getRoom(code);
        if (!room?.is_open || room.room_kind !== kind) return { candidates: [], legacyCandidates: [] };
        const roster = rosterFor(room);
        let context = auctions.get(code);
        if (kind === 'ipl' && room.state && !context) context = await restoreRoomAuction(room);
        const state = context ? publicAuctionState(context) : room.state || null;
        const describe = player => {
          const teamIndex = auctionTeamIndex(context?.state || room.state?.engine, player.id);
          return {
            playerId: player.id,
            name: player.name,
            online: player.online,
            teamIndex,
            franchiseIndex: teamIndex >= 0
              ? (Number.isInteger(context?.state?.teams[teamIndex]?.bs)
                ? context.state.teams[teamIndex].bs : teamIndex)
              : -1,
            state
          };
        };
        const matches = [];
        for (const [credentialIndex, entry] of credentials.entries()) {
          const tokenHash = rejoinTokenHash(entry.rejoinToken);
          const player = [...roster.values()].find(candidate => candidate.role === 'guest'
            && hashesMatch(candidate.credentialHash, tokenHash));
          if (!player || matches.some(candidate => candidate.playerId === player.id)) continue;
          matches.push({
            ...describe(player),
            credentialIndex,
          });
        }
        const legacyCandidates = [...roster.values()]
          .filter(player => player.role === 'guest' && !player.credentialHash)
          .map(player => ({ ...describe(player), legacy: true }));
        const occupied = new Set([...(members.get(code)?.values() || [])]
          .map(member => member.id));
        const availableCandidates = [...roster.values()]
          .filter(player => player.role === 'guest'
            && !occupied.has(player.id)
            && auctionTeamIndex(context?.state || room.state?.engine, player.id) >= 0)
          .map(player => ({ ...describe(player), available: true }));
        return { candidates: matches, legacyCandidates: [], availableCandidates };
      });
      ack?.({ ok: true, ...candidates });
    } catch (err) {
      console.error('room:recover', err);
      sendError(ack, 'server_error', 'Could not verify the recovery credential');
    }
  });

  socket.on('room:legacy:request', async (input = {}, ack) => {
    const kind = input.kind === 'trn' ? 'trn' : 'ipl';
    const code = cleanCode(input.code);
    const playerId = typeof input.playerId === 'string' ? input.playerId.slice(0, 80) : '';
    if (!validCode(code) || !playerId) {
      return sendError(ack, 'bad_request', 'Invalid room or saved player identity');
    }
    try {
      const outcome = await enqueueRoom(code, async () => {
        const room = await getRoom(code);
        if (!room?.is_open || room.room_kind !== kind) {
          return { error: { code: 'room_not_found', message: 'Room not found or closed' } };
        }
        const player = rosterFor(room).get(playerId);
        if (!player || player.role !== 'guest') {
          return { error: { code: 'player_not_found', message: 'Saved participant was not found' } };
        }
        if (player.credentialHash) {
          return { error: { code: 'secure_recovery_available', message: 'Use the saved recovery code for this player' } };
        }
        const host = [...(members.get(code)?.entries() || [])]
          .find(([, member]) => member.role === 'host' && member.connected !== false);
        if (!host) return { error: { code: 'host_offline', message: 'The host must be online to approve legacy recovery' } };
        if ([...legacyRecoveryRequests.values()].some(request =>
          request.code === code && request.playerId === playerId)) {
          return { error: { code: 'request_pending', message: 'A recovery request is already waiting for the host' } };
        }
        const context = auctions.get(code);
        const teamIndex = auctionTeamIndex(context?.state || room.state?.engine, playerId);
        const franchiseIndex = teamIndex >= 0
          ? (Number.isInteger(context?.state?.teams[teamIndex]?.bs) ? context.state.teams[teamIndex].bs : teamIndex)
          : -1;
        const requestId = randomBytes(16).toString('hex');
        const request = {
          code, kind, playerId, guestSocketId: socket.id, hostSocketId: host[0],
          timer: setTimeout(() => finishLegacyRecoveryRequest(requestId, {
            ok: false, error: { code: 'request_expired', message: 'The host did not respond. Try again.' }
          }), LEGACY_RECOVERY_TIMEOUT_MS)
        };
        legacyRecoveryRequests.set(requestId, request);
        io.to(host[0]).emit('room:legacy:approval:request', {
          requestId, roomCode: code, playerId, name: player.name, teamIndex, franchiseIndex
        });
        return { requestId };
      });
      if (outcome.error) return sendError(ack, outcome.error.code, outcome.error.message);
      ack?.({ ok: true, requestId: outcome.requestId });
    } catch (err) {
      console.error('room:legacy:request', err);
      sendError(ack, 'server_error', 'Could not request host approval');
    }
  });

  socket.on('room:legacy:decision', async (input = {}, ack) => {
    const requestId = typeof input.requestId === 'string' ? input.requestId : '';
    const code = sockets.get(socket.id);
    const host = code && members.get(code)?.get(socket.id);
    if (!host || host.role !== 'host') return sendError(ack, 'not_host', 'Only the current host can approve recovery');
    const request = legacyRecoveryRequests.get(requestId);
    if (!request || request.code !== code || request.hostSocketId !== socket.id) {
      return sendError(ack, 'request_not_found', 'This recovery request is no longer available');
    }
    if (input.approved !== true) {
      finishLegacyRecoveryRequest(requestId, {
        ok: false, error: { code: 'request_denied', message: 'The host declined the recovery request' }
      });
      ack?.({ ok: true });
      return;
    }
    try {
      const result = await enqueueRoom(code, async () => {
        if (legacyRecoveryRequests.get(requestId) !== request
          || members.get(code)?.get(socket.id) !== host || host.connected === false) {
          return { error: { code: 'request_cancelled', message: 'The approval request is no longer active' } };
        }
        const room = await getRoom(code);
        if (!room?.is_open || room.room_kind !== request.kind || room.host_id !== host.hostKey) {
          return { error: { code: 'room_not_found', message: 'Room is no longer available' } };
        }
        const player = rosterFor(room).get(request.playerId);
        if (!player || player.role !== 'guest' || player.credentialHash) {
          return { error: { code: 'identity_conflict', message: 'This participant can no longer be recovered this way' } };
        }
        if (!io.sockets.sockets.get(request.guestSocketId)?.connected) {
          return { error: { code: 'requester_disconnected', message: 'The requester disconnected. Try again.' } };
        }
        const rejoinToken = randomBytes(32).toString('hex');
        const received = await new Promise(resolve => {
          io.to(request.guestSocketId).timeout(5000).emit('room:legacy:credential:offer', {
            requestId, rejoinToken
          }, (error, acknowledgements) => {
            resolve(!error && acknowledgements?.some(response => response?.ok === true));
          });
        });
        if (!received) {
          return { error: { code: 'credential_delivery_failed', message: 'Could not securely deliver the recovery code. Try again.' } };
        }
        if (legacyRecoveryRequests.get(requestId) !== request
          || members.get(code)?.get(socket.id) !== host || host.connected === false) {
          return { error: { code: 'request_cancelled', message: 'The approval request is no longer active' } };
        }
        await saveParticipantPresence(room, {
          id: player.id, name: player.name, role: 'guest',
          credentialHash: rejoinTokenHash(rejoinToken), franchise: player.franchise
        }, player.online);
        return { ok: true };
      });
      if (result.error) {
        finishLegacyRecoveryRequest(requestId, { ok: false, error: result.error });
        return sendError(ack, result.error.code, result.error.message);
      }
      finishLegacyRecoveryRequest(requestId, { ok: true });
      ack?.({ ok: true });
    } catch (err) {
      console.error('room:legacy:decision', err);
      finishLegacyRecoveryRequest(requestId, {
        ok: false, error: { code: 'server_error', message: 'Could not save the approved recovery credential' }
      });
      sendError(ack, 'server_error', 'Could not save the approved recovery credential');
    }
  });

  socket.on('room:join', async (input = {}, ack) => {
    try {
      const kind = input.kind === 'trn' ? 'trn' : 'ipl';
      const code = cleanCode(input.code);
      let playerId = String(input.playerId || '').slice(0, 80);
      const recoveryPlayerId = typeof input.recoveryPlayerId === 'string'
        ? input.recoveryPlayerId.slice(0, 80) : '';
      const name = safeName(input.name);
      const asHost = !!input.asHost;
      const rejoinToken = asHost ? null
        : validRejoinToken(input.rejoinToken) ? input.rejoinToken : randomBytes(32).toString('hex');
      const credentialHash = rejoinToken ? rejoinTokenHash(rejoinToken) : null;
      const hostKey = asHost ? hostKeyHash(input.hostToken) : null;
      if (!validCode(code) || !playerId || (asHost && !/^[a-f0-9]{64}$/.test(String(input.hostToken || '')))) {
        return sendError(ack, 'bad_request', 'Invalid room code, player id, or host credential');
      }
      let room = await getRoom(code);
      if (asHost && !room && input.createIfMissing !== false) {
        const { data, error } = await db.from('cv_rooms').insert({
          room_code: code, room_kind: kind, host_id: hostKey, host_name: name,
          presence: { hostPlayerId: playerId, host: { c: code, n: name, k: 1, mx: 10, ph: 'waiting', m: kind } },
          last_host_seen_at: new Date().toISOString(), updated_at: new Date().toISOString()
        }).select('*').single();
        if (error) return sendError(ack, error.code === '23505' ? 'room_exists' : 'database_error', 'Could not create room');
        room = data;
      } else if (!room || !room.is_open || room.room_kind !== kind) {
        return sendError(ack, 'room_not_found', 'Room not found or closed');
      }
      if (asHost && room.host_id !== hostKey) return sendError(ack, 'host_conflict', 'This room belongs to another host device');
      const savedHostId = room.state?.engine?.hpk || room.state?.hpk || room.state?.client?.hpk
        || room.presence?.hostPlayerId;
      if (asHost && savedHostId) playerId = String(savedHostId).slice(0, 80);
      if (!asHost && (room.presence?.hostPlayerId === playerId || savedHostId === playerId)) {
        return sendError(ack, 'use_host_rejoin', 'Use the host recovery option for this room');
      }
      if (kind === 'ipl' && room.state && !auctions.has(code)) await restoreRoomAuction(room);

      const previousCode = sockets.get(socket.id);
      if (previousCode && previousCode !== code) await leaveSocket(socket);
      let joinFailure = null;
      const joined = await enqueueRoom(code, async () => {
        const currentRoom = await getRoom(code);
        if (!currentRoom || !currentRoom.is_open || currentRoom.room_kind !== kind) return false;
        const currentHostId = currentRoom.state?.engine?.hpk || currentRoom.state?.hpk || currentRoom.state?.client?.hpk
          || currentRoom.presence?.hostPlayerId;
        if (asHost && currentRoom.host_id !== hostKey) return false;
        if (asHost && currentHostId) playerId = String(currentHostId).slice(0, 80);
        if (!asHost && currentHostId === playerId) {
          joinFailure = { code: 'use_host_rejoin', message: 'Use the host recovery option for this room' };
          return false;
        }

        let context = kind === 'ipl' ? auctions.get(code) : null;
        if (kind === 'ipl' && currentRoom.state && !context) context = await restoreRoomAuction(currentRoom);
        const roster = rosterFor(currentRoom);
        if (!asHost) {
          if (recoveryPlayerId) {
            const recoveryPlayer = roster.get(recoveryPlayerId);
            const teamIndex = auctionTeamIndex(context?.state || currentRoom.state?.engine, recoveryPlayerId);
            const existingMember = [...(members.get(code)?.values() || [])]
              .find(member => member.id === recoveryPlayerId);
            const reconnectAllowed = existingMember?.connected === false
              && existingMember.credentialToken
              && rejoinToken === existingMember.credentialToken;
            if (!recoveryPlayer || recoveryPlayer.role !== 'guest' || teamIndex < 0
              || (existingMember && existingMember.connected !== false)
              || (existingMember?.connected === false && !reconnectAllowed)) {
              joinFailure = {
                code: 'franchise_unavailable',
                message: 'This franchise is no longer available. Choose another franchise.'
              };
              return false;
            }
            playerId = recoveryPlayerId;
          } else {
            const recovered = [...roster.values()].find(player => player.role === 'guest'
              && hashesMatch(player.credentialHash, credentialHash));
            if (recovered) {
              playerId = recovered.id;
            } else {
              const knownIdentity = roster.has(playerId)
                || auctionTeamIndex(context?.state || currentRoom.state?.engine, playerId) >= 0;
              if (knownIdentity) {
                joinFailure = {
                  code: 'identity_conflict',
                  message: 'This participant is already assigned. Choose their available franchise or join as a new player.'
                };
                return false;
              }
            }
          }
        }

        const reclaimedTeamIndex = recoveryPlayerId && context
          ? auctionTeamIndex(context.state, recoveryPlayerId) : -1;
        const member = {
          id: playerId, name, role: asHost ? 'host' : 'guest', hostKey,
          credentialHash: asHost ? hostKey : credentialHash,
          credentialToken: asHost ? String(input.hostToken) : rejoinToken,
          franchise: reclaimedTeamIndex >= 0
            ? reclaimedTeamIndex : roster.get(playerId)?.franchise,
          presence: {}, connected: true
        };
        const renamed = !asHost && context
          ? renameAuctionPlayer(context, playerId, name)
          : false;
        await saveParticipantPresence(currentRoom, member, true);
        if (renamed) await persistAuction(code, context);
        await socket.join(roomKey(kind, code));
        if (!members.has(code)) members.set(code, new Map());
        const roomMembers = members.get(code);
        for (const [priorSocketId, prior] of roomMembers) {
          if (prior.id !== playerId) continue;
          clearTimeout(disconnectTimers.get(priorSocketId));
          disconnectTimers.delete(priorSocketId);
          roomMembers.delete(priorSocketId);
          sockets.delete(priorSocketId);
          io.sockets.sockets.get(priorSocketId)?.leave(roomKey(kind, code));
        }
        roomMembers.set(socket.id, member);
        sockets.set(socket.id, code);
        room = currentRoom;
        if (kind === 'ipl' && context) {
          await broadcastFranchiseAvailability(code);
        }
        return true;
      });
      if (!joined) {
        return sendError(ack, joinFailure?.code || (asHost ? 'host_conflict' : 'room_not_found'),
          joinFailure?.message || 'Room is no longer available');
      }
      const context = kind === 'ipl' ? auctions.get(code) : null;
      let currentMembers = members.get(code);
      const currentHostId = context?.state?.hpk || room.state?.engine?.hpk
        || room.state?.client?.hpk || room.state?.hpk || room.presence?.hostPlayerId;
      if (currentHostId && ![...(currentMembers?.values() || [])]
        .some(current => current.role === 'host')) {
        const hostPlayer = rosterFor(room).get(currentHostId);
        const restoredHost = {
          id: currentHostId, name: safeName(hostPlayer?.name || room.host_name),
          role: 'host', hostKey: room.host_id, credentialHash: hostPlayer?.credentialHash || room.host_id,
          credentialToken: null, franchise: hostPlayer?.franchise, connected: false
        };
        if (!currentMembers) {
          currentMembers = new Map();
          members.set(code, currentMembers);
        }
        currentMembers.set(`offline-${currentHostId}`, restoredHost);
      }
      const connectedHost = [...(currentMembers?.values() || [])]
        .some(current => current.role === 'host' && current.connected !== false);
      if (!connectedHost && room.presence?.hostTransferPending === true) {
        const offlineHost = [...(currentMembers?.entries() || [])]
          .find(([, current]) => current.role === 'host' && current.connected === false);
        if (offlineHost && !disconnectTimers.has(offlineHost[0])) {
          await transferHost(code, offlineHost[1], null, 'host_unavailable');
        }
      }
      const joinedMember = [...(members.get(code)?.values() || [])].find(current => current.id === playerId);
      const savedState = context ? publicAuctionState(context) : room.state || null;
      const hostPlayerId = context?.state?.hpk || savedState?.hpk || room.state?.engine?.hpk
        || room.state?.client?.hpk || room.state?.hpk || room.presence?.hostPlayerId || null;
      ack?.({
        ok: true, code, kind, role: joinedMember?.role || (asHost ? 'host' : 'guest'), playerId,
        ...(rejoinToken ? { rejoinToken } : {}),
        state: savedState, hostPlayerId, peers: peerList(code)
      });
      broadcastPeers(code);
      if (savedState) socket.emit('room:state', { peer: hostPlayerId, data: savedState, restored: true });
      publishPublicRooms().catch(err => console.error('rooms:update after join', err));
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
      if (!room?.is_open) return sendError(ack, 'room_closed', 'This room is closed');
      if (room?.room_kind === 'ipl') return sendError(ack, 'server_authoritative', 'Auction state is managed by the server');
      const update = {
        state: data, updated_at: new Date().toISOString(), last_host_seen_at: new Date().toISOString()
      };
      if (data.phase === 'done' || data.phase === 'completed') update.is_open = false;
      const { error } = await db.from('cv_rooms').update(update).eq('room_code', code).eq('host_id', member.hostKey);
      if (error) return sendError(ack, 'database_error', 'Could not save room state');
      io.to(roomKey(room.room_kind, code)).emit('room:state', { peer: member.id, data });
      ack?.({ ok: true });
      if (data.phase === 'done' || data.phase === 'completed') {
        publishPublicRooms().catch(err => console.error('rooms:update after completion', err));
      }
    } catch (err) { console.error('room:state', err); sendError(ack, 'server_error', 'Could not save state'); }
  });

  socket.on('room:auction:create', async (input = {}, ack) => {
    const code = sockets.get(socket.id);
    const member = code && members.get(code)?.get(socket.id);
    if (!member || member.role !== 'host') return sendError(ack, 'not_host', 'Only the room host can start the auction');
    try {
      await enqueueRoom(code, async () => {
        const room = await getRoom(code);
        if (!room?.is_open) return sendError(ack, 'room_closed', 'This room is closed');
        if (room.room_kind !== 'ipl' || room.host_id !== member.hostKey) {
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
        // Live auction rooms are answered from the authoritative in-memory engine, so a bid does
        // not wait for a database read. This server is the only writer that closes an auction room,
        // and it does so exactly when the auction reaches "done".
        const loaded = auctions.get(code);
        const room = loaded
          ? { is_open: loaded.state.phase !== 'done', room_kind: 'ipl', state: null }
          : await getRoom(code);
        if (!room?.is_open) return sendError(ack, 'room_closed', 'This room is closed');
        if (room?.room_kind === 'ipl') {
          const current = loaded || (room.state ? await restoreRoomAuction(room) : null);
          if (!current) return sendError(ack, 'auction_not_ready', 'The host has not initialized the auction');
          const context = restoreAuction(code, persistableAuction(current));
          if (!actAuction(context, data, member.id)) {
            return data?.a === 'claim'
              ? sendError(ack, 'franchise_unavailable', 'This franchise is no longer available. Choose another franchise.')
              : sendError(ack, 'invalid_action', 'That auction action is not valid now');
          }
          const claim = data?.a === 'claim' && Number.isInteger(data.t)
            ? {
              teamIndex: data.t,
              franchiseIndex: Number.isInteger(context.state.teams[data.t]?.bs)
                ? context.state.teams[data.t].bs : data.t,
              playerId: member.id
            }
            : null;
          if (claim) {
            if (!await persistAuction(code, context, claim)) {
              return sendError(ack, 'franchise_unavailable',
                'This franchise is no longer available. Choose another franchise.');
            }
            ack?.({ ok: true });
            await broadcastFranchiseAvailability(code);
            return;
          }
          const ownersBefore = JSON.stringify(current.state.teams.map(team => team.ns || team.pk || null));
          const ownersAfter = JSON.stringify(context.state.teams.map(team => team.ns || team.pk || null));
          // Everyone (including the actor) sees the new state now; the acknowledgement follows the save.
          await commitAuction(code, context);
          ack?.({ ok: true });
          if (ownersBefore !== ownersAfter) await broadcastFranchiseAvailability(code);
          return;
        }
        const roomMembers = members.get(code);
        for (const [sid, target] of roomMembers) if (target.role === 'host') io.to(sid).emit('room:act', { peer: member.id, data });
        ack?.({ ok: true });
      });
    } catch (err) {
      console.error('room:act', err);
      if (data?.a === 'claim' && isMissingFranchiseClaimFunction(err)) {
        return sendError(ack, 'database_setup_required',
          'The auction database schema is outdated. The host must apply the latest supabase/schema.sql.');
      }
      if (data?.a === 'claim') {
        return sendError(ack, 'claim_persistence_failed',
          'Could not save this franchise selection. Please try again.');
      }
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
    if (typeof member.presence.n === 'string') member.name = safeName(member.presence.n);
    try {
      await setParticipantPresence(code, member, true);
      if (member.role === 'host') {
        await enqueueRoom(code, async () => {
          const room = await getRoom(code);
          if (!room) return;
          const merged = { ...(room.presence || {}), ...member.presence };
          const { error } = await db.from('cv_rooms').update({
            presence: merged, host_name: member.name,
            last_host_seen_at: new Date().toISOString(), updated_at: new Date().toISOString()
          }).eq('room_code', code);
          if (error) throw error;
        });
      }
    } catch (err) {
      console.error('room:presence', err);
      return sendError(ack, 'database_error', 'Could not save participant presence');
    }
    broadcastPeers(code);
    ack?.({ ok: true });
    publishPublicRooms().catch(err => console.error('rooms:update after presence', err));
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
    try {
      await leaveSocket(socket);
      ack?.({ ok: true });
    } catch (err) {
      console.error('room:leave', err);
      sendError(ack, 'database_error', 'Could not save participant status');
    }
  });

  socket.on('disconnect', () => {
    cancelLegacyRecoveryRequestsForSocket(socket.id);
    disconnectSocket(socket).catch(err => console.error('room:disconnect', err));
  });
});

async function disconnectSocket(socket) {
  const code = sockets.get(socket.id);
  if (!code) return;
  sockets.delete(socket.id);
  const member = members.get(code)?.get(socket.id);
  if (!member) return;
  member.connected = false;
  const timer = setTimeout(() => {
    disconnectTimers.delete(socket.id);
    if (member.role === 'host') {
      transferHost(code, member, socket.id, 'host_disconnected')
        .catch(err => console.error('host disconnect transfer', err));
    } else {
      removeMember(code, socket.id).catch(err => console.error('disconnect cleanup', err));
    }
  }, member.role === 'host' ? HOST_RECONNECT_GRACE_MS : RECONNECT_GRACE_MS);
  disconnectTimers.set(socket.id, timer);
  let presenceError;
  try {
    await setParticipantPresence(code, member, false);
  } catch (err) {
    presenceError = err;
  }
  broadcastPeers(code);
  if (auctions.has(code)) await broadcastFranchiseAvailability(code);
  publishPublicRooms().catch(err => console.error('rooms:update after disconnect', err));
  if (presenceError) throw presenceError;
}

async function leaveSocket(socket) {
  const code = sockets.get(socket.id);
  if (!code) return;
  cancelLegacyRecoveryRequestsForSocket(socket.id);
  clearTimeout(disconnectTimers.get(socket.id));
  disconnectTimers.delete(socket.id);
  const member = members.get(code)?.get(socket.id);
  if (member?.role === 'host') {
    await transferHost(code, member, socket.id, 'host_left');
    return;
  }
  await removeMember(code, socket.id, false, true);
  sockets.delete(socket.id);
  socket.leave(roomKey('ipl', code));
  socket.leave(roomKey('trn', code));
}

async function transferHost(code, member, socketId, reason) {
  let kind = 'ipl';
  let transferred = false;
  await enqueueRoom(code, async () => {
    const roomMembers = members.get(code);
    if (socketId && roomMembers?.get(socketId) !== member) return;
    if ([...(roomMembers?.values() || [])]
      .some(current => current !== member && current.role === 'host'
        && current.id === member.id && current.connected !== false)) return;

    const room = await getRoom(code);
    if (!room || !room.is_open) return;
    if (room.host_id !== member.hostKey) throw new Error('Host credential no longer matches the room');
    kind = room.room_kind;
    const roster = rosterFor(room);
    const nextEntry = [...roster.values()]
      .filter(player => player.id !== member.id && player.role === 'guest' && !player.left)
      .map(player => {
        const entry = [...(roomMembers || [])].find(([, candidate]) =>
          candidate.id === player.id && candidate.role === 'guest' && candidate.connected !== false
          && validRejoinToken(candidate.credentialToken));
        return entry ? { player, socketId: entry[0], member: entry[1] } : null;
      })
      .find(Boolean);

    if (!nextEntry) {
      if (member.connected !== false) {
        await saveParticipantPresence(room, member, false, Date.now(), { hostTransferPending: true });
      } else if (room.presence?.hostTransferPending !== true) {
        const presence = { ...(room.presence || {}), hostTransferPending: true };
        const { data, error } = await db.from('cv_rooms').update({
          presence, updated_at: new Date().toISOString()
        }).eq('room_code', code).eq('host_id', member.hostKey).select('room_code').maybeSingle();
        if (error) throw error;
        if (!data) throw new Error('Room disappeared before pending host transfer was saved');
        room.presence = presence;
      }
      member.connected = false;
      if (socketId) {
        sockets.delete(socketId);
        io.sockets.sockets.get(socketId)?.leave(roomKey(kind, code));
        io.sockets.sockets.get(socketId)?.leave(roomKey('trn', code));
      }
      broadcastPeers(code);
      return;
    }

    const oldHostId = member.id;
    const now = new Date().toISOString();
    const oldHost = {
      ...member, role: 'guest', hostKey: null, connected: false, left: false,
      credentialHash: member.credentialHash || member.hostKey
    };
    const newHost = {
      ...nextEntry.member, role: 'host',
      hostKey: hostKeyHash(nextEntry.member.credentialToken),
      credentialHash: nextEntry.member.credentialHash || rejoinTokenHash(nextEntry.member.credentialToken),
      connected: true, left: false
    };
    const nextAuction = kind === 'ipl'
      ? auctions.get(code) || (room.state ? await restoreRoomAuction(room) : null)
      : null;
    const oldAuctionHost = nextAuction ? {
      id: nextAuction.state.hpk, name: nextAuction.state.hn
    } : null;
    if (nextAuction && !transferAuctionHost(nextAuction, newHost.id, newHost.name)) {
      throw new Error('Could not transfer auction authority');
    }

    roster.set(oldHost.id, {
      ...roster.get(oldHost.id), id: oldHost.id, name: safeName(oldHost.name),
      role: 'guest', online: false, left: false, credentialHash: oldHost.credentialHash,
      lastSeenAt: now, disconnectedAt: now
    });
    roster.set(newHost.id, {
      ...roster.get(newHost.id), id: newHost.id, name: safeName(newHost.name),
      role: 'host', online: true, left: false, credentialHash: newHost.credentialHash,
      lastSeenAt: now, disconnectedAt: null
    });
    const previousHost = room.presence?.host || {};
    const humanCount = nextAuction
      ? nextAuction.state.teams.reduce((total, team) => total + (team.ns?.length || (team.pk ? 1 : 0)), 0)
      : Math.max(0, Number(previousHost.k) || 0);
    const presence = {
      ...(room.presence || {}),
      hostTransferPending: false,
      hostPlayerId: newHost.id,
      host: {
        ...previousHost, c: code, n: safeName(newHost.name), k: humanCount,
        ph: nextAuction?.state.phase || previousHost.ph || 'waiting'
      },
      players: [...roster.values()]
    };
    const update = {
      host_id: newHost.hostKey,
      host_name: safeName(newHost.name),
      last_host_seen_at: now,
      updated_at: now,
      presence
    };
    if (nextAuction) update.state = persistableAuction(nextAuction);
    const { data, error } = await db.from('cv_rooms').update(update)
      .eq('room_code', code).eq('host_id', member.hostKey).eq('is_open', true)
      .select('room_code').maybeSingle();
    if (error) {
      if (nextAuction && oldAuctionHost) {
        transferAuctionHost(nextAuction, oldAuctionHost.id, oldAuctionHost.name);
      }
      throw error;
    }
    if (!data) {
      if (nextAuction && oldAuctionHost) {
        transferAuctionHost(nextAuction, oldAuctionHost.id, oldAuctionHost.name);
      }
      throw new Error('Room ownership changed before host transfer was saved');
    }

    if (roomMembers) {
      member.role = 'guest';
      member.hostKey = null;
      member.connected = false;
      member.credentialHash = oldHost.credentialHash;
      nextEntry.member.role = 'host';
      nextEntry.member.hostKey = newHost.hostKey;
      nextEntry.member.credentialHash = newHost.credentialHash;
      roomMembers.delete(socketId || [...roomMembers].find(([, candidate]) => candidate === member)?.[0]);
      if (socketId) sockets.delete(socketId);
      if (roomMembers.size === 0) members.delete(code);
    }
    room.presence = presence;
    room.host_id = newHost.hostKey;
    room.host_name = newHost.name;
    room.updated_at = now;
    if (nextAuction) {
      auctions.set(code, nextAuction);
      io.to(roomKey('ipl', code)).emit('room:host:changed', {
        hostPlayerId: newHost.id, hostName: newHost.name, previousHostId: oldHostId
      });
      io.to(roomKey('ipl', code)).emit('room:state', {
        peer: newHost.id, data: persistableAuction(nextAuction).client
      });
    } else {
      io.to(roomKey(kind, code)).emit('room:host:changed', {
        hostPlayerId: newHost.id, hostName: newHost.name, previousHostId: oldHostId
      });
    }
    io.to(nextEntry.socketId).emit('room:host:role', {
      role: 'host', hostPlayerId: newHost.id, hostName: newHost.name,
      hostToken: nextEntry.member.credentialToken
    });
    const previousSocket = socketId && io.sockets.sockets.get(socketId);
    if (previousSocket) {
      previousSocket.emit('room:host:role', {
        role: 'guest', hostPlayerId: newHost.id, hostName: newHost.name,
        rejoinToken: member.credentialToken
      });
      previousSocket.leave(roomKey(kind, code));
      if (kind !== 'trn') previousSocket.leave(roomKey('trn', code));
    }
    transferred = true;
  });

  if (socketId) {
    clearTimeout(disconnectTimers.get(socketId));
    disconnectTimers.delete(socketId);
    sockets.delete(socketId);
    if (!transferred) {
      const current = members.get(code)?.get(socketId);
      if (current) current.connected = false;
    }
  }
  broadcastPeers(code);
  await publishPublicRooms();
  return transferred;
}

async function removeMember(code, socketId, releasePlayer = false, removeFromRoster = false) {
  const room = members.get(code);
  const member = room?.get(socketId);
  if (!member) return;
  await enqueueRoom(code, async () => {
    if (members.get(code)?.get(socketId) !== member) return;
    const storedRoom = await getRoom(code);
    if (storedRoom) {
      await saveParticipantPresence(storedRoom, {
        ...member, left: removeFromRoster || releasePlayer
      }, false);
    }
    if (releasePlayer && member.role === 'guest' && auctions.has(code)) {
      const current = auctions.get(code);
      if (current) {
        const context = restoreAuction(code, persistableAuction(current));
        if (releaseAuctionPlayer(context, member.id)) await persistAuction(code, context);
      }
    }
    const currentMembers = members.get(code);
    currentMembers?.delete(socketId);
    if (currentMembers && currentMembers.size === 0) members.delete(code);
    sockets.delete(socketId);
  });
  broadcastPeers(code);
  if (auctions.has(code)) await broadcastFranchiseAvailability(code);
  publishPublicRooms().catch(err => console.error('rooms:update after member removal', err));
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
        if (tickAuction(context, now)) {
          const saved = persistedSignatures.get(code);
          const changed = !saved || saved.signature !== auctionSignature(context)
            || now - saved.savedAt >= HEARTBEAT_PERSIST_MS;
          await commitAuction(code, context, { persist: changed });
        }
      } finally {
        queuedTicks.delete(code);
      }
    }).catch(err => {
      queuedTicks.delete(code);
      console.error(`Auction timer failed for room ${code}`, err);
    });
  }
}, 200);

// Start listening immediately so Render's health check does not wait for Supabase initialization.
async function initializeDatabaseState() {
  try {
    await cleanupClosedRoomPresence();
  } catch (err) {
    console.error('Could not clean expired offline room presence', err);
  }

  try {
    await restoreRoomPresence();
  } catch (err) {
    console.error('Could not mark restored room participants offline', err);
  }

  setInterval(() => {
    cleanupClosedRoomPresence().catch(err =>
      console.error('Offline room presence cleanup failed', err)
    );
  }, 24 * 60 * 60 * 1000).unref();

  try {
    await restoreOpenAuctions();
  } catch (err) {
    console.error('Could not restore saved auctions; room joins will attempt recovery from Supabase', err);
  }

  console.log('Database initialization completed');
}

function startServer() {
  server.listen(PORT, '0.0.0.0', () => {
    console.log(`Cricket Verse Socket.IO server listening on ${PORT}`);

    initializeDatabaseState().catch(err => {
      console.error('Database initialization failed', err);
    });
  });
}

startServer();
