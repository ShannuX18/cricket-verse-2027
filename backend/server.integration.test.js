import test from 'node:test';
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { spawn, spawnSync } from 'node:child_process';
import { once } from 'node:events';
import { randomBytes, webcrypto } from 'node:crypto';
import { io as connect } from 'socket.io-client';
import { runInNewContext } from 'node:vm';
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { dirname } from 'node:path';

const backendDir = dirname(fileURLToPath(import.meta.url));
const dataset = JSON.parse(readFileSync(new URL('./auction-data.json', import.meta.url), 'utf8'));
const standaloneAdapterSource = readFileSync(new URL('../frontend/cv-socket-adapter.js', import.meta.url), 'utf8');
const frontendSource = readFileSync(new URL('../frontend/cricket-verse-2027-socket-phase1.html', import.meta.url), 'utf8');
const adapterStart = frontendSource.indexOf('/* Cricket Verse compatibility adapter: Socket.IO transport for the existing CVNet API. */');
const adapterEnd = frontendSource.indexOf('\n})();', adapterStart);
const adapterSource = frontendSource.slice(adapterStart, adapterEnd + '\n})();'.length);

test('standalone Socket.IO adapter matches the website adapter', () => {
  const normalize = source => source.replace(/^[ \t]+/gm, '').trim();
  assert.ok(adapterStart >= 0 && adapterEnd > adapterStart, 'Embedded adapter was not found');
  assert.equal(normalize(adapterSource), normalize(standaloneAdapterSource));
});

test('production backend rejects localhost frontend origins', () => {
  const result = spawnSync(process.execPath, ['server.js'], {
    cwd: backendDir,
    encoding: 'utf8',
    timeout: 5000,
    env: {
      ...process.env,
      NODE_ENV: 'production',
      PORT: '0',
      FRONTEND_ORIGINS: 'http://localhost:5500',
      SUPABASE_URL: 'http://127.0.0.1:54321',
      SUPABASE_SERVICE_ROLE_KEY: 'test-service-role-key'
    }
  });
  const output = `${result.stdout || ''}${result.stderr || ''}`;

  assert.equal(result.status, 1, result.error?.message || output);
  assert.match(output, /FRONTEND_ORIGINS must contain exact public HTTPS origins in production/);
});

async function unusedPort() {
  const server = createServer();
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const { port } = server.address();
  await new Promise(resolveClose => server.close(resolveClose));
  return port;
}

function makeSupabaseStub() {
  const rooms = [];
  let nextReadHold = null;
  const holdNextRead = () => {
    let markStarted;
    let releaseRead;
    const started = new Promise(resolve => { markStarted = resolve; });
    const blocked = new Promise(resolve => { releaseRead = resolve; });
    nextReadHold = { markStarted, blocked };
    return { started, release: releaseRead };
  };
  const server = createServer(async (request, response) => {
    const url = new URL(request.url, 'http://127.0.0.1');
    if (url.pathname !== '/rest/v1/cv_rooms') {
      response.writeHead(404).end();
      return;
    }
    let rows;
    const filter = row => [...url.searchParams].every(([key, value]) => {
      if (['select', 'order', 'limit'].includes(key)) return true;
      if (value.startsWith('eq.')) return String(row[key]) === value.slice(3);
      if (value === 'not.is.null') return row[key] != null;
      return true;
    });
    if (request.method === 'GET') {
      rows = rooms.filter(filter).map(row => structuredClone(row));
      if (nextReadHold) {
        const hold = nextReadHold;
        nextReadHold = null;
        hold.markStarted();
        await hold.blocked;
      }
    } else {
      let payload = '';
      for await (const chunk of request) payload += chunk;
      const body = payload ? JSON.parse(payload) : {};
      if (request.method === 'POST') {
        const row = { is_open: true, state: null, ...body };
        rooms.push(row);
        rows = [row];
      } else if (request.method === 'PATCH') {
        rows = rooms.filter(filter);
        rows.forEach(row => Object.assign(row, body));
      } else {
        response.writeHead(405).end();
        return;
      }
    }
    const objectResult = request.headers.accept?.includes('vnd.pgrst.object');
    if (objectResult && rows.length !== 1) {
      response.writeHead(406, { 'content-type': 'application/json' })
        .end(JSON.stringify({ code: 'PGRST116', message: 'Expected one row', details: `The result contains ${rows.length} rows` }));
      return;
    }
    const result = objectResult ? rows[0] : rows;
    response.writeHead(request.method === 'POST' ? 201 : 200, { 'content-type': 'application/json' });
    response.end(JSON.stringify(result));
  });
  return { rooms, server, holdNextRead };
}

function connectSocket(url) {
  const socket = connect(url, { transports: ['websocket'], reconnection: false, timeout: 5000 });
  return new Promise((resolve, reject) => {
    socket.once('connect', () => resolve(socket));
    socket.once('connect_error', reject);
  });
}

function emitAck(socket, event, data) {
  return new Promise((resolve, reject) => {
    socket.timeout(5000).emit(event, data, (error, result) => {
      if (error) reject(error);
      else resolve(result);
    });
  });
}

function waitForRoomPacket(socket, predicate, timeout = 8000) {
  return new Promise((resolveWait, reject) => {
    const timer = setTimeout(() => {
      socket.off('room:state', onState);
      reject(new Error('Timed out waiting for expected room state'));
    }, timeout);
    const onState = packet => {
      if (!predicate(packet)) return;
      clearTimeout(timer);
      socket.off('room:state', onState);
      resolveWait(packet);
    };
    socket.on('room:state', onState);
  });
}

function waitForSocketEvent(socket, event, predicate = () => true, timeout = 8000) {
  return new Promise((resolveWait, reject) => {
    const timer = setTimeout(() => {
      socket.off(event, onEvent);
      reject(new Error(`Timed out waiting for ${event}`));
    }, timeout);
    const onEvent = payload => {
      if (!predicate(payload)) return;
      clearTimeout(timer);
      socket.off(event, onEvent);
      resolveWait(payload);
    };
    socket.on(event, onEvent);
  });
}

function waitForRoomState(socket, predicate, timeout = 8000) {
  return waitForRoomPacket(socket, packet => predicate(packet.data), timeout).then(packet => packet.data);
}

function waitForChannelState(channel, predicate, timeout = 8000) {
  return new Promise((resolveWait, reject) => {
    const timer = setTimeout(() => {
      channel.handlers.get('state')?.delete(onState);
      reject(new Error('Timed out waiting for adapter room state'));
    }, timeout);
    const onState = packet => {
      if (!predicate(packet)) return;
      clearTimeout(timer);
      channel.handlers.get('state')?.delete(onState);
      resolveWait(packet);
    };
    channel.on('state', onState);
  });
}

function createStorage() {
  const values = new Map();
  return {
    getItem: key => values.get(key) || null,
    setItem: (key, value) => values.set(key, String(value)),
    removeItem: key => values.delete(key)
  };
}

function createFrontendNet(url, localStorage = createStorage(), sessionStorage = createStorage()) {
  const window = { io: connect, CV_SOCKET_URL: url, localStorage, sessionStorage };
  runInNewContext(adapterSource, {
    window, localStorage, sessionStorage, crypto: webcrypto, console: { error() {} },
    fetch, setTimeout, clearTimeout, Promise, Map, Set, Date, Math
  });
  return { net: window.CVNet, socket: window.CVSocketClient, localStorage, sessionStorage };
}

async function waitForCondition(predicate, timeout = 8000) {
  const deadline = Date.now() + timeout;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await new Promise(resolveDelay => setTimeout(resolveDelay, 50));
  }
  throw new Error('Timed out waiting for expected condition');
}

test('normal tabs and Incognito get separate identities and retain franchise claims on refresh', async () => {
  const { rooms, server: supabaseStub } = makeSupabaseStub();
  const [supabasePort, appPort] = await Promise.all([unusedPort(), unusedPort()]);
  supabaseStub.listen(supabasePort, '127.0.0.1');
  await once(supabaseStub, 'listening');

  let child = spawn(process.execPath, ['server.js'], {
    cwd: backendDir,
    env: {
      ...process.env,
      NODE_ENV: 'production',
      PORT: String(appPort),
      FRONTEND_ORIGINS: 'https://cricket-verse.example',
      SUPABASE_URL: `http://127.0.0.1:${supabasePort}`,
      SUPABASE_SERVICE_ROLE_KEY: 'test-service-role-key'
    },
    stdio: ['ignore', 'pipe', 'pipe']
  });
  let childOutput = '';
  child.stdout.on('data', chunk => { childOutput += chunk.toString(); });
  child.stderr.on('data', chunk => { childOutput += chunk.toString(); });
  const clients = [];

  try {
    const healthUrl = `http://127.0.0.1:${appPort}/health`;
    let ready = false;
    for (let attempt = 0; attempt < 80; attempt++) {
      if (child.exitCode != null) throw new Error(`Backend exited early:\n${childOutput}`);
      try {
        const response = await fetch(healthUrl);
        if (response.ok) { ready = true; break; }
      } catch {}
      await new Promise(resolveDelay => setTimeout(resolveDelay, 100));
    }
    assert.equal(ready, true, `Backend did not start:\n${childOutput}`);

    const url = `http://127.0.0.1:${appPort}`;
    const normalStorage = createStorage();
    normalStorage.setItem('cvSocketPlayerId', 'legacy-browser-player');
    const hostSession = createStorage();
    const guestSession = createStorage();
    const hostTab = createFrontendNet(url, normalStorage, hostSession);
    const guestTab = createFrontendNet(url, normalStorage, guestSession);
    const incognitoTab = createFrontendNet(url);
    clients.push(hostTab.socket, guestTab.socket, incognitoTab.socket);

    for (const client of clients) {
      if (client.connected) continue;
      await new Promise((resolve, reject) => {
        client.once('connect', resolve);
        client.once('connect_error', reject);
      });
    }

    const hostChannel = await hostTab.net.join('ipl-e5f6', true, true);
    const auction = await hostChannel.emit('auction:create', {
      cfg: { mode: 'real', timer: 3, gap: 1, trade: 0, aiN: 0, maxH: 3, n: 282 }
    });
    assert.equal(auction.ok, true);

    let guestChannel;
    let guestJoinError;
    try {
      guestChannel = await guestTab.net.join('ipl-e5f6', false, false);
    } catch (error) {
      guestJoinError = error;
    }
    assert.ok(guestChannel, `Second normal tab could not join: ${guestJoinError?.code || 'unknown error'}`);
    const incognitoChannel = await incognitoTab.net.join('ipl-e5f6', false, false);

    assert.notEqual(hostTab.net.me, guestTab.net.me);
    assert.notEqual(guestTab.net.me, incognitoTab.net.me);
    assert.notEqual(hostTab.net.me, incognitoTab.net.me);

    const allTeamsClaimed = waitForChannelState(guestChannel, packet =>
      packet.data.teams[0].pk === hostTab.net.me &&
      packet.data.teams[1].pk === guestTab.net.me &&
      packet.data.teams[2].pk === incognitoTab.net.me);
    assert.equal((await hostChannel.emit('act', { a: 'claim', t: 0, n: 'Host' })).ok, true);
    assert.equal((await guestChannel.emit('act', { a: 'claim', t: 1, n: 'Guest' })).ok, true);
    assert.equal((await incognitoChannel.emit('act', { a: 'claim', t: 2, n: 'Incognito' })).ok, true);
    await allTeamsClaimed;

    guestTab.socket.disconnect();
    const refreshedGuest = createFrontendNet(url, normalStorage, guestSession);
    clients.push(refreshedGuest.socket);
    const refreshedGuestChannel = await refreshedGuest.net.join('ipl-e5f6', false, false);
    assert.equal(refreshedGuest.net.me, guestTab.net.me);
    const guestRestored = await waitForChannelState(refreshedGuestChannel, packet =>
      packet.restored && packet.data.teams[1].pk === guestTab.net.me);
    assert.equal(guestRestored.restored, true);

    hostTab.socket.disconnect();
    const refreshedHost = createFrontendNet(url, normalStorage, createStorage());
    clients.push(refreshedHost.socket);
    const refreshedHostChannel = await refreshedHost.net.join('ipl-e5f6', true, false);
    assert.equal(refreshedHost.net.me, hostTab.net.me);
    const hostRestored = await waitForChannelState(refreshedHostChannel, packet =>
      packet.restored && packet.data.teams[0].pk === hostTab.net.me);
    assert.equal(hostRestored.restored, true);

    const storedRoom = rooms.find(room => room.room_code === 'e5f6');
    assert.equal(storedRoom.state.client.teams[0].pk, hostTab.net.me);
    assert.equal(storedRoom.state.client.teams[1].pk, guestTab.net.me);
    assert.equal(storedRoom.state.client.teams[2].pk, incognitoTab.net.me);
  } catch (error) {
    error.message += `\nBackend output:\n${childOutput}`;
    throw error;
  } finally {
    clients.forEach(socket => socket.disconnect());
    child.kill('SIGTERM');
    await new Promise(resolveExit => {
      if (child.exitCode != null) return resolveExit();
      child.once('exit', resolveExit);
      setTimeout(resolveExit, 3000);
    });
    await new Promise(resolveClose => supabaseStub.close(resolveClose));
  }
});

test('Socket.IO room, authoritative auction, persistence, reconnect, and server timer', async () => {
  const { rooms, server: supabaseStub } = makeSupabaseStub();
  const [supabasePort, appPort] = await Promise.all([unusedPort(), unusedPort()]);
  supabaseStub.listen(supabasePort, '127.0.0.1');
  await once(supabaseStub, 'listening');

  let child = spawn(process.execPath, ['server.js'], {
    cwd: backendDir,
    env: {
      ...process.env,
      NODE_ENV: 'production',
      PORT: String(appPort),
      FRONTEND_ORIGINS: 'https://cricket-verse.example',
      SUPABASE_URL: `http://127.0.0.1:${supabasePort}`,
      SUPABASE_SERVICE_ROLE_KEY: 'test-service-role-key'
    },
    stdio: ['ignore', 'pipe', 'pipe']
  });
  let childOutput = '';
  child.stdout.on('data', chunk => { childOutput += chunk.toString(); });
  child.stderr.on('data', chunk => { childOutput += chunk.toString(); });
  const clients = [];

  try {
    const healthUrl = `http://127.0.0.1:${appPort}/health`;
    let ready = false;
    for (let attempt = 0; attempt < 80; attempt++) {
      if (child.exitCode != null) throw new Error(`Backend exited early:\n${childOutput}`);
      try {
        const response = await fetch(healthUrl);
        if (response.ok) { ready = true; break; }
      } catch {}
      await new Promise(resolveDelay => setTimeout(resolveDelay, 100));
    }
    assert.equal(ready, true, `Backend did not start:\n${childOutput}`);

    const allowedOrigin = await fetch(healthUrl, { headers: { Origin: 'https://cricket-verse.example' } });
    assert.equal(allowedOrigin.headers.get('access-control-allow-origin'), 'https://cricket-verse.example');
    const unlistedOrigin = await fetch(healthUrl, { headers: { Origin: 'https://unlisted.example' } });
    assert.equal(unlistedOrigin.headers.get('access-control-allow-origin'), null);

    const url = `http://127.0.0.1:${appPort}`;
    const hostToken = randomBytes(32).toString('hex');
    const host = await connectSocket(url);
    clients.push(host);
    const hostJoin = await emitAck(host, 'room:join', {
      kind: 'ipl', code: 'a1b2', asHost: true, playerId: 'host-player', hostToken, name: 'Host'
    });
    assert.equal(hostJoin.ok, true);
    const missingRoom = await emitAck(host, 'room:join', {
      kind: 'ipl', code: 'zzzz', asHost: true, createIfMissing: false,
      playerId: 'host-player', hostToken, name: 'Host'
    });
    assert.equal(missingRoom.ok, false);
    assert.equal(missingRoom.error.code, 'room_not_found');
    assert.equal(rooms.length, 1);

    const auction = await emitAck(host, 'room:auction:create', {
      cfg: { mode: 'real', timer: 3, gap: 1, trade: 0, aiN: 0, maxH: 2, n: 282 }
    });
    assert.equal(auction.ok, true);
    assert.equal(auction.resumed, false);

    const impostor = await connectSocket(url);
    clients.push(impostor);
    const invalidHost = await emitAck(impostor, 'room:join', {
      kind: 'ipl', code: 'a1b2', asHost: true, playerId: 'host-player',
      hostToken: randomBytes(32).toString('hex'), name: 'Impostor'
    });
    assert.equal(invalidHost.ok, false);
    assert.equal(invalidHost.error.code, 'host_conflict');
    const hostAsGuest = await emitAck(impostor, 'room:join', {
      kind: 'ipl', code: 'a1b2', asHost: false, playerId: 'host-player', name: 'Impostor'
    });
    assert.equal(hostAsGuest.error.code, 'use_host_rejoin');
    impostor.disconnect();
    clients.splice(clients.indexOf(impostor), 1);

    const trnHostToken = randomBytes(32).toString('hex');
    const trnHost = await connectSocket(url);
    clients.push(trnHost);
    const trnJoin = await emitAck(trnHost, 'room:join', {
      kind: 'trn', code: 'c3d4', asHost: true, createIfMissing: true,
      playerId: 'trn-host', hostToken: trnHostToken, name: 'Trn Host'
    });
    assert.equal(trnJoin.ok, true);
    assert.equal(trnJoin.hostPlayerId, 'trn-host');
    const trnState = { phase: 'live', score: 42 };
    const trnPublished = await emitAck(trnHost, 'room:state', trnState);
    assert.equal(trnPublished.ok, true);
    const trnRoom = rooms.find(room => room.room_code === 'c3d4');
    assert.deepEqual(trnRoom.state, trnState);

    const guest = await connectSocket(url);
    clients.push(guest);
    const initialGuestPacketPromise = waitForRoomPacket(guest, packet => packet.data.phase === 'wait');
    const joined = await emitAck(guest, 'room:join', {
      kind: 'ipl', code: 'a1b2', asHost: false, playerId: 'guest-player', name: 'Guest'
    });
    assert.equal(joined.ok, true);
    assert.equal(joined.state.phase, 'wait');
    assert.equal(joined.hostPlayerId, 'host-player');
    assert.notEqual(joined.hostPlayerId, rooms[0].host_id);
    const initialGuestPacket = await initialGuestPacketPromise;
    assert.equal(initialGuestPacket.peer, 'host-player');
    assert.equal(initialGuestPacket.data.hpk, 'host-player');
    assert.equal(initialGuestPacket.restored, true);

    const frontendGuest = createFrontendNet(url);
    clients.push(frontendGuest.socket);
    await new Promise((resolve, reject) => {
      if (frontendGuest.socket.connected) return resolve();
      frontendGuest.socket.once('connect', resolve);
      frontendGuest.socket.once('connect_error', reject);
    });
    const frontendChannel = await frontendGuest.net.join('ipl-a1b2', false, false);
    assert.equal(frontendGuest.net.connected(), true);
    assert.equal(frontendChannel.hostPlayerId, 'host-player');
    assert.notEqual(frontendChannel.hostPlayerId, rooms[0].host_id);
    const presenceChanges = [];
    frontendChannel.onPeers(change => presenceChanges.push(change));
    assert.ok(Array.isArray(rooms[0].presence.players), 'Room presence should persist the participant roster');
    assert.equal(rooms[0].presence.players.filter(player => player.id === frontendGuest.net.me).length, 1);
    const frontendInitialState = await waitForChannelState(frontendChannel, packet => packet.data.phase === 'wait');
    assert.equal(frontendInitialState.peer, 'host-player');
    assert.equal(frontendInitialState.data.hpk, 'host-player');
    assert.equal(frontendInitialState.restored, true);

    const clientPublishedState = await emitAck(host, 'room:state', { phase: 'done' });
    assert.equal(clientPublishedState.error.code, 'server_authoritative');
    assert.equal((await emitAck(host, 'room:act', { a: 'claim', t: 0, n: 'Host' })).ok, true);
    assert.equal((await emitAck(guest, 'room:act', { a: 'claim', t: 1, n: 'Guest' })).ok, true);
    const guestStart = await emitAck(guest, 'room:act', { a: 'start' });
    assert.equal(guestStart.ok, false);
    assert.equal((await emitAck(host, 'room:act', { a: 'start' })).ok, true);
    const auctionState = rooms[0].state.client;
    const playerIndex = parseInt(auctionState.order.slice(0, 2), 36);
    const openingBid = dataset.players[playerIndex].b;

    const tooEarly = await emitAck(guest, 'room:act', { a: 'bid', amt: openingBid });
    assert.equal(tooEarly.ok, false);
    assert.equal(tooEarly.error.code, 'invalid_action');

    await new Promise(resolveDelay => setTimeout(resolveDelay, 11_100));
    const bidUpdate = waitForRoomPacket(guest, packet => packet.data.phase === 'live' && packet.data.lead === 1);
    const frontendBidUpdate = waitForChannelState(frontendChannel, packet => packet.data.phase === 'live' && packet.data.lead === 1);
    assert.equal((await emitAck(guest, 'room:act', { a: 'bid', amt: openingBid })).ok, true);
    const bidPacket = await bidUpdate;
    assert.equal(bidPacket.peer, 'host-player');
    assert.equal(bidPacket.data.bid, openingBid);
    const frontendBidPacket = await frontendBidUpdate;
    assert.equal(frontendBidPacket.peer, 'host-player');
    assert.equal(frontendBidPacket.data.bid, openingBid);
    assert.equal(rooms[0].state.engine.bid, openingBid);
    assert.equal(rooms[0].state.engine.teams[1].pk, 'guest-player');

    const soldUpdate = waitForRoomPacket(guest, packet => packet.data.phase === 'sold');
    const frontendSoldUpdate = waitForChannelState(frontendChannel, packet => packet.data.phase === 'sold');
    const soldPacket = await soldUpdate;
    const sold = soldPacket.data;
    assert.equal(soldPacket.peer, 'host-player');
    assert.equal((await frontendSoldUpdate).peer, 'host-player');
    assert.equal(sold.sold.length, 6);
    const savedSale = rooms[0].state.engine.sold[0];
    assert.deepEqual(savedSale, [playerIndex, 1, openingBid, 0]);
    const guestSpend = rooms[0].state.engine.sold
      .filter(sale => sale[1] === 1).reduce((total, sale) => total + sale[2], 0);
    assert.equal(dataset.teams[1][4] - guestSpend, dataset.teams[1][4] - openingBid);

    const nextLot = waitForRoomState(guest, state => state.phase === 'live' && state.i === 1, 8000);
    await nextLot;
    assert.ok(Number.isFinite(rooms[0].state.clock.deadline));
    const disconnectedPeers = waitForSocketEvent(frontendGuest.socket, 'room:peers', peers =>
      peers.some(peer => peer.peer === 'guest-player' && peer.presence.online === false));
    guest.disconnect();
    clients.splice(clients.indexOf(guest), 1);
    await disconnectedPeers;
    assert.equal(rooms[0].presence.players.find(player => player.id === 'guest-player').online, false);
    assert.equal(rooms[0].is_open, true, 'guest disconnect must not close the room');
    await waitForCondition(() => frontendChannel.peers()
      .some(peer => peer.peer === 'guest-player' && peer.presence.online === false));
    assert.ok(presenceChanges.some(change => change.disconnected?.some(peer => peer.peer === 'guest-player')));
    let guestResume = await connectSocket(url);
    clients.push(guestResume);
    const guestRejoined = await emitAck(guestResume, 'room:join', {
      kind: 'ipl', code: 'a1b2', asHost: false, playerId: 'guest-player', name: 'Guest'
    });
    assert.equal(guestRejoined.ok, true);
    assert.equal(guestRejoined.state.i, 1);
    assert.equal(guestRejoined.state.teams[1].pk, 'guest-player');
    assert.equal(guestRejoined.state.sold.length, 6);
    assert.equal(rooms[0].presence.players.filter(player => player.id === 'guest-player').length, 1);
    await waitForCondition(() => frontendChannel.peers()
      .some(peer => peer.peer === 'guest-player' && peer.presence.online === true));
    assert.ok(presenceChanges.some(change => change.connected?.some(peer => peer.peer === 'guest-player')));

    const guestLeft = waitForSocketEvent(frontendGuest.socket, 'room:peers', peers =>
      !peers.some(peer => peer.peer === 'guest-player'));
    assert.equal((await emitAck(guestResume, 'room:leave', {})).ok, true);
    await guestLeft;
    assert.equal(rooms[0].is_open, true, 'guest leave must keep the room open');
    assert.equal(rooms[0].presence.players.some(player => player.id === 'guest-player'), false,
      'voluntarily leaving guest should be removed from the active roster');
    assert.equal(rooms[0].state.engine.teams[1].pk, 'guest-player');
    guestResume.disconnect();
    clients.splice(clients.indexOf(guestResume), 1);
    guestResume = await connectSocket(url);
    clients.push(guestResume);
    const guestRecoveredAfterLeave = await emitAck(guestResume, 'room:join', {
      kind: 'ipl', code: 'a1b2', asHost: false, playerId: 'guest-player', name: 'Guest'
    });
    assert.equal(guestRecoveredAfterLeave.ok, true);
    assert.equal(guestRecoveredAfterLeave.state.teams[1].pk, 'guest-player');
    assert.equal(guestRecoveredAfterLeave.state.sold.length, 6);

    const rejoinStatuses = [];
    frontendGuest.net.onConnection(error => rejoinStatuses.push({ connected: frontendGuest.net.connected(), error }));
    frontendChannel.joinInput.code = 'zzzz';
    child.kill('SIGTERM');
    await new Promise(resolveExit => {
      if (child.exitCode != null) return resolveExit();
      child.once('exit', resolveExit);
      setTimeout(resolveExit, 3000);
    });
    guestResume.disconnect();
    clients.splice(clients.indexOf(guestResume), 1);

    childOutput = '';
    child = spawn(process.execPath, ['server.js'], {
      cwd: backendDir,
      env: {
        ...process.env,
        NODE_ENV: 'production',
        PORT: String(appPort),
        FRONTEND_ORIGINS: 'https://cricket-verse.example',
        SUPABASE_URL: `http://127.0.0.1:${supabasePort}`,
        SUPABASE_SERVICE_ROLE_KEY: 'test-service-role-key'
      },
      stdio: ['ignore', 'pipe', 'pipe']
    });
    child.stdout.on('data', chunk => { childOutput += chunk.toString(); });
    child.stderr.on('data', chunk => { childOutput += chunk.toString(); });
    ready = false;
    for (let attempt = 0; attempt < 80; attempt++) {
      if (child.exitCode != null) throw new Error(`Restarted backend exited early:\n${childOutput}`);
      try {
        const response = await fetch(healthUrl);
        if (response.ok) { ready = true; break; }
      } catch {}
      await new Promise(resolveDelay => setTimeout(resolveDelay, 100));
    }
    assert.equal(ready, true, `Restarted backend did not start:\n${childOutput}`);

    await waitForCondition(() => rejoinStatuses.some(status => status.error));
    const failedRejoin = rejoinStatuses.find(status => status.error);
    assert.equal(failedRejoin.error.code, 'room_not_found');
    assert.equal(failedRejoin.connected, false);
    frontendChannel.joinInput.code = 'a1b2';
    const disconnected = new Promise(resolveDisconnect => {
      if (!frontendGuest.socket.connected) return resolveDisconnect();
      frontendGuest.socket.once('disconnect', resolveDisconnect);
    });
    frontendGuest.socket.disconnect();
    await disconnected;
    const adapterRestoredState = waitForChannelState(frontendChannel, packet => packet.data.hpk === 'host-player');
    frontendGuest.socket.connect();
    await waitForCondition(() => frontendGuest.net.connected());
    const adapterRestoredPacket = await adapterRestoredState;
    assert.equal(adapterRestoredPacket.peer, 'host-player');
    assert.equal(adapterRestoredPacket.restored, true);

    guestResume = await connectSocket(url);
    clients.push(guestResume);
    const restoredGuest = await emitAck(guestResume, 'room:join', {
      kind: 'ipl', code: 'a1b2', asHost: false, playerId: 'guest-player', name: 'Guest'
    });
    assert.equal(restoredGuest.ok, true);
    assert.equal(restoredGuest.state.i, 1);
    assert.equal(restoredGuest.state.teams[1].pk, 'guest-player');
    const unsoldAfterRestart = restoredGuest.state.phase === 'sold' && restoredGuest.state.res?.t === -1
      ? Promise.resolve(restoredGuest.state)
      : waitForRoomState(guestResume, state => state.phase === 'sold' && state.i === 1 && state.res?.t === -1, 8000);
    const unsold = await unsoldAfterRestart;
    assert.ok(unsold.uns.includes(unsold.res.p));
    assert.equal(rooms[0].state.engine.phase, 'sold');
    assert.ok(rooms[0].state.engine.uns.includes(unsold.res.p));

    const hostResume = await connectSocket(url);
    clients.push(hostResume);
    const hostRejoined = await emitAck(hostResume, 'room:join', {
      kind: 'ipl', code: 'a1b2', asHost: true, playerId: 'host-player', hostToken, name: 'Host'
    });
    assert.equal(hostRejoined.ok, true);
    const recovered = await emitAck(hostResume, 'room:auction:create', {
      cfg: { mode: 'mini', maxH: 1 }
    });
    assert.equal(recovered.ok, true);
    assert.equal(recovered.resumed, true);
    assert.ok(recovered.state.i >= 1);
    assert.ok(recovered.state.sold.length >= 6);
    const kicked = new Promise(resolveKick => guestResume.once('room:kick', resolveKick));
    assert.equal((await emitAck(hostResume, 'room:kick', { peer: 'guest-player' })).ok, true);
    await kicked;
    assert.equal(rooms[0].state.engine.teams[1].pk, null);
  } catch (error) {
    error.message += `\nBackend output:\n${childOutput}`;
    throw error;
  } finally {
    clients.forEach(socket => socket.disconnect());
    child.kill('SIGTERM');
    await new Promise(resolveExit => {
      if (child.exitCode != null) return resolveExit();
      child.once('exit', resolveExit);
      setTimeout(resolveExit, 3000);
    });
    await new Promise(resolveClose => supabaseStub.close(resolveClose));
  }
});

test('public room directory filters closed, invalid, completed, and duplicate rooms and broadcasts changes', async () => {
  const { rooms, server: supabaseStub } = makeSupabaseStub();
  const now = Date.now();
  const room = (roomCode, overrides = {}) => ({
    room_code: roomCode,
    room_kind: 'ipl',
    host_name: 'Host',
    presence: { host: { c: roomCode, n: 'Host', k: 1, mx: 4, ph: 'wait', m: 'real' } },
    state: null,
    is_open: true,
    updated_at: new Date(now).toISOString(),
    ...overrides
  });
  const cleanupRoom = room('r4s5', {
    is_open: false,
    state: { phase: 'done', keep: 'auction-state' },
    presence: {
      players: [
        { id: 'expired-player', name: 'Expired', online: false, disconnectedAt: new Date(now - 31 * 24 * 60 * 60 * 1000).toISOString() },
        { id: 'recent-player', name: 'Recent', online: false, disconnectedAt: new Date(now - 29 * 24 * 60 * 60 * 1000).toISOString() },
        { id: 'online-player', name: 'Online', online: true, disconnectedAt: new Date(now - 31 * 24 * 60 * 60 * 1000).toISOString() },
        { id: 'unknown-player', name: 'Unknown', online: false, disconnectedAt: 'unknown' }
      ]
    }
  });
  rooms.push(
    room('a1b2', { presence: {
      host: { c: 'a1b2', n: 'Host', k: 1, mx: 4, ph: 'wait', m: 'real' },
      hostPlayerId: 'directory-host',
      players: [{ id: 'directory-host', name: 'Host', role: 'host', online: true }]
    } }),
    room('a1b2'),
    room('c3d4', { updated_at: new Date(now - 25 * 60 * 60 * 1000).toISOString() }),
    room('e5f6', { is_open: false }),
    room('xy!!'),
    room('g7h8', { presence: { host: { c: 'zzzz', n: 'Host', ph: 'wait', m: 'real' } } }),
    room('j9k2', { presence: { host: { c: 'j9k2', n: 'Host', ph: 'done', m: 'real' } } }),
    cleanupRoom
  );
  const [supabasePort, appPort] = await Promise.all([unusedPort(), unusedPort()]);
  supabaseStub.listen(supabasePort, '127.0.0.1');
  await once(supabaseStub, 'listening');

  const child = spawn(process.execPath, ['server.js'], {
    cwd: backendDir,
    env: {
      ...process.env,
      NODE_ENV: 'production',
      PORT: String(appPort),
      FRONTEND_ORIGINS: 'https://cricket-verse.example',
      SUPABASE_URL: `http://127.0.0.1:${supabasePort}`,
      SUPABASE_SERVICE_ROLE_KEY: 'test-service-role-key'
    },
    stdio: ['ignore', 'pipe', 'pipe']
  });
  let childOutput = '';
  child.stdout.on('data', chunk => { childOutput += chunk.toString(); });
  child.stderr.on('data', chunk => { childOutput += chunk.toString(); });
  let observer;
  let host;

  try {
    const healthUrl = `http://127.0.0.1:${appPort}/health`;
    let ready = false;
    for (let attempt = 0; attempt < 80; attempt++) {
      if (child.exitCode != null) throw new Error(`Backend exited early:\n${childOutput}`);
      try {
        const response = await fetch(healthUrl);
        if (response.ok) { ready = true; break; }
      } catch {}
      await new Promise(resolveDelay => setTimeout(resolveDelay, 100));
    }
    assert.equal(ready, true, `Backend did not start:\n${childOutput}`);

    const directoryResponse = await fetch(`http://127.0.0.1:${appPort}/api/rooms`);
    assert.equal(directoryResponse.ok, true);
    const directory = await directoryResponse.json();
    assert.deepEqual(directory.rooms.map(entry => entry.room_code), ['a1b2', 'c3d4'],
      'open rooms must not expire solely because of inactivity');
    assert.equal(rooms[0].presence.players[0].online, false, 'backend restart should mark old online presence disconnected');
    assert.deepEqual(rooms.find(entry => entry.room_code === 'r4s5').presence.players.map(player => player.id),
      ['recent-player', 'online-player', 'unknown-player'], 'cleanup must retain recent, online, and undated players');
    assert.equal(rooms.find(entry => entry.room_code === 'r4s5').state.keep, 'auction-state');

    const url = `http://127.0.0.1:${appPort}`;
    observer = connect(url, { transports: ['websocket'], reconnection: false, timeout: 5000 });
    const initialDirectoryUpdate = waitForSocketEvent(observer, 'rooms:update', update =>
      update.rooms?.some(entry => entry.room_code === 'a1b2'));
    await new Promise((resolve, reject) => {
      observer.once('connect', resolve);
      observer.once('connect_error', reject);
    });
    assert.ok((await initialDirectoryUpdate).rooms.some(entry => entry.room_code === 'a1b2'));
    const createdRoomUpdate = waitForSocketEvent(observer, 'rooms:update', update =>
      update.rooms?.some(entry => entry.room_code === 'm7n8'));
    host = await connectSocket(url);
    const hostToken = randomBytes(32).toString('hex');
    const created = await emitAck(host, 'room:join', {
      kind: 'ipl', code: 'm7n8', asHost: true, playerId: 'directory-host', hostToken, name: 'Host'
    });
    assert.equal(created.ok, true);
    const roomUpdate = await createdRoomUpdate;
    assert.equal(roomUpdate.rooms.filter(entry => entry.room_code === 'm7n8').length, 1);

    const completedHostToken = randomBytes(32).toString('hex');
    const completedHost = await connectSocket(url);
    const completedRoomUpdate = waitForSocketEvent(observer, 'rooms:update', update =>
      !update.rooms?.some(entry => entry.room_code === 'h6j7'));
    const completedJoin = await emitAck(completedHost, 'room:join', {
      kind: 'trn', code: 'h6j7', asHost: true, playerId: 'completed-host',
      hostToken: completedHostToken, name: 'Training Host'
    });
    assert.equal(completedJoin.ok, true);
    assert.equal((await emitAck(completedHost, 'room:state', { phase: 'done' })).ok, true);
    await completedRoomUpdate;
    assert.equal(rooms.find(entry => entry.room_code === 'h6j7').is_open, false);
    completedHost.disconnect();
  } catch (error) {
    error.message += `\nBackend output:\n${childOutput}`;
    throw error;
  } finally {
    observer?.disconnect();
    host?.disconnect();
    child.kill('SIGTERM');
    await new Promise(resolveExit => {
      if (child.exitCode != null) return resolveExit();
      child.once('exit', resolveExit);
      setTimeout(resolveExit, 3000);
    });
    await new Promise(resolveClose => supabaseStub.close(resolveClose));
  }
});

test('host leave closes room immediately, host disconnect closes after grace, and closure survives restart', async () => {
  const { rooms, server: supabaseStub, holdNextRead } = makeSupabaseStub();
  const [supabasePort, appPort] = await Promise.all([unusedPort(), unusedPort()]);
  supabaseStub.listen(supabasePort, '127.0.0.1');
  await once(supabaseStub, 'listening');

  const spawnBackend = () => spawn(process.execPath, ['server.js'], {
    cwd: backendDir,
    env: {
      ...process.env,
      NODE_ENV: 'production',
      PORT: String(appPort),
      FRONTEND_ORIGINS: 'https://cricket-verse.example',
      SUPABASE_URL: `http://127.0.0.1:${supabasePort}`,
      SUPABASE_SERVICE_ROLE_KEY: 'test-service-role-key'
    },
    stdio: ['ignore', 'pipe', 'pipe']
  });
  let child = spawnBackend();
  let childOutput = '';
  child.stdout.on('data', chunk => { childOutput += chunk.toString(); });
  child.stderr.on('data', chunk => { childOutput += chunk.toString(); });
  const clients = [];

  async function waitForBackend() {
    const healthUrl = `http://127.0.0.1:${appPort}/health`;
    for (let attempt = 0; attempt < 80; attempt++) {
      if (child.exitCode != null) throw new Error(`Backend exited early:\n${childOutput}`);
      try {
        const response = await fetch(healthUrl);
        if (response.ok) return;
      } catch {}
      await new Promise(resolveDelay => setTimeout(resolveDelay, 100));
    }
    throw new Error(`Backend did not start:\n${childOutput}`);
  }

  async function stopBackend() {
    child.kill('SIGTERM');
    await new Promise(resolveExit => {
      if (child.exitCode != null) return resolveExit();
      child.once('exit', resolveExit);
      setTimeout(resolveExit, 3000);
    });
  }

  try {
    await waitForBackend();
    const url = `http://127.0.0.1:${appPort}`;
    const directoryUi = createFrontendNet(url);
    clients.push(directoryUi.socket);
    await waitForCondition(() => directoryUi.socket.connected);
    const directorySnapshots = [];
    directoryUi.net.onRooms((listedRooms, revision) => directorySnapshots.push({ rooms: listedRooms, revision }));
    await waitForCondition(() => directorySnapshots.length > 0);
    const observer = await connectSocket(url);
    clients.push(observer);
    const hostToken = randomBytes(32).toString('hex');
    const host = await connectSocket(url);
    clients.push(host);
    assert.equal((await emitAck(host, 'room:join', {
      kind: 'ipl', code: 'p2q3', asHost: true, playerId: 'host-player', hostToken, name: 'Host'
    })).ok, true);
    assert.equal((await emitAck(host, 'room:auction:create', {
      cfg: { mode: 'real', timer: 30, gap: 3, trade: 0, aiN: 0, maxH: 2, n: 282 }
    })).ok, true);
    assert.equal((await emitAck(host, 'room:act', { a: 'claim', t: 0, n: 'Host' })).ok, true);
    const guest = await connectSocket(url);
    clients.push(guest);
    assert.equal((await emitAck(guest, 'room:join', {
      kind: 'ipl', code: 'p2q3', playerId: 'guest-player', name: 'Guest'
    })).ok, true);
    const savedState = structuredClone(rooms.find(room => room.room_code === 'p2q3').state);
    let explicitClosureUpdates = 0;
    observer.on('rooms:update', update => {
      if (!update.rooms?.some(room => room.room_code === 'p2q3')) explicitClosureUpdates++;
    });
    let explicitCloseSignals = 0;
    guest.on('room:closed', () => explicitCloseSignals++);
    const guestClosure = waitForSocketEvent(guest, 'room:closed');
    const hostLeaveUpdate = waitForSocketEvent(observer, 'rooms:update', update =>
      !update.rooms?.some(room => room.room_code === 'p2q3'));
    assert.equal((await emitAck(host, 'room:leave', {})).ok, true);
    const closedDirectory = await hostLeaveUpdate;
    assert.equal((await guestClosure).reason, 'host_left');
    assert.equal((await emitAck(host, 'room:leave', {})).ok, true);
    await new Promise(resolveDelay => setTimeout(resolveDelay, 100));
    assert.equal(explicitClosureUpdates, 1, 'repeated leave must not rebroadcast room closure');
    assert.equal(explicitCloseSignals, 1, 'repeated leave must not emit duplicate room-close signals');
    const closedRoom = rooms.find(room => room.room_code === 'p2q3');
    assert.equal(closedRoom.is_open, false);
    assert.deepEqual(closedRoom.state, savedState, 'host closure must preserve saved auction state');
    const refreshResponse = await fetch(`${url}/api/rooms`, { cache: 'no-store' });
    const refreshedDirectory = await refreshResponse.json();
    await waitForCondition(() => directorySnapshots.some(snapshot =>
      !snapshot.rooms.some(room => room.room_code === 'p2q3')));
    const openSnapshot = directorySnapshots.find(snapshot =>
      snapshot.rooms.some(room => room.room_code === 'p2q3'));
    assert.ok(openSnapshot, 'the adapter should receive the open room snapshot');
    const acceptedCount = directorySnapshots.length;
    assert.equal(directoryUi.net.acceptRooms(openSnapshot.rooms, openSnapshot.revision), false,
      'an older snapshot must be rejected by the adapter');
    assert.equal(directorySnapshots.length, acceptedCount);
    assert.equal(directorySnapshots[directorySnapshots.length - 1].rooms
      .some(room => room.room_code === 'p2q3'), false);

    const recoveryAttempt = await emitAck(host, 'room:join', {
      kind: 'ipl', code: 'p2q3', asHost: true, createIfMissing: false,
      playerId: 'host-player', hostToken, name: 'Host'
    });
    assert.equal(recoveryAttempt.ok, false, 'a closed room must not be reopened by a refresh');

    const reconnectToken = randomBytes(32).toString('hex');
    const reconnectingHost = await connectSocket(url);
    clients.push(reconnectingHost);
    assert.equal((await emitAck(reconnectingHost, 'room:join', {
      kind: 'ipl', code: 'r5s6', asHost: true, playerId: 'reconnecting-host',
      hostToken: reconnectToken, name: 'Host'
    })).ok, true);
    const disconnectedHostGuest = await connectSocket(url);
    clients.push(disconnectedHostGuest);
    assert.equal((await emitAck(disconnectedHostGuest, 'room:join', {
      kind: 'ipl', code: 'r5s6', playerId: 'connected-guest', name: 'Guest'
    })).ok, true);
    reconnectingHost.disconnect();
    const refreshedHost = await connectSocket(url);
    clients.push(refreshedHost);
    assert.equal((await emitAck(refreshedHost, 'room:join', {
      kind: 'ipl', code: 'r5s6', asHost: true, playerId: 'reconnecting-host',
      hostToken: reconnectToken, name: 'Host'
    })).ok, true);
    await new Promise(resolveDelay => setTimeout(resolveDelay, 5500));
    assert.equal(rooms.find(room => room.room_code === 'r5s6').is_open, true,
      'quick host refresh must cancel the pending close');

    const delayedRead = holdNextRead();
    const staleObserver = await connectSocket(url);
    clients.push(staleObserver);
    await delayedRead.started;
    const staleObserverUpdates = [];
    staleObserver.on('rooms:update', update => staleObserverUpdates.push(update));
    let disconnectCloseSignals = 0;
    disconnectedHostGuest.on('room:closed', () => disconnectCloseSignals++);
    const closedAfterDisconnect = waitForSocketEvent(observer, 'rooms:update', update =>
      !update.rooms?.some(room => room.room_code === 'r5s6'));
    refreshedHost.disconnect();
    await waitForCondition(() => rooms.find(room => room.room_code === 'r5s6').is_open === false);
    delayedRead.release();
    await closedAfterDisconnect;
    await waitForCondition(() => staleObserverUpdates.length >= 3);
    await new Promise(resolveDelay => setTimeout(resolveDelay, 100));
    assert.equal(disconnectCloseSignals, 1, 'duplicate host disconnects must close the room once');
    assert.equal(rooms.find(room => room.room_code === 'r5s6').is_open, false);
    assert.ok(staleObserverUpdates.some(update => update.rooms?.some(room => room.room_code === 'r5s6')),
      'test should observe the delayed pre-close snapshot');
    assert.equal(staleObserverUpdates[staleObserverUpdates.length - 1].rooms
      .some(room => room.room_code === 'r5s6'), false, 'a stale pre-close snapshot must not restore a closed room');
    assert.ok(closedDirectory.revision, 'Socket.IO directory snapshot should carry a freshness revision');
    assert.equal(refreshResponse.headers.get('cache-control'), 'no-store');
    assert.ok(refreshedDirectory.revision);
    assert.equal(refreshedDirectory.rooms.some(room => room.room_code === 'p2q3'), false);
    assert.ok(staleObserverUpdates.every((update, index) => index === 0
      || update.revision.epoch > staleObserverUpdates[index - 1].revision.epoch
      || (update.revision.epoch === staleObserverUpdates[index - 1].revision.epoch
        && update.revision.sequence > staleObserverUpdates[index - 1].revision.sequence)),
    'directory revisions must be strictly increasing');
    assert.deepEqual(closedRoom.state, savedState, 'closed-room auction data must remain unchanged');

    await stopBackend();
    childOutput = '';
    child = spawnBackend();
    child.stdout.on('data', chunk => { childOutput += chunk.toString(); });
    child.stderr.on('data', chunk => { childOutput += chunk.toString(); });
    await waitForBackend();
    const restartedResponse = await fetch(`${url}/api/rooms`, { cache: 'no-store' });
    assert.equal(restartedResponse.headers.get('cache-control'), 'no-store');
    const restartedDirectory = await restartedResponse.json();
    assert.equal(restartedDirectory.rooms.some(room => ['p2q3', 'r5s6'].includes(room.room_code)), false);
    assert.ok(restartedDirectory.revision.epoch > closedDirectory.revision.epoch,
      'backend restart should create a newer directory epoch');
    const verifier = await connectSocket(url);
    clients.push(verifier);
    const closedRoomJoin = await emitAck(verifier, 'room:join', {
      kind: 'ipl', code: 'p2q3', asHost: true, createIfMissing: false,
      playerId: 'host-player', hostToken, name: 'Host'
    });
    assert.equal(closedRoomJoin.ok, false, 'backend restart must not restore closed rooms');
  } catch (error) {
    error.message += `\nBackend output:\n${childOutput}`;
    throw error;
  } finally {
    clients.forEach(socket => socket.disconnect());
    await stopBackend();
    await new Promise(resolveClose => supabaseStub.close(resolveClose));
  }
});

test('a guest who leaves can rejoin with the same franchise and saved auction state', async () => {
  const { rooms, server: supabaseStub } = makeSupabaseStub();
  const [supabasePort, appPort] = await Promise.all([unusedPort(), unusedPort()]);
  supabaseStub.listen(supabasePort, '127.0.0.1');
  await once(supabaseStub, 'listening');

  const child = spawn(process.execPath, ['server.js'], {
    cwd: backendDir,
    env: {
      ...process.env,
      NODE_ENV: 'production',
      PORT: String(appPort),
      FRONTEND_ORIGINS: 'https://cricket-verse.example',
      SUPABASE_URL: `http://127.0.0.1:${supabasePort}`,
      SUPABASE_SERVICE_ROLE_KEY: 'test-service-role-key'
    },
    stdio: ['ignore', 'pipe', 'pipe']
  });
  let childOutput = '';
  child.stdout.on('data', chunk => { childOutput += chunk.toString(); });
  child.stderr.on('data', chunk => { childOutput += chunk.toString(); });
  const clients = [];

  try {
    const healthUrl = `http://127.0.0.1:${appPort}/health`;
    let ready = false;
    for (let attempt = 0; attempt < 80; attempt++) {
      if (child.exitCode != null) throw new Error(`Backend exited early:\n${childOutput}`);
      try {
        const response = await fetch(healthUrl);
        if (response.ok) { ready = true; break; }
      } catch {}
      await new Promise(resolveDelay => setTimeout(resolveDelay, 100));
    }
    assert.equal(ready, true, `Backend did not start:\n${childOutput}`);

    const url = `http://127.0.0.1:${appPort}`;
    const hostToken = randomBytes(32).toString('hex');
    const host = await connectSocket(url);
    clients.push(host);
    assert.equal((await emitAck(host, 'room:join', {
      kind: 'ipl', code: 'r3t4', asHost: true, playerId: 'host-player', hostToken, name: 'Host'
    })).ok, true);
    assert.equal((await emitAck(host, 'room:auction:create', {
      cfg: { mode: 'real', timer: 10, gap: 3, trade: 0, aiN: 0, maxH: 2, n: 282 }
    })).ok, true);
    const guest = await connectSocket(url);
    clients.push(guest);
    assert.equal((await emitAck(guest, 'room:join', {
      kind: 'ipl', code: 'r3t4', playerId: 'returning-player', name: 'Returning'
    })).ok, true);
    assert.equal((await emitAck(host, 'room:act', { a: 'claim', t: 0, n: 'Host' })).ok, true);
    assert.equal((await emitAck(guest, 'room:act', { a: 'claim', t: 1, n: 'Returning' })).ok, true);
    const savedBeforeLeave = rooms[0].state.engine.teams[1];
    assert.equal(savedBeforeLeave.pk, 'returning-player');

    assert.equal((await emitAck(guest, 'room:leave', {})).ok, true);
    assert.equal(rooms[0].is_open, true);
    assert.equal(rooms[0].presence.players.some(player => player.id === 'returning-player'), false);
    assert.equal(rooms[0].state.engine.teams[1].pk, 'returning-player');
    const returnedGuest = await connectSocket(url);
    clients.push(returnedGuest);
    const rejoined = await emitAck(returnedGuest, 'room:join', {
      kind: 'ipl', code: 'r3t4', playerId: 'returning-player', name: 'Returning'
    });
    assert.equal(rejoined.ok, true);
    assert.equal(rejoined.playerId, 'returning-player');
    assert.equal(rejoined.state.teams[1].pk, 'returning-player');
  } catch (error) {
    error.message += `\nBackend output:\n${childOutput}`;
    throw error;
  } finally {
    clients.forEach(socket => socket.disconnect());
    child.kill('SIGTERM');
    await new Promise(resolveExit => {
      if (child.exitCode != null) return resolveExit();
      child.once('exit', resolveExit);
      setTimeout(resolveExit, 3000);
    });
    await new Promise(resolveClose => supabaseStub.close(resolveClose));
  }
});
