import test from 'node:test';
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { spawn, spawnSync } from 'node:child_process';
import { once } from 'node:events';
import { createHash, randomBytes, webcrypto } from 'node:crypto';
import { io as connect } from 'socket.io-client';
import { runInNewContext } from 'node:vm';
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { dirname } from 'node:path';

// The existing host-transfer tests exercise a short host reconnect window. Production uses a
// longer default (see "a refreshing host keeps host control" below), which overrides this.
process.env.HOST_RECONNECT_GRACE_MS = '5000';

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
  let nextClaimRpcFailure = null;
  const holdNextRead = () => {
    let markStarted;
    let releaseRead;
    const started = new Promise(resolve => { markStarted = resolve; });
    const blocked = new Promise(resolve => { releaseRead = resolve; });
    nextReadHold = { markStarted, blocked };
    return { started, release: releaseRead };
  };
  const failNextClaimRpc = error => { nextClaimRpcFailure = error; };
  let writeDelayMs = 0;
  const delayWrites = ms => { writeDelayMs = ms; };
  const server = createServer(async (request, response) => {
    const url = new URL(request.url, 'http://127.0.0.1');
    if (url.pathname === '/rest/v1/rpc/claim_auction_franchise' && request.method === 'POST') {
      if (nextClaimRpcFailure) {
        const error = nextClaimRpcFailure;
        nextClaimRpcFailure = null;
        response.writeHead(404, { 'content-type': 'application/json' }).end(JSON.stringify(error));
        return;
      }
      let payload = '';
      for await (const chunk of request) payload += chunk;
      const { p_room_code: code, p_team_index: teamIndex, p_franchise_index: franchiseIndex,
        p_player_id: playerId, p_state: state } = JSON.parse(payload);
      const room = rooms.find(row => row.room_code === code && row.room_kind === 'ipl' && row.is_open);
      const engine = room?.state?.engine;
      const teams = Array.isArray(engine?.teams) ? engine.teams : [];
      const owners = team => Array.isArray(team?.ns) && team.ns.length
        ? team.ns : team?.pk ? [{ pk: team.pk }] : [];
      const base = (team, index) => Number.isInteger(team?.bs) ? team.bs : index;
      const available = room && (engine.phase === 'wait'
        || (Array.isArray(engine.gone) && engine.gone.includes(teamIndex)))
        && !teams.some((team, index) => base(team, index) === franchiseIndex
          && owners(team).some(owner => owner.pk !== playerId));
      if (available) room.state = structuredClone(state);
      response.writeHead(200, { 'content-type': 'application/json' }).end(JSON.stringify(!!available));
      return;
    }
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
        if (writeDelayMs) await new Promise(resolveDelay => setTimeout(resolveDelay, writeDelayMs));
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
  return { rooms, server, holdNextRead, failNextClaimRpc, delayWrites };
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

test('simultaneous continuation claims are arbitrated by Supabase across backend instances', async () => {
  const { rooms, server: supabaseStub, failNextClaimRpc } = makeSupabaseStub();
  const supabasePort = await unusedPort();
  supabaseStub.listen(supabasePort, '127.0.0.1');
  await once(supabaseStub, 'listening');

  const backends = [];
  const clients = [];
  const startBackend = async () => {
    const port = await unusedPort();
    const child = spawn(process.execPath, ['server.js'], {
      cwd: backendDir,
      env: {
        ...process.env,
        NODE_ENV: 'production',
        PORT: String(port),
        FRONTEND_ORIGINS: 'https://cricket-verse.example',
        SUPABASE_URL: `http://127.0.0.1:${supabasePort}`,
        SUPABASE_SERVICE_ROLE_KEY: 'test-service-role-key'
      },
      stdio: ['ignore', 'pipe', 'pipe']
    });
    const backend = { child, port, output: '' };
    child.stdout.on('data', chunk => { backend.output += chunk.toString(); });
    child.stderr.on('data', chunk => { backend.output += chunk.toString(); });
    backends.push(backend);
    for (let attempt = 0; attempt < 80; attempt++) {
      if (child.exitCode != null) throw new Error(`Backend exited early:\n${backend.output}`);
      try {
        if ((await fetch(`http://127.0.0.1:${port}/health`)).ok) return `http://127.0.0.1:${port}`;
      } catch {}
      await new Promise(resolveDelay => setTimeout(resolveDelay, 100));
    }
    throw new Error(`Backend did not start:\n${backend.output}`);
  };

  try {
    const firstUrl = await startBackend();
    const host = await connectSocket(firstUrl);
    clients.push(host);
    const hostToken = randomBytes(32).toString('hex');
    assert.equal((await emitAck(host, 'room:join', {
      kind: 'ipl', code: 'f7g8', asHost: true, playerId: 'host-player', hostToken, name: 'Host'
    })).ok, true);
    assert.equal((await emitAck(host, 'room:auction:create', {
      cfg: { mode: 'real', timer: 30, gap: 1, trade: 0, aiN: 0, maxH: 4, n: 282 }
    })).ok, true);
    assert.equal((await emitAck(host, 'room:act', { a: 'claim', t: 0, n: 'Host' })).ok, true);

    const formerPlayer = await connectSocket(firstUrl);
    clients.push(formerPlayer);
    assert.equal((await emitAck(formerPlayer, 'room:join', {
      kind: 'ipl', code: 'f7g8', playerId: 'former-player', name: 'Former'
    })).ok, true);
    assert.equal((await emitAck(formerPlayer, 'room:act', { a: 'claim', t: 1, n: 'Former' })).ok, true);

    const schemaProbe = createFrontendNet(firstUrl);
    clients.push(schemaProbe.socket);
    const schemaProbeChannel = await schemaProbe.net.join('ipl-f7g8', false, false);
    failNextClaimRpc({
      code: 'PGRST202',
      message: 'Could not find the public.claim_auction_franchise function in the schema cache'
    });
    await assert.rejects(
      schemaProbeChannel.emit('act', { a: 'claim', t: 2, n: 'Schema probe' }),
      error => error.code === 'database_setup_required'
    );
    assert.equal(rooms[0].state.engine.teams[2].pk, null,
      'a failed database claim must not persist a local optimistic selection');

    assert.equal((await emitAck(host, 'room:act', { a: 'start' })).ok, true);
    assert.equal((await emitAck(host, 'room:kick', { peer: 'former-player' })).ok, true);
    assert.equal(rooms[0].state.engine.gone.includes(1), true,
      'leaving during the auction should make the franchise available to continue');
    const progressBeforeClaims = {
      phase: rooms[0].state.engine.phase,
      i: rooms[0].state.engine.i,
      order: rooms[0].state.engine.order,
      sold: rooms[0].state.engine.sold
    };

    const secondUrl = await startBackend();
    const [claimantOne, claimantTwo] = await Promise.all([
      connectSocket(firstUrl), connectSocket(secondUrl)
    ]);
    clients.push(claimantOne, claimantTwo);
    assert.equal((await emitAck(claimantOne, 'room:join', {
      kind: 'ipl', code: 'f7g8', playerId: 'claimant-one', name: 'One'
    })).ok, true);
    assert.equal((await emitAck(claimantTwo, 'room:join', {
      kind: 'ipl', code: 'f7g8', playerId: 'claimant-two', name: 'Two'
    })).ok, true);

    const observedSockets = [host, claimantOne, claimantTwo];
    const statePackets = new Map(observedSockets.map(socket => [socket, []]));
    const stateListeners = new Map(observedSockets.map(socket => [socket, packet =>
      statePackets.get(socket).push(packet.data)]));
    stateListeners.forEach((listener, socket) => socket.on('room:state', listener));
    const results = await Promise.all([
      emitAck(claimantOne, 'room:act', { a: 'claim', t: 1, n: 'One' }),
      emitAck(claimantTwo, 'room:act', { a: 'claim', t: 1, n: 'Two' })
    ]);
    stateListeners.forEach((listener, socket) => socket.off('room:state', listener));

    assert.equal(results.filter(result => result.ok).length, 1,
      'exactly one concurrent player can own the franchise');
    const winnerId = results[0].ok ? 'claimant-one' : 'claimant-two';
    const rejectedClaim = results[0].ok ? results[1] : results[0];
    assert.equal(rejectedClaim.error.code, 'franchise_unavailable');
    const franchiseOwners = (rooms[0].state.engine.teams[1].ns || [])
      .map(owner => owner.pk);
    assert.deepEqual(franchiseOwners, [winnerId]);
    assert.equal(rooms[0].state.engine.gone.includes(1), false,
      'the winning claim must immediately remove the franchise from the continue list');
    assert.deepEqual({
      phase: rooms[0].state.engine.phase,
      i: rooms[0].state.engine.i,
      order: rooms[0].state.engine.order,
      sold: rooms[0].state.engine.sold
    }, progressBeforeClaims, 'continuing a franchise must preserve auction progress');
    const winningBackendSockets = winnerId === 'claimant-one' ? [host, claimantOne] : [claimantTwo];
    assert.ok(winningBackendSockets.every(socket => statePackets.get(socket).some(state =>
      !state.gone.includes(1) && state.teams[1].pk === winnerId)),
    'the winning backend must immediately broadcast the updated franchise to every socket in its room');
  } catch (error) {
    error.message += `\nBackend output:\n${backends.map(backend => backend.output).join('\n')}`;
    throw error;
  } finally {
    clients.forEach(socket => socket.disconnect());
    await Promise.all(backends.map(({ child }) => new Promise(resolveExit => {
      if (child.exitCode != null) return resolveExit();
      const timer = setTimeout(resolveExit, 3000);
      child.once('exit', () => {
        clearTimeout(timer);
        resolveExit();
      });
      child.kill('SIGTERM');
    })));
    await new Promise(resolveClose => supabaseStub.close(resolveClose));
  }
});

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
    const socketPreflight = origin => fetch(`${url}/socket.io/?EIO=4&transport=polling`, {
      method: 'OPTIONS',
      headers: {
        Origin: origin,
        'Access-Control-Request-Method': 'GET',
        'Access-Control-Request-Headers': 'content-type'
      }
    });
    const allowedSocketOrigin = await socketPreflight('https://cricket-verse.example');
    assert.equal(allowedSocketOrigin.headers.get('access-control-allow-origin'), 'https://cricket-verse.example');
    const unlistedSocketOrigin = await socketPreflight('https://unlisted.example');
    assert.equal(unlistedSocketOrigin.headers.get('access-control-allow-origin'), null);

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
    const guestRejoinToken = joined.rejoinToken;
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
    // Participants receive the sale first; the Supabase write follows immediately after.
    await waitForCondition(() => rooms[0].state.engine.sold?.[0]?.[0] === playerIndex);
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
      kind: 'ipl', code: 'a1b2', asHost: false, playerId: 'guest-player',
      rejoinToken: guestRejoinToken, name: 'Guest'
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
    assert.equal(rooms[0].presence.players.some(player =>
      player.id === 'guest-player' && player.left === true && player.online === false), true,
    'voluntarily leaving guest should leave the active roster but retain recovery identity');
    assert.equal(rooms[0].state.engine.teams[1].pk, 'guest-player');
    guestResume.disconnect();
    clients.splice(clients.indexOf(guestResume), 1);
    guestResume = await connectSocket(url);
    clients.push(guestResume);
    const guestRecoveredAfterLeave = await emitAck(guestResume, 'room:join', {
      kind: 'ipl', code: 'a1b2', asHost: false, playerId: 'guest-player',
      rejoinToken: guestRejoinToken, name: 'Guest'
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
      kind: 'ipl', code: 'a1b2', asHost: false, playerId: 'guest-player',
      rejoinToken: guestRejoinToken, name: 'Guest'
    });
    assert.equal(restoredGuest.ok, true);
    assert.equal(restoredGuest.state.i, 1);
    assert.equal(restoredGuest.state.teams[1].pk, 'guest-player');
    const unsoldAfterRestart = restoredGuest.state.phase === 'sold' && restoredGuest.state.res?.t === -1
      ? Promise.resolve(restoredGuest.state)
      : waitForRoomState(guestResume, state => state.phase === 'sold' && state.i === 1 && state.res?.t === -1, 8000);
    const unsold = await unsoldAfterRestart;
    assert.ok(unsold.uns.includes(unsold.res.p));
    await waitForCondition(() => rooms[0].state.engine.phase === 'sold'
      && rooms[0].state.engine.uns.includes(unsold.res.p));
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
    assert.deepEqual(directory.rooms.map(entry => entry.room_code), [],
      'persisted open rooms with no real socket connections must be hidden');
    assert.equal(rooms[0].presence.players[0].online, false, 'backend restart should mark old online presence disconnected');
    assert.deepEqual(rooms.find(entry => entry.room_code === 'r4s5').presence.players.map(player => player.id),
      ['recent-player', 'online-player', 'unknown-player'], 'cleanup must retain recent, online, and undated players');
    assert.equal(rooms.find(entry => entry.room_code === 'r4s5').state.keep, 'auction-state');

    const url = `http://127.0.0.1:${appPort}`;
    observer = connect(url, { transports: ['websocket'], reconnection: false, timeout: 5000 });
    await new Promise((resolve, reject) => {
      observer.once('connect', resolve);
      observer.once('connect_error', reject);
    });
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
    const removedRoomUpdate = waitForSocketEvent(observer, 'rooms:update', update =>
      !update.rooms?.some(entry => entry.room_code === 'm7n8'));
    assert.equal((await emitAck(host, 'room:leave', {})).ok, true);
    await removedRoomUpdate;
    assert.equal(rooms.find(entry => entry.room_code === 'm7n8')?.is_open, true,
      'leaving Public Rooms must hide the room without deleting its database record');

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

test('host leave and disconnect transfer leadership without closing active rooms', async () => {
  const { rooms, server: supabaseStub } = makeSupabaseStub();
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
    const guestJoin = await emitAck(guest, 'room:join', {
      kind: 'ipl', code: 'p2q3', playerId: 'guest-player', name: 'Guest'
    });
    assert.equal(guestJoin.ok, true);
    const savedState = structuredClone(rooms.find(room => room.room_code === 'p2q3').state);
    const hostTransfer = waitForSocketEvent(guest, 'room:host:changed', update =>
      update.hostPlayerId === 'guest-player');
    const transferredDirectory = waitForSocketEvent(observer, 'rooms:update', update =>
      update.rooms?.some(room => room.room_code === 'p2q3' && room.host_name === 'Guest'));
    assert.equal((await emitAck(host, 'room:leave', {})).ok, true);
    assert.equal((await hostTransfer).hostPlayerId, 'guest-player');
    await transferredDirectory;
    assert.equal((await emitAck(host, 'room:leave', {})).ok, true);
    const transferredRoom = rooms.find(room => room.room_code === 'p2q3');
    assert.equal(transferredRoom.is_open, true);
    assert.equal(transferredRoom.presence.hostPlayerId, 'guest-player');
    assert.equal(transferredRoom.host_id, createHash('sha256').update(guestJoin.rejoinToken).digest('hex'));
    assert.deepEqual(transferredRoom.state.engine, {
      ...savedState.engine, hpk: 'guest-player', hn: 'Guest'
    });
    const refreshResponse = await fetch(`${url}/api/rooms`, { cache: 'no-store' });
    const refreshedDirectory = await refreshResponse.json();
    await waitForCondition(() => directorySnapshots.some(snapshot =>
      snapshot.rooms.some(room => room.room_code === 'p2q3' && room.host_name === 'Guest')));
    const openSnapshot = directorySnapshots.find(snapshot =>
      snapshot.rooms.some(room => room.room_code === 'p2q3' && room.host_name === 'Guest'));
    assert.ok(openSnapshot, 'the adapter should receive the open room snapshot');
    const acceptedCount = directorySnapshots.length;
    assert.equal(directoryUi.net.acceptRooms(openSnapshot.rooms, openSnapshot.revision), false,
      'a duplicate snapshot must be rejected by the adapter');
    assert.equal(directorySnapshots.length, acceptedCount);
    assert.equal(directorySnapshots[directorySnapshots.length - 1].rooms
      .some(room => room.room_code === 'p2q3'), true);

    const recoveryAttempt = await emitAck(host, 'room:join', {
      kind: 'ipl', code: 'p2q3', asHost: true, createIfMissing: false,
      playerId: 'host-player', hostToken, name: 'Host'
    });
    assert.equal(recoveryAttempt.ok, false, 'the former host cannot reclaim leadership after transfer');
    assert.equal(recoveryAttempt.error.code, 'host_conflict');

    const reconnectToken = randomBytes(32).toString('hex');
    const reconnectingHost = await connectSocket(url);
    clients.push(reconnectingHost);
    assert.equal((await emitAck(reconnectingHost, 'room:join', {
      kind: 'ipl', code: 'r5s6', asHost: true, playerId: 'reconnecting-host',
      hostToken: reconnectToken, name: 'Host'
    })).ok, true);
    const disconnectedHostGuest = await connectSocket(url);
    clients.push(disconnectedHostGuest);
    const disconnectedGuestJoin = await emitAck(disconnectedHostGuest, 'room:join', {
      kind: 'ipl', code: 'r5s6', playerId: 'connected-guest', name: 'Guest'
    });
    assert.equal(disconnectedGuestJoin.ok, true);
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

    const staleObserver = await connectSocket(url);
    clients.push(staleObserver);
    const staleObserverUpdates = [];
    staleObserver.on('rooms:update', update => staleObserverUpdates.push(update));
    const disconnectTransfer = waitForSocketEvent(disconnectedHostGuest, 'room:host:changed', update =>
      update.hostPlayerId === 'connected-guest');
    refreshedHost.disconnect();
    assert.equal((await disconnectTransfer).hostPlayerId, 'connected-guest');
    await waitForCondition(() => rooms.find(room => room.room_code === 'r5s6').presence.hostPlayerId === 'connected-guest');
    assert.equal(rooms.find(room => room.room_code === 'r5s6').is_open, true);
    assert.equal(rooms.find(room => room.room_code === 'r5s6').host_id,
      createHash('sha256').update(disconnectedGuestJoin.rejoinToken).digest('hex'));
    await waitForCondition(() => staleObserverUpdates.some(update => update.rooms?.some(room =>
      room.room_code === 'r5s6' && room.host_name === 'Guest')));
    assert.ok(staleObserverUpdates.some(update => update.rooms?.some(room =>
      room.room_code === 'r5s6' && room.host_name === 'Guest')));
    assert.equal(staleObserverUpdates[staleObserverUpdates.length - 1].rooms
      .some(room => room.room_code === 'r5s6' && room.host_name === 'Guest'), true);
    assert.equal(refreshResponse.headers.get('cache-control'), 'no-store');
    assert.ok(refreshedDirectory.revision);
    assert.equal(refreshedDirectory.rooms.find(room => room.room_code === 'p2q3').host_name, 'Guest');
    assert.ok(staleObserverUpdates.every((update, index) => index === 0
      || update.revision.epoch > staleObserverUpdates[index - 1].revision.epoch
      || (update.revision.epoch === staleObserverUpdates[index - 1].revision.epoch
        && update.revision.sequence > staleObserverUpdates[index - 1].revision.sequence)),
    'directory revisions must be strictly increasing');

    await stopBackend();
    childOutput = '';
    child = spawnBackend();
    child.stdout.on('data', chunk => { childOutput += chunk.toString(); });
    child.stderr.on('data', chunk => { childOutput += chunk.toString(); });
    await waitForBackend();
    const restartedResponse = await fetch(`${url}/api/rooms`, { cache: 'no-store' });
    assert.equal(restartedResponse.headers.get('cache-control'), 'no-store');
    const restartedDirectory = await restartedResponse.json();
    assert.equal(restartedDirectory.rooms.filter(room => ['p2q3', 'r5s6'].includes(room.room_code)).length, 0,
      'backend restart must not show rooms until real socket connections rejoin');
    assert.ok(restartedDirectory.revision.epoch > refreshedDirectory.revision.epoch,
      'backend restart should create a newer directory epoch');
    const verifier = await connectSocket(url);
    clients.push(verifier);
    const restoredRoomJoin = await emitAck(verifier, 'room:join', {
      kind: 'ipl', code: 'p2q3', asHost: true, createIfMissing: false,
      playerId: 'guest-player', hostToken: guestJoin.rejoinToken, name: 'Guest'
    });
    assert.equal(restoredRoomJoin.ok, true, 'transferred host ownership must survive backend restart');
    assert.equal(restoredRoomJoin.role, 'host');
  } catch (error) {
    error.message += `\nBackend output:\n${childOutput}`;
    throw error;
  } finally {
    clients.forEach(socket => socket.disconnect());
    await stopBackend();
    await new Promise(resolveClose => supabaseStub.close(resolveClose));
  }
});

test('a returning guest securely reclaims their franchise and renamed auction identity', async () => {
  const { rooms, server: supabaseStub } = makeSupabaseStub();
  const [supabasePort, appPort] = await Promise.all([unusedPort(), unusedPort()]);
  supabaseStub.listen(supabasePort, '127.0.0.1');
  await once(supabaseStub, 'listening');

  let childOutput = '';
  const spawnBackend = () => {
    const backendProcess = spawn(process.execPath, ['server.js'], {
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
    backendProcess.stdout.on('data', chunk => { childOutput += chunk.toString(); });
    backendProcess.stderr.on('data', chunk => { childOutput += chunk.toString(); });
    return backendProcess;
  };
  let child = spawnBackend();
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
      cfg: { mode: 'real', timer: 10, gap: 3, trade: 0, aiN: 0, maxH: 3, n: 282 }
    })).ok, true);
    const guestStorage = createStorage();
    guestStorage.setItem('ipl27name', 'Shannu');
    const guestTab = createFrontendNet(url, guestStorage, createStorage());
    const guest = guestTab.socket;
    clients.push(guest);
    const firstChannel = await guestTab.net.join('ipl-r3t4', false);
    const originalPlayerId = firstChannel.playerId;
    const savedCredential = JSON.parse(guestStorage.getItem('cvRoomRecoveryCredentials'))
      .find(entry => entry.playerId === originalPlayerId);
    const rejoinToken = savedCredential.rejoinToken;
    assert.equal((await emitAck(host, 'room:act', { a: 'claim', t: 0, n: 'Host' })).ok, true);
    assert.equal((await emitAck(guest, 'room:act', { a: 'claim', t: 1, n: 'Shannu' })).ok, true);
    const savedBeforeLeave = rooms[0].state.engine.teams[1];
    assert.equal(savedBeforeLeave.pk, originalPlayerId);

    assert.equal((await emitAck(guest, 'room:leave', {})).ok, true);
    assert.equal(rooms[0].is_open, true);
    assert.equal(rooms[0].presence.players.some(player => player.id === originalPlayerId), true);
    assert.equal(rooms[0].state.engine.teams[1].pk, originalPlayerId);
    const availableAfterLeave = await emitAck(host, 'room:recover', {
      kind: 'ipl', code: 'r3t4', credentials: []
    });
    assert.equal(availableAfterLeave.ok, true);
    assert.equal(availableAfterLeave.availableCandidates.some(candidate =>
      candidate.playerId === originalPlayerId && candidate.franchiseIndex === 1), true,
    'an owned offline franchise must be offered for direct rejoining');
    const franchiseUpdate = waitForSocketEvent(host, 'room:franchise:update', update =>
      update.availableCandidates?.some(candidate => candidate.playerId === originalPlayerId) === false);
    const simultaneousDirectReturns = await Promise.all([connectSocket(url), connectSocket(url)]);
    clients.push(...simultaneousDirectReturns);
    const simultaneousReclaims = await Promise.all(simultaneousDirectReturns.map(directReturn =>
      emitAck(directReturn, 'room:join', {
        kind: 'ipl', code: 'r3t4', playerId: 'new-direct-tab',
        recoveryPlayerId: originalPlayerId, rejoinToken, name: 'Arjun'
      })));
    const successfulReclaims = simultaneousReclaims.filter(result => result.ok);
    assert.equal(successfulReclaims.length, 1,
      'simultaneous selection must allow exactly one franchise owner');
    assert.equal(simultaneousReclaims.filter(result => result.ok).every(result =>
      result.playerId === originalPlayerId), true);
    const ownedUpdate = await franchiseUpdate;
    assert.equal(ownedUpdate.availableCandidates.some(candidate =>
      candidate.playerId === originalPlayerId), false,
    'Socket.IO must immediately remove a reclaimed franchise');
    const winningSocket = simultaneousDirectReturns[simultaneousReclaims.findIndex(result => result.ok)];
    assert.equal((await emitAck(winningSocket, 'room:leave', {})).ok, true);
    guest.disconnect();
    host.disconnect();
    const stoppedChild = child;
    stoppedChild.kill('SIGTERM');
    await new Promise(resolveExit => {
      if (stoppedChild.exitCode != null) return resolveExit();
      stoppedChild.once('exit', resolveExit);
      setTimeout(resolveExit, 3000);
    });
    child = spawnBackend();
    let restoredBackendReady = false;
    for (let attempt = 0; attempt < 80; attempt++) {
      if (child.exitCode != null) throw new Error(`Backend exited after restart:\n${childOutput}`);
      try {
        const response = await fetch(`http://127.0.0.1:${appPort}/health`);
        if (response.ok) { restoredBackendReady = true; break; }
      } catch {}
      await new Promise(resolveDelay => setTimeout(resolveDelay, 100));
    }
    assert.equal(restoredBackendReady, true, `Backend did not restart:\n${childOutput}`);
    const restoredHost = await connectSocket(url);
    clients.push(restoredHost);
    const hostRestored = await emitAck(restoredHost, 'room:join', {
      kind: 'ipl', code: 'r3t4', asHost: true, playerId: 'host-player', hostToken, name: 'Host'
    });
    assert.equal(hostRestored.ok, true);
    assert.equal(hostRestored.state.teams[1].pk, originalPlayerId);
    const returnedStorage = createStorage();
    returnedStorage.setItem('ipl27name', 'Arjun');
    const returningTab = createFrontendNet(url, returnedStorage, createStorage());
    const returnedGuest = returningTab.socket;
    clients.push(returnedGuest);
    const recovery = await returningTab.net.recover('ipl-r3t4', rejoinToken);
    assert.equal(recovery.length, 1);
    assert.equal(recovery[0].playerId, originalPlayerId);
    assert.equal(recovery[0].teamIndex, 1);
    assert.equal(recovery[0].franchiseIndex, 1);
    assert.equal(recovery[0].name, 'Arjun');
    assert.equal(JSON.stringify(recovery).includes(rejoinToken), false);
    assert.equal(JSON.stringify(recovery).includes('credentialHash'), false);
    assert.equal(JSON.parse(returnedStorage.getItem('cvRoomRecoveryCredentials'))[0].rejoinToken, rejoinToken);
    const returnedChannel = await returningTab.net.join('ipl-r3t4', false, true, {
      recoveryKey: recovery[0].recoveryKey
    });
    assert.equal(returnedChannel.playerId, originalPlayerId);
    assert.equal(returnedChannel.recovered.data.teams[1].pk, originalPlayerId);
    assert.equal(returnedChannel.recovered.data.teams[1].ns[0].n, 'Arjun');
    assert.equal(rooms[0].presence.players.filter(player => player.id === originalPlayerId).length, 1);
    assert.equal(rooms[0].presence.players.find(player => player.id === originalPlayerId).name, 'Arjun');
    assert.equal(rooms[0].presence.players.find(player => player.id === originalPlayerId).credentialHash,
      createHash('sha256').update(rejoinToken).digest('hex'));
    const publicDirectory = await fetch(`${url}/api/rooms`).then(response => response.json());
    const publicDirectoryJson = JSON.stringify(publicDirectory);
    assert.equal(publicDirectoryJson.includes('credentialHash'), false);
    assert.equal(publicDirectoryJson.includes(createHash('sha256').update(rejoinToken).digest('hex')), false);

    const simultaneous = await Promise.all([connectSocket(url), connectSocket(url)]);
    clients.push(...simultaneous);
    const concurrentRejoins = await Promise.all(simultaneous.map(socket => emitAck(socket, 'room:join', {
      kind: 'ipl', code: 'r3t4', playerId: 'new-tab-id', rejoinToken, name: 'Arjun'
    })));
    assert.ok(concurrentRejoins.every(result => result.ok && result.playerId === originalPlayerId));
    assert.equal(rooms[0].presence.players.filter(player => player.id === originalPlayerId).length, 1);

    const impostor = await connectSocket(url);
    clients.push(impostor);
    const stolenId = await emitAck(impostor, 'room:join', {
      kind: 'ipl', code: 'r3t4', playerId: originalPlayerId,
      rejoinToken: randomBytes(32).toString('hex'), name: 'Impostor'
    });
    assert.equal(stolenId.ok, false);
    assert.equal(stolenId.error.code, 'identity_conflict');
    assert.equal((await emitAck(impostor, 'room:join', {
      kind: 'ipl', code: 'r3t4', playerId: 'new-player',
      rejoinToken: randomBytes(32).toString('hex'), name: 'New Player'
    })).ok, true);
    assert.equal(rooms[0].state.engine.phase, 'wait');
    const duplicateFranchise = await emitAck(impostor, 'room:act', { a: 'claim', t: 1, n: 'New Player' });
    assert.equal(duplicateFranchise.ok, false, JSON.stringify({
      duplicateFranchise, team: rooms[0].state.engine.teams[1], phase: rooms[0].state.engine.phase
    }));
    assert.equal((await emitAck(impostor, 'room:act', { a: 'claim', t: 2, n: 'New Player' })).ok, true);

    const savedGuest = rooms[0].presence.players.find(player => player.id === originalPlayerId);
    assert.ok(savedGuest.credentialHash);
    const directRecoveryTab = createFrontendNet(url, createStorage(), createStorage());
    clients.push(directRecoveryTab.socket);
    const directCandidates = await directRecoveryTab.net.recover('ipl-r3t4');
    assert.equal(directCandidates.some(candidate =>
      candidate.playerId === originalPlayerId && candidate.available === true), false,
    'a franchise owned by a currently connected player must not be offered');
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

test('host leave transfers room leadership to the next eligible online participant', async () => {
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
    const url = `http://127.0.0.1:${appPort}`;
    for (let attempt = 0; attempt < 80; attempt++) {
      if (child.exitCode != null) throw new Error(`Backend exited early:\n${childOutput}`);
      try {
        if ((await fetch(`${url}/health`)).ok) break;
      } catch {}
      await new Promise(resolveDelay => setTimeout(resolveDelay, 100));
    }
    const hostToken = randomBytes(32).toString('hex');
    const host = await connectSocket(url);
    clients.push(host);
    assert.equal((await emitAck(host, 'room:join', {
      kind: 'ipl', code: 't7u8', asHost: true, playerId: 'original-host', hostToken, name: 'Original'
    })).ok, true);
    assert.equal((await emitAck(host, 'room:auction:create', {
      cfg: { mode: 'real', timer: 30, gap: 3, trade: 0, aiN: 0, maxH: 5, n: 282 }
    })).ok, true);
    assert.equal((await emitAck(host, 'room:act', { a: 'claim', t: 0, n: 'Original' })).ok, true);
    const offlineToken = randomBytes(32).toString('hex');
    const offlineGuest = await connectSocket(url);
    clients.push(offlineGuest);
    assert.equal((await emitAck(offlineGuest, 'room:join', {
      kind: 'ipl', code: 't7u8', playerId: 'offline-first', rejoinToken: offlineToken, name: 'Offline First'
    })).ok, true);
    assert.equal((await emitAck(offlineGuest, 'room:act', { a: 'claim', t: 1, n: 'Offline First' })).ok, true);
    offlineGuest.disconnect();
    await waitForCondition(() => rooms[0].presence.players
      .find(player => player.id === 'offline-first')?.online === false);

    const guestToken = randomBytes(32).toString('hex');
    const guest = await connectSocket(url);
    clients.push(guest);
    assert.equal((await emitAck(guest, 'room:join', {
      kind: 'ipl', code: 't7u8', playerId: 'next-host', rejoinToken: guestToken, name: 'Next'
    })).ok, true);
    assert.equal((await emitAck(guest, 'room:act', { a: 'claim', t: 2, n: 'Next' })).ok, true);
    const guestLeave = await connectSocket(url);
    clients.push(guestLeave);
    assert.equal((await emitAck(guestLeave, 'room:join', {
      kind: 'ipl', code: 't7u8', playerId: 'guest-leaves', name: 'Guest Leaves'
    })).ok, true);
    assert.equal((await emitAck(guestLeave, 'room:leave', {})).ok, true);
    assert.equal(rooms[0].is_open, true);
    assert.equal(rooms[0].presence.hostPlayerId, 'original-host', 'guest leave must not transfer leadership');
    const afterToken = randomBytes(32).toString('hex');
    const afterGuest = await connectSocket(url);
    clients.push(afterGuest);
    assert.equal((await emitAck(afterGuest, 'room:join', {
      kind: 'ipl', code: 't7u8', playerId: 'after-host', rejoinToken: afterToken, name: 'After'
    })).ok, true);
    assert.equal((await emitAck(afterGuest, 'room:act', { a: 'claim', t: 3, n: 'After' })).ok, true);
    const savedState = structuredClone(rooms[0].state);

    const firstTransfer = waitForSocketEvent(guest, 'room:host:changed', event =>
      event.hostPlayerId === 'next-host');
    assert.equal((await emitAck(host, 'room:leave', {})).ok, true);
    assert.equal(rooms[0].is_open, true, 'host leave must not close an active room');
    assert.equal(rooms[0].host_id, createHash('sha256').update(guestToken).digest('hex'));
    assert.equal(rooms[0].presence.hostPlayerId, 'next-host');
    assert.equal(rooms[0].presence.players.find(player => player.id === 'next-host').role, 'host');
    assert.equal(rooms[0].presence.players.find(player => player.id === 'original-host').role, 'guest');
    let directory = await (await fetch(`${url}/api/rooms`)).json();
    assert.equal(directory.rooms.filter(room => room.room_code === 't7u8').length, 1);
    assert.equal(directory.rooms.find(room => room.room_code === 't7u8').host_name, 'Next');
    const transferredState = structuredClone(rooms[0].state);
    const expectedEngine = { ...savedState.engine, hpk: 'next-host', hn: 'Next' };
    assert.deepEqual(transferredState.engine, expectedEngine, 'host transfer must preserve the complete auction state');
    assert.deepEqual(transferredState.clock, savedState.clock, 'host transfer must preserve auction timers');
    assert.equal(transferredState.client.hpk, 'next-host');
    assert.equal(transferredState.client.hn, 'Next');
    assert.equal((await firstTransfer).previousHostId, 'original-host');
    assert.equal((await emitAck(host, 'room:auction:create', {
      cfg: { mode: 'real', timer: 30, gap: 3, trade: 0, aiN: 0, maxH: 5, n: 282 }
    })).error.code, 'not_host', 'the previous host must lose host permissions');
    assert.equal((await emitAck(guest, 'room:auction:create', {
      cfg: { mode: 'real', timer: 30, gap: 3, trade: 0, aiN: 0, maxH: 5, n: 282 }
    })).resumed, true, 'the new host must retain host permissions and resume the same auction');

    const secondTransfer = waitForSocketEvent(afterGuest, 'room:host:changed', event =>
      event.hostPlayerId === 'after-host');
    assert.equal((await emitAck(guest, 'room:leave', {})).ok, true);
    assert.equal(rooms[0].presence.hostPlayerId, 'after-host', 'host departure must transfer leadership repeatedly');
    assert.equal((await secondTransfer).previousHostId, 'next-host');
    assert.equal(rooms[0].presence.players.filter(player => player.role === 'host').length, 1);
    assert.equal(rooms[0].is_open, true);
    directory = await (await fetch(`${url}/api/rooms`)).json();
    assert.equal(directory.rooms.filter(room => room.room_code === 't7u8').length, 1);
    assert.equal(directory.rooms.find(room => room.room_code === 't7u8').host_name, 'After');

    const formerHost = await connectSocket(url);
    clients.push(formerHost);
    const formerHostJoin = await emitAck(formerHost, 'room:join', {
      kind: 'ipl', code: 't7u8', playerId: 'original-host',
      rejoinToken: hostToken, name: 'Original Returned'
    });
    assert.equal(formerHostJoin.ok, true);
    assert.equal(formerHostJoin.role, 'guest', 'the previous host must return as a guest');
    assert.equal(rooms[0].presence.hostPlayerId, 'after-host');
    formerHost.disconnect();

    const stoppedChild = child;
    stoppedChild.kill('SIGTERM');
    await new Promise(resolveExit => {
      if (stoppedChild.exitCode != null) return resolveExit();
      stoppedChild.once('exit', resolveExit);
      setTimeout(resolveExit, 3000);
    });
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
    let restored = false;
    for (let attempt = 0; attempt < 80; attempt++) {
      if (child.exitCode != null) throw new Error(`Backend exited after restart:\n${childOutput}`);
      try {
        if ((await fetch(`${url}/health`)).ok) { restored = true; break; }
      } catch {}
      await new Promise(resolveDelay => setTimeout(resolveDelay, 100));
    }
    assert.equal(restored, true);
    const resumedHost = await connectSocket(url);
    clients.push(resumedHost);
    const resumed = await emitAck(resumedHost, 'room:join', {
      kind: 'ipl', code: 't7u8', asHost: true, playerId: 'after-host',
      hostToken: afterToken, name: 'After'
    });
    assert.equal(resumed.ok, true);
    assert.equal(resumed.role, 'host');
    assert.equal(resumed.state.hpk, 'after-host');
    assert.equal((await emitAck(resumedHost, 'room:auction:create', {
      cfg: { mode: 'real', timer: 30, gap: 3, trade: 0, aiN: 0, maxH: 5, n: 282 }
    })).resumed, true, 'the transferred host must remain authoritative after backend restart');
    assert.equal(rooms[0].is_open, true);
    assert.equal(rooms[0].state.engine.teams[1].pk, 'offline-first');
    assert.equal(rooms[0].state.engine.teams[2].pk, 'next-host');
    assert.equal(rooms[0].state.engine.teams[3].pk, 'after-host');
    const returningPlayer = await connectSocket(url);
    clients.push(returningPlayer);
    const returned = await emitAck(returningPlayer, 'room:join', {
      kind: 'ipl', code: 't7u8', playerId: 'original-host',
      rejoinToken: hostToken, name: 'Original Returned'
    });
    assert.equal(returned.ok, true);
    assert.equal(returned.role, 'guest');
    const disconnectStarted = Date.now();
    resumedHost.disconnect();
    await new Promise(resolveDelay => setTimeout(resolveDelay, 1000));
    assert.equal(rooms[0].presence.hostPlayerId, 'after-host', 'the host remains during the five-second reconnect grace');
    await waitForCondition(() => rooms[0].presence.hostPlayerId === 'original-host', 8000);
    assert.ok(Date.now() - disconnectStarted >= 4500, 'disconnected host transfer must wait for the grace period');
    assert.equal(rooms[0].host_id, createHash('sha256').update(hostToken).digest('hex'));
    assert.equal(rooms[0].is_open, true);
  } catch (error) {
    error.message += `\nBackend output:\n${childOutput}`;
    throw error;
  } finally {
    clients.forEach(socket => socket.disconnect());
    if (child.exitCode == null) child.kill('SIGTERM');
    await new Promise(resolveExit => {
      if (child.exitCode != null) return resolveExit();
      child.once('exit', resolveExit);
      setTimeout(resolveExit, 3000);
    });
    await new Promise(resolveClose => supabaseStub.close(resolveClose));
  }
});

test('Socket.IO adapter follows host transfer and restores the transferred host credential', async () => {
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
    const url = `http://127.0.0.1:${appPort}`;
    for (let attempt = 0; attempt < 80; attempt++) {
      if (child.exitCode != null) throw new Error(`Backend exited early:\n${childOutput}`);
      try {
        if ((await fetch(`${url}/health`)).ok) break;
      } catch {}
      await new Promise(resolveDelay => setTimeout(resolveDelay, 100));
    }
    const hostToken = randomBytes(32).toString('hex');
    const host = await connectSocket(url);
    clients.push(host);
    assert.equal((await emitAck(host, 'room:join', {
      kind: 'ipl', code: 'u8v9', asHost: true, playerId: 'adapter-host',
      hostToken, name: 'Host'
    })).ok, true);
    assert.equal((await emitAck(host, 'room:auction:create', {
      cfg: { mode: 'real', timer: 30, gap: 3, trade: 0, aiN: 0, maxH: 2, n: 282 }
    })).ok, true);

    const frontend = createFrontendNet(url);
    clients.push(frontend.socket);
    const guest = await frontend.net.join('ipl-u8v9', false, false);
    const promoted = new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('Adapter did not receive host promotion')), 5000);
      guest.on('host:role', event => {
        if (event.role !== 'host') return;
        clearTimeout(timer);
        resolve(event);
      });
    });
    const rawPromotion = waitForSocketEvent(frontend.socket, 'room:host:role');
    assert.equal(guest.role, 'guest');
    assert.equal((await emitAck(host, 'room:leave', {})).ok, true);
    await waitForCondition(() => rooms[0].presence.hostPlayerId === guest.playerId);
    const rawRoleChange = await rawPromotion;
    assert.equal(rawRoleChange.role, 'host');
    const roleChange = await promoted;
    assert.equal(roleChange.hostPlayerId, guest.playerId);
    assert.equal(guest.role, 'host');
    assert.equal(guest.joinInput.asHost, true);
    assert.equal(rooms[0].host_id, createHash('sha256').update(guest.joinInput.hostToken).digest('hex'));
    assert.equal((await guest.emit('auction:create', {
      cfg: { mode: 'real', timer: 30, gap: 3, trade: 0, aiN: 0, maxH: 2, n: 282 }
    })).resumed, true);

    await guest.leave();
    const restoredHost = await frontend.net.join('ipl-u8v9', true, false);
    assert.equal(restoredHost.role, 'host');
    assert.equal(restoredHost.playerId, guest.playerId);
    assert.equal(rooms[0].is_open, true);
  } catch (error) {
    error.message += `\nBackend output:\n${childOutput}`;
    throw error;
  } finally {
    clients.forEach(socket => socket.disconnect());
    if (child.exitCode == null) child.kill('SIGTERM');
    await new Promise(resolveExit => {
      if (child.exitCode != null) return resolveExit();
      child.once('exit', resolveExit);
      setTimeout(resolveExit, 3000);
    });
    await new Promise(resolveClose => supabaseStub.close(resolveClose));
  }
});

async function startTestBackend(envOverrides = {}) {
  const stub = makeSupabaseStub();
  const [supabasePort, appPort] = await Promise.all([unusedPort(), unusedPort()]);
  stub.server.listen(supabasePort, '127.0.0.1');
  await once(stub.server, 'listening');
  const child = spawn(process.execPath, ['server.js'], {
    cwd: backendDir,
    env: {
      ...process.env,
      NODE_ENV: 'production',
      PORT: String(appPort),
      FRONTEND_ORIGINS: 'https://cricket-verse.example',
      SUPABASE_URL: `http://127.0.0.1:${supabasePort}`,
      SUPABASE_SERVICE_ROLE_KEY: 'test-service-role-key',
      ...envOverrides
    },
    stdio: ['ignore', 'pipe', 'pipe']
  });
  let output = '';
  child.stdout.on('data', chunk => { output += chunk.toString(); });
  child.stderr.on('data', chunk => { output += chunk.toString(); });
  const url = `http://127.0.0.1:${appPort}`;
  for (let attempt = 0; attempt < 80; attempt++) {
    if (child.exitCode != null) throw new Error(`Backend exited early:\n${output}`);
    try { if ((await fetch(`${url}/health`)).ok) break; } catch {}
    await new Promise(resolveDelay => setTimeout(resolveDelay, 100));
  }
  const clients = [];
  return {
    ...stub, url, clients, output: () => output,
    async socket() { const client = await connectSocket(url); clients.push(client); return client; },
    async stop() {
      clients.forEach(client => client.disconnect());
      child.kill('SIGTERM');
      await new Promise(resolveExit => {
        if (child.exitCode != null) return resolveExit();
        child.once('exit', resolveExit);
        setTimeout(resolveExit, 3000);
      });
      await new Promise(resolveClose => stub.server.close(resolveClose));
    }
  };
}

test('participants find rooms by code, see changes before the save finishes, and get action-specific errors', async () => {
  const backend = await startTestBackend();
  try {
    const hostToken = randomBytes(32).toString('hex');
    const host = await backend.socket();
    assert.equal((await emitAck(host, 'room:join', {
      kind: 'ipl', code: 'p7q8', asHost: true, playerId: 'host-p', hostToken, name: 'Host'
    })).ok, true);
    assert.equal((await emitAck(host, 'room:auction:create', { cfg: { mode: 'mini', maxH: 4, aiN: 2 } })).ok, true);
    const guest = await backend.socket();
    const guestJoin = await emitAck(guest, 'room:join', {
      kind: 'ipl', code: 'p7q8', playerId: 'guest-p', rejoinToken: randomBytes(32).toString('hex'), name: 'Anu'
    });
    assert.equal(guestJoin.ok, true);
    const rival = await backend.socket();
    assert.equal((await emitAck(rival, 'room:join', {
      kind: 'ipl', code: 'p7q8', playerId: 'rival-p', rejoinToken: randomBytes(32).toString('hex'), name: 'Ravi'
    })).ok, true);

    // Direct room-code lookup used by the Join button.
    const found = await fetch(`${backend.url}/api/rooms/P7Q8`);
    assert.equal(found.status, 200);
    assert.deepEqual(await found.json(), { room_code: 'p7q8', room_kind: 'ipl' });
    const missing = await fetch(`${backend.url}/api/rooms/zzzz`);
    assert.equal(missing.status, 404);
    assert.match(missing.headers.get('content-type'), /application\/json/);
    const probeTab = createFrontendNet(backend.url);
    backend.clients.push(probeTab.socket);
    assert.equal(await probeTab.net.probe('p7q8'), 'ipl');
    assert.equal(await probeTab.net.probe('zzzz'), null);

    // Duplicate franchise claims are refused with a franchise-specific error.
    assert.equal((await emitAck(host, 'room:act', { a: 'claim', t: 0, n: 'Host' })).ok, true);
    assert.equal((await emitAck(guest, 'room:act', { a: 'claim', t: 1, n: 'Anu' })).ok, true);
    const duplicate = await emitAck(rival, 'room:act', { a: 'claim', t: 1, n: 'Ravi' });
    assert.equal(duplicate.ok, false);
    assert.equal(duplicate.error.code, 'franchise_unavailable');
    assert.equal(backend.rooms[0].state.engine.teams[1].pk, 'guest-p');
    assert.equal((await emitAck(rival, 'room:act', { a: 'claim', t: 2, n: 'Ravi' })).ok, true);

    // When the host opens retentions every participant receives the same phase.
    const guestRetain = waitForRoomState(guest, state => state.phase === 'retain');
    const rivalRetain = waitForRoomState(rival, state => state.phase === 'retain');
    assert.equal((await emitAck(host, 'room:act', { a: 'start' })).ok, true);
    await Promise.all([guestRetain, rivalRetain]);

    // A rejected non-claim action is reported as an invalid action, not as a lost franchise.
    const staleBid = await emitAck(guest, 'room:act', { a: 'bid', amt: 5 });
    assert.equal(staleBid.error.code, 'invalid_action');

    // Other participants see a change before the (slow) database write completes.
    backend.delayWrites(1500);
    const startedAt = Date.now();
    const hostSees = waitForRoomState(host, state => state.phase === 'retain' && state.ready[1] === 1);
    const ack = emitAck(guest, 'room:act', { a: 'ready', v: 1 });
    await hostSees;
    const seenAfter = Date.now() - startedAt;
    assert.ok(seenAfter < 1000, `participants waited ${seenAfter}ms for a database write`);
    assert.equal((await ack).ok, true);
    assert.ok(Date.now() - startedAt >= 1400, 'the acknowledgement still follows the save');
    assert.equal(backend.rooms[0].state.engine.ready[1], 1);
    backend.delayWrites(0);

    // The code still resolves while nobody is connected (e.g. right after a backend restart).
    for (const client of [guest, rival, host]) client.disconnect();
    await waitForCondition(() => backend.rooms[0].presence.players.every(player => player.online === false));
    const directory = await (await fetch(`${backend.url}/api/rooms`)).json();
    assert.equal(directory.rooms.some(room => room.room_code === 'p7q8'), false);
    assert.equal((await fetch(`${backend.url}/api/rooms/p7q8`)).status, 200);
  } catch (error) {
    error.message += `\nBackend output:\n${backend.output()}`;
    throw error;
  } finally {
    await backend.stop();
  }
});

test('a refreshing host keeps host control within the default reconnect window', async () => {
  const backend = await startTestBackend({ HOST_RECONNECT_GRACE_MS: '' });
  try {
    const hostToken = randomBytes(32).toString('hex');
    const host = await backend.socket();
    assert.equal((await emitAck(host, 'room:join', {
      kind: 'ipl', code: 'h4r5', asHost: true, playerId: 'host-h', hostToken, name: 'Host'
    })).ok, true);
    assert.equal((await emitAck(host, 'room:auction:create', { cfg: { mode: 'real', maxH: 4 } })).ok, true);
    const guest = await backend.socket();
    assert.equal((await emitAck(guest, 'room:join', {
      kind: 'ipl', code: 'h4r5', playerId: 'guest-h', rejoinToken: randomBytes(32).toString('hex'), name: 'Anu'
    })).ok, true);
    assert.equal((await emitAck(host, 'room:act', { a: 'claim', t: 0, n: 'Host' })).ok, true);
    assert.equal((await emitAck(guest, 'room:act', { a: 'claim', t: 1, n: 'Anu' })).ok, true);
    const hostIdBefore = backend.rooms[0].host_id;
    const roleChanges = [];
    guest.on('room:host:role', change => roleChanges.push(change));

    host.disconnect(); // e.g. the host refreshes and spends a few seconds on the name prompt
    await new Promise(resolveDelay => setTimeout(resolveDelay, 7000));
    assert.equal(roleChanges.length, 0, 'host control must not move to a participant during a refresh');
    assert.equal(backend.rooms[0].host_id, hostIdBefore);

    const returned = await backend.socket();
    const rejoin = await emitAck(returned, 'room:join', {
      kind: 'ipl', code: 'h4r5', asHost: true, playerId: 'host-h', hostToken, name: 'Host'
    });
    assert.equal(rejoin.ok, true);
    assert.equal(rejoin.role, 'host');
    assert.equal((await emitAck(returned, 'room:act', { a: 'start' })).ok, true);
  } catch (error) {
    error.message += `\nBackend output:\n${backend.output()}`;
    throw error;
  } finally {
    await backend.stop();
  }
});
