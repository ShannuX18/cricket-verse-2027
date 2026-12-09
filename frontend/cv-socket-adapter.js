/* Cricket Verse compatibility adapter: Socket.IO transport for the existing CVNet API. */
(() => {
  if (!window.io) throw new Error('Socket.IO client did not load');
  const SERVER_URL = window.CV_SOCKET_URL || 'http://localhost:3001';
  const PLAYER_ID_KEY = 'cvSocketPlayerId';
  const PLAYER_ID_MIGRATED_KEY = 'cvSocketPlayerIdMigrated';
  const RECOVERY_KEY = 'cvRoomRecoveryCredentials';
  const createPlayerId = () => 'cv_' + (crypto.randomUUID ? crypto.randomUUID() : Math.random().toString(36).slice(2) + Date.now().toString(36));
  const createRejoinToken = () => {
    const bytes = new Uint8Array(32);
    crypto.getRandomValues(bytes);
    return Array.from(bytes, value => value.toString(16).padStart(2, '0')).join('');
  };
  const roomKeyFor = (kind, code) => `${kind}-${code}`;
  const tokenStorageKey = roomKey => `cvSocketRejoin:${roomKey}`;
  const validToken = token => typeof token === 'string' && /^[a-f0-9]{64}$/.test(token);
  const recoveryOptions = new Map();
  let recoverySequence = 0;
  const readRecoveryCredentials = () => {
    try {
      const entries = JSON.parse(localStorage.getItem(RECOVERY_KEY) || '[]');
      return Array.isArray(entries) ? entries.filter(entry => entry
        && typeof entry.roomKey === 'string'
        && typeof entry.playerId === 'string'
        && validToken(entry.rejoinToken)) : [];
    } catch (error) {
      console.error('Could not read saved room recovery credentials', error);
      return [];
    }
  };
  const saveRecoveryCredential = (roomKey, id, token) => {
    if (!validToken(token)) return false;
    try {
      const entries = readRecoveryCredentials().filter(entry =>
        entry.roomKey !== roomKey || entry.playerId !== id);
      entries.push({ roomKey, playerId: id, rejoinToken: token });
      localStorage.setItem(RECOVERY_KEY, JSON.stringify(entries.slice(-30)));
      return true;
    } catch (error) {
      console.error('Could not save room recovery credential', error);
      return false;
    }
  };
  const removeRecoveryCredential = (roomKey, id) => {
    try {
      const entries = readRecoveryCredentials().filter(entry =>
        entry.roomKey !== roomKey || entry.playerId !== id);
      localStorage.setItem(RECOVERY_KEY, JSON.stringify(entries));
    } catch (error) {
      console.error('Could not remove room recovery credential', error);
    }
  };
  const ensureSocketConnected = () => socket.connected ? Promise.resolve() : new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      socket.off('connect', ready);
      reject(Object.assign(new Error('Connection timed out'), { code: 'timeout' }));
    }, 12000);
    const ready = () => { clearTimeout(timer); resolve(); };
    socket.once('connect', ready);
    if (socket.connected) ready();
  });
  let playerId = sessionStorage.getItem(PLAYER_ID_KEY);
  const hasTabPlayerId = !!playerId;
  if (!playerId) {
    playerId = createPlayerId();
    sessionStorage.setItem(PLAYER_ID_KEY, playerId);
  }
  const identityReady = (async () => {
    if (hasTabPlayerId) return;
    const legacyPlayerId = localStorage.getItem(PLAYER_ID_KEY);
    if (!legacyPlayerId) return;
    const claimLegacyId = () => {
      if (localStorage.getItem(PLAYER_ID_MIGRATED_KEY) === '1') return;
      playerId = legacyPlayerId;
      sessionStorage.setItem(PLAYER_ID_KEY, playerId);
      localStorage.setItem(PLAYER_ID_MIGRATED_KEY, '1');
    };
    if (typeof navigator !== 'undefined' && navigator.locks?.request) {
      await navigator.locks.request('cv-player-id-migration', claimLegacyId);
    } else {
      claimLegacyId();
    }
  })();
  let hostToken = localStorage.getItem('cvSocketHostToken');
  if (!/^[a-f0-9]{64}$/.test(hostToken || '')) {
    const bytes = new Uint8Array(32);
    crypto.getRandomValues(bytes);
    hostToken = Array.from(bytes, value => value.toString(16).padStart(2, '0')).join('');
    localStorage.setItem('cvSocketHostToken', hostToken);
  }
  const socket = window.io(SERVER_URL, { transports: ['websocket', 'polling'], reconnection: true, reconnectionAttempts: Infinity });
  const connectionHandlers = new Set();
  const roomDirectoryHandlers = new Set();
  const franchiseAvailabilityHandlers = new Set();
  const legacyRecoveryHandlers = new Set();
  const legacyRecoveryWaiters = new Map();
  const earlyLegacyRecoveryResults = new Map();
  const earlyLegacyCredentialOffers = new Map();
  const pendingLegacyCredentials = new Map();
  let latestRoomSnapshot = null;
  let activeChannel = null;
  const notifyConnection = error => connectionHandlers.forEach(fn => { try { fn(error || null); } catch (_) {} });
  const acceptRoomSnapshot = (rooms, revision) => {
    const epoch = Number(revision?.epoch), sequence = Number(revision?.sequence);
    if (!Number.isSafeInteger(epoch) || !Number.isSafeInteger(sequence)) return false;
    if (latestRoomSnapshot && (epoch < latestRoomSnapshot.revision.epoch
      || (epoch === latestRoomSnapshot.revision.epoch && sequence <= latestRoomSnapshot.revision.sequence))) return false;
    latestRoomSnapshot = {
      rooms: Array.isArray(rooms) ? rooms.slice() : [],
      revision: { epoch, sequence }
    };
    roomDirectoryHandlers.forEach(fn => {
      try { fn(latestRoomSnapshot.rooms, latestRoomSnapshot.revision); } catch (error) { console.error(error); }
    });
    return true;
  };
  socket.on('connect', async () => {
    const channel = activeChannel;
    if (!channel || channel.closed) {
      notifyConnection();
      return;
    }
    channel.joined = false;
    notifyConnection();
    try {
      const result = await channel.rejoin();
      if (result.hostPlayerId) channel.hostPlayerId = result.hostPlayerId;
      channel.joined = true;
      notifyConnection();
    } catch (error) {
      channel.joined = false;
      console.error('Socket.IO room rejoin failed', error);
      notifyConnection(error);
    }
  });
  socket.on('disconnect', () => {
    if (activeChannel) activeChannel.joined = false;
    notifyConnection();
  });
  socket.on('connect_error', () => notifyConnection());
  socket.on('rooms:update', update => {
    acceptRoomSnapshot(update?.rooms, update?.revision);
  });
  socket.on('room:franchise:update', update => {
    franchiseAvailabilityHandlers.forEach(fn => {
      try { fn(update?.availableCandidates || []); } catch (error) { console.error(error); }
    });
  });
  socket.on('room:legacy:approval:request', request => {
    legacyRecoveryHandlers.forEach(fn => {
      try { fn(request); } catch (error) { console.error('Legacy recovery approval handler failed', error); }
    });
  });
  socket.on('room:legacy:result', result => {
    const waiter = legacyRecoveryWaiters.get(result?.requestId);
    if (waiter) {
      clearTimeout(waiter.timer);
      legacyRecoveryWaiters.delete(result.requestId);
      if (!result.ok) {
        const credential = pendingLegacyCredentials.get(result.requestId);
        if (credential) {
          removeRecoveryCredential(credential.roomKey, credential.playerId);
          sessionStorage.removeItem(tokenStorageKey(credential.roomKey));
          pendingLegacyCredentials.delete(result.requestId);
        }
      }
      if (result.ok) waiter.resolve(result);
      else waiter.reject(Object.assign(new Error(result.error?.message || 'Host approval failed'), {
        code: result.error?.code || 'request_failed'
      }));
      return;
    }
    if (typeof result?.requestId === 'string') {
      earlyLegacyRecoveryResults.set(result.requestId, result);
      if (earlyLegacyRecoveryResults.size > 10) {
        earlyLegacyRecoveryResults.delete(earlyLegacyRecoveryResults.keys().next().value);
      }
    }
  });
  const acceptLegacyCredentialOffer = (offer, ack, waiter) => {
    if (!validToken(offer?.rejoinToken) || !waiter) {
      ack?.({ ok: false });
      return;
    }
    try {
      if (!saveRecoveryCredential(waiter.roomKey, waiter.playerId, offer.rejoinToken)) {
        ack?.({ ok: false });
        return;
      }
      sessionStorage.setItem(PLAYER_ID_KEY, waiter.playerId);
      sessionStorage.setItem(tokenStorageKey(waiter.roomKey), offer.rejoinToken);
      pendingLegacyCredentials.set(offer.requestId, {
        roomKey: waiter.roomKey, playerId: waiter.playerId, rejoinToken: offer.rejoinToken
      });
      ack?.({ ok: true });
    } catch (error) {
      removeRecoveryCredential(waiter.roomKey, waiter.playerId);
      console.error('Could not persist approved legacy recovery credential', error);
      ack?.({ ok: false });
    }
  };
  socket.on('room:legacy:credential:offer', (offer, ack) => {
    const waiter = legacyRecoveryWaiters.get(offer?.requestId);
    if (waiter) {
      acceptLegacyCredentialOffer(offer, ack, waiter);
      return;
    }
    if (typeof offer?.requestId === 'string') {
      earlyLegacyCredentialOffers.set(offer.requestId, { offer, ack });
      if (earlyLegacyCredentialOffers.size > 10) {
        const oldest = earlyLegacyCredentialOffers.keys().next().value;
        earlyLegacyCredentialOffers.get(oldest)?.ack?.({ ok: false });
        earlyLegacyCredentialOffers.delete(oldest);
      }
    } else ack?.({ ok: false });
  });

  class CVSocketChannel {
    constructor(code, kind, role, hostPlayerId, joinInput, recovered) {
      this.code = code;
      this.kind = kind;
      this.role = role;
      this.playerId = joinInput.playerId;
      this.hostPlayerId = hostPlayerId;
      this.joinInput = joinInput;
      this.recovered = recovered ? { peer: recovered.hpk || hostPlayerId || null, data: recovered, restored: true } : null;
      this.joined = true;
      this.handlers = new Map();
      this.peerHandlers = new Set();
      this.roster = [];
      this.historyLog = [];
      this.kicked = new Set();
      this.pres = {};
      this.closed = false;
      this._state = p => this._fire('state', p);
      this._act = p => this._fire('act', p);
      this._chat = p => this._fire('chat', p);
      this._kick = p => this._fire('kick', p);
      this._closed = p => this._fire('closed', p);
      this._hostChanged = p => {
        if (p?.hostPlayerId) this.hostPlayerId = p.hostPlayerId;
        this._fire('host:changed', p);
      };
      this._hostRole = p => {
        if (!p || !['host', 'guest'].includes(p.role)) return;
        this.role = p.role;
        if (p.hostPlayerId) this.hostPlayerId = p.hostPlayerId;
        if (p.role === 'host' && validToken(p.hostToken)) {
          this.joinInput.asHost = true;
          this.joinInput.hostToken = p.hostToken;
          delete this.joinInput.rejoinToken;
          saveRecoveryCredential(roomKeyFor(this.kind, this.code), this.playerId, p.hostToken);
        } else if (p.role === 'guest' && validToken(p.rejoinToken)) {
          this.joinInput.asHost = false;
          this.joinInput.rejoinToken = p.rejoinToken;
          sessionStorage.setItem(tokenStorageKey(roomKeyFor(this.kind, this.code)), p.rejoinToken);
          saveRecoveryCredential(roomKeyFor(this.kind, this.code), this.playerId, p.rejoinToken);
        }
        this._fire('host:role', p);
      };
      this._peers = list => {
        const next = Array.isArray(list) ? list : [];
        const before = new Map(this.roster.map(p => [p.peer, p]));
        const after = new Map(next.map(p => [p.peer, p]));
        const joined = next.filter(p => !before.has(p.peer));
        const left = this.roster.filter(p => !after.has(p.peer));
        const changed = next.filter(p => before.has(p.peer)
          && before.get(p.peer).presence?.online !== p.presence?.online);
        const now = Date.now();
        joined.forEach(p => this.historyLog.push({ type: 'join', id: p.peer, t: now }));
        left.forEach(p => this.historyLog.push({ type: this.kicked.delete(p.peer) ? 'kick' : 'leave', id: p.peer, t: now }));
        this.historyLog = this.historyLog.slice(-100);
        this.roster = next;
        if (joined.length || left.length || changed.length) this.peerHandlers.forEach(fn => {
          try {
            fn({
              joined, left, changed,
              connected: changed.filter(p => p.presence?.online === true),
              disconnected: changed.filter(p => p.presence?.online === false)
            });
          } catch (_) {}
        });
      };
      socket.on('room:state', this._state);
      socket.on('room:act', this._act);
      socket.on('room:chat', this._chat);
      socket.on('room:kick', this._kick);
      socket.on('room:closed', this._closed);
      socket.on('room:peers', this._peers);
      socket.on('room:host:changed', this._hostChanged);
      socket.on('room:host:role', this._hostRole);
    }
    on(event, fn) {
      const set = this.handlers.get(event) || new Set();
      set.add(fn); this.handlers.set(event, set);
      if (event === 'state' && this.recovered) {
        const recovered = this.recovered;
        this.recovered = null;
        Promise.resolve().then(() => { if (!this.closed) fn(recovered); });
      }
      return this;
    }
    rejoin() {
      return new Promise((resolve, reject) => {
        const finish = result => {
          if (result?.ok) {
            if (result.playerId) {
              this.playerId = result.playerId;
              this.joinInput.playerId = result.playerId;
            }
            if (result.hostPlayerId) this.hostPlayerId = result.hostPlayerId;
            if (result.role && result.role !== this.role) {
              this._hostRole({
                role: result.role, hostPlayerId: result.hostPlayerId,
                hostToken: result.role === 'host' ? this.joinInput.hostToken : null,
                rejoinToken: result.role === 'guest' ? this.joinInput.rejoinToken : null
              });
            }
            resolve(result);
            return;
          }
          const roomKey = roomKeyFor(this.kind, this.code);
          const recovery = readRecoveryCredentials().find(entry =>
            entry.roomKey === roomKey && entry.playerId === this.playerId);
          if (result?.error?.code === 'host_conflict' && this.joinInput.asHost
            && recovery && validToken(recovery.rejoinToken)) {
            this.joinInput.asHost = false;
            this.joinInput.rejoinToken = recovery.rejoinToken;
            socket.emit('room:join', this.joinInput, finish);
            return;
          }
          reject(Object.assign(new Error(result?.error?.message || 'Could not rejoin room'), {
            code: result?.error?.code || 'failed'
          }));
        };
        socket.emit('room:join', this.joinInput, finish);
      });
    }
    _fire(event, payload) { (this.handlers.get(event) || []).forEach(fn => { try { fn(payload); } catch (e) { console.error(e); } }); }
    emit(event, data) {
      const names = { state: 'room:state', act: 'room:act', chat: 'room:chat', kick: 'room:kick', 'auction:create': 'room:auction:create' };
      const target = names[event];
      if (!target) return Promise.reject(new Error('Unsupported room event: ' + event));
      return new Promise((resolve, reject) => {
        socket.timeout(15000).emit(target, data, (timeoutError, result) => {
          if (timeoutError) {
            reject(Object.assign(new Error('Socket.IO acknowledgement timed out'), { code: 'timeout' }));
            return;
          }
          if (result?.ok) resolve(result);
          else reject(Object.assign(new Error(result?.error?.message || 'Room event failed'), {
            code: result?.error?.code || 'failed'
          }));
        });
      });
    }
    peers() { return this.roster.slice(); }
    names() { const o = {}; this.roster.forEach(p => { o[p.peer] = p.name; }); return o; }
    history() { return this.historyLog.slice(); }
    kick(peer) {
      this.kicked.add(peer);
      return this.emit('kick', { peer }).catch(error => {
        this.kicked.delete(peer);
        console.error('Socket.IO player kick failed', error);
        return null;
      });
    }
    onPeers(fn) { this.peerHandlers.add(fn); return this; }
    presence(value) {
      this.pres = { ...this.pres, ...(value || {}) };
      return new Promise((resolve, reject) => socket.emit('room:presence', value || {}, r => r?.ok ? resolve(r) : reject(new Error(r?.error?.message || 'Presence update failed'))));
    }
    leave() {
      if (this.closed) return Promise.resolve();
      this.closed = true;
      if (activeChannel === this) activeChannel = null;
      socket.off('room:state', this._state); socket.off('room:act', this._act);
      socket.off('room:chat', this._chat); socket.off('room:kick', this._kick);
      socket.off('room:closed', this._closed); socket.off('room:peers', this._peers);
      socket.off('room:host:changed', this._hostChanged);
      socket.off('room:host:role', this._hostRole);
      this.handlers.clear(); this.peerHandlers.clear();
      return new Promise(resolve => socket.emit('room:leave', {}, () => resolve()));
    }
  }

  window.CVNet = {
    get me() { return activeChannel?.playerId || playerId; },
    connected: () => socket.connected && (!activeChannel || activeChannel.joined),
    onConnection: fn => { connectionHandlers.add(fn); return () => connectionHandlers.delete(fn); },
    onRooms: fn => {
      roomDirectoryHandlers.add(fn);
      if (latestRoomSnapshot) {
        const snapshot = latestRoomSnapshot;
        Promise.resolve().then(() => {
          if (roomDirectoryHandlers.has(fn)) fn(snapshot.rooms, snapshot.revision);
        });
      }
      return () => roomDirectoryHandlers.delete(fn);
    },
    onFranchiseAvailability: fn => {
      franchiseAvailabilityHandlers.add(fn);
      return () => franchiseAvailabilityHandlers.delete(fn);
    },
    acceptRooms: acceptRoomSnapshot,
    hostCh: () => activeChannel,
    onLegacyRecoveryRequest: fn => {
      legacyRecoveryHandlers.add(fn);
      return () => legacyRecoveryHandlers.delete(fn);
    },
    respondLegacyRecovery: (requestId, approved) => new Promise((resolve, reject) => {
      socket.emit('room:legacy:decision', { requestId, approved: approved === true }, response =>
        response?.ok ? resolve(response) : reject(Object.assign(
          new Error(response?.error?.message || 'Could not respond to recovery request'),
          { code: response?.error?.code || 'request_failed' }
        )));
    }),
    recover: async (roomName, manualToken) => {
      await identityReady;
      const match = /^(ipl|trn)-([a-z0-9]{4})$/i.exec(String(roomName || ''));
      if (!match) throw Object.assign(new Error('Invalid room name'), { code: 'bad_request' });
      const kind = match[1].toLowerCase(), code = match[2].toLowerCase();
      const roomKey = roomKeyFor(kind, code);
      const saved = readRecoveryCredentials().filter(entry => entry.roomKey === roomKey).slice(-9);
      const credentials = saved.map(entry => ({ rejoinToken: entry.rejoinToken }));
      if (validToken(manualToken)) credentials.push({ rejoinToken: manualToken });
      await ensureSocketConnected();
      const result = await new Promise((resolve, reject) => socket.emit('room:recover', {
        kind, code, credentials
      }, response => response?.ok ? resolve(response) : reject(Object.assign(
        new Error(response?.error?.message || 'Could not verify recovery credentials'),
        { code: response?.error?.code || 'failed' }
      ))));
      const verified = result.candidates.map(candidate => {
        const entry = candidate.credentialIndex < saved.length
          ? saved[candidate.credentialIndex]
          : validToken(manualToken) ? { playerId: candidate.playerId, rejoinToken: manualToken } : null;
        if (!entry) return null;
        if (candidate.credentialIndex >= saved.length) {
          saveRecoveryCredential(roomKey, candidate.playerId, entry.rejoinToken);
        }
        const recoveryKey = `${roomKey}:${++recoverySequence}`;
        recoveryOptions.set(recoveryKey, { ...candidate, rejoinToken: entry.rejoinToken });
        return { ...candidate, recoveryKey };
      }).filter(Boolean);
      const available = (result.availableCandidates || []).map(candidate => {
        const recoveryKey = `${roomKey}:${++recoverySequence}`;
        recoveryOptions.set(recoveryKey, { playerId: candidate.playerId, recoveryPlayerId: candidate.playerId });
        return { ...candidate, recoveryKey };
      }).filter(candidate => !verified.some(saved => saved.playerId === candidate.playerId));
      return [...verified, ...available];
    },
    requestLegacyRecovery: async (roomName, id) => {
      await identityReady;
      const match = /^(ipl|trn)-([a-z0-9]{4})$/i.exec(String(roomName || ''));
      if (!match || typeof id !== 'string' || !id) {
        throw Object.assign(new Error('Invalid room or saved player identity'), { code: 'bad_request' });
      }
      const kind = match[1].toLowerCase(), code = match[2].toLowerCase();
      await ensureSocketConnected();
      const response = await new Promise((resolve, reject) => socket.emit('room:legacy:request', {
        kind, code, playerId: id
      }, result => result?.ok ? resolve(result) : reject(Object.assign(
        new Error(result?.error?.message || 'Could not request host approval'),
        { code: result?.error?.code || 'request_failed' }
      ))));
      const result = await new Promise((resolve, reject) => {
        const timer = setTimeout(() => {
          legacyRecoveryWaiters.delete(response.requestId);
          reject(Object.assign(new Error('The host approval request timed out'), { code: 'request_expired' }));
        }, 125000);
        const waiter = { resolve, reject, timer, roomKey: roomKeyFor(kind, code), playerId: id };
        legacyRecoveryWaiters.set(response.requestId, waiter);
        const earlyOffer = earlyLegacyCredentialOffers.get(response.requestId);
        if (earlyOffer) {
          earlyLegacyCredentialOffers.delete(response.requestId);
          acceptLegacyCredentialOffer(earlyOffer.offer, earlyOffer.ack, waiter);
        }
        const earlyResult = earlyLegacyRecoveryResults.get(response.requestId);
        if (earlyResult) {
          earlyLegacyRecoveryResults.delete(response.requestId);
          clearTimeout(timer);
          legacyRecoveryWaiters.delete(response.requestId);
          if (earlyResult.ok) resolve(earlyResult);
          else reject(Object.assign(new Error(earlyResult.error?.message || 'Host approval failed'), {
            code: earlyResult.error?.code || 'request_failed'
          }));
        }
      });
      if (!result.ok) {
        const pending = pendingLegacyCredentials.get(response.requestId);
        if (pending) {
          removeRecoveryCredential(pending.roomKey, pending.playerId);
          sessionStorage.removeItem(tokenStorageKey(pending.roomKey));
          pendingLegacyCredentials.delete(response.requestId);
        }
        throw Object.assign(new Error(result.error?.message || 'Host approval did not return a valid recovery credential'), {
          code: result.error?.code || 'invalid_credential'
        });
      }
      const roomKey = roomKeyFor(kind, code);
      const issued = pendingLegacyCredentials.get(response.requestId);
      if (!issued || !validToken(issued.rejoinToken)) {
        throw Object.assign(new Error('The approved recovery credential was not saved'), { code: 'credential_storage_failed' });
      }
      pendingLegacyCredentials.delete(response.requestId);
      const recoveryKey = `${roomKey}:${++recoverySequence}`;
      recoveryOptions.set(recoveryKey, { playerId: id, rejoinToken: issued.rejoinToken });
      return { playerId: id, recoveryKey };
    },
    copyRecovery: async roomName => {
      const match = /^(ipl|trn)-([a-z0-9]{4})$/i.exec(String(roomName || ''));
      if (!match) throw Object.assign(new Error('Invalid room name'), { code: 'bad_request' });
      const roomKey = roomKeyFor(match[1].toLowerCase(), match[2].toLowerCase());
      const entry = readRecoveryCredentials().find(candidate =>
        candidate.roomKey === roomKey && candidate.playerId === (activeChannel?.playerId || playerId));
      if (!entry) throw Object.assign(new Error('No recovery credential is saved for this player'), { code: 'not_found' });
      if (typeof navigator === 'undefined' || !navigator.clipboard?.writeText) {
        throw Object.assign(new Error('Clipboard access is unavailable'), { code: 'clipboard_unavailable' });
      }
      await navigator.clipboard.writeText(entry.rejoinToken);
    },
    join: async (roomName, asHost, createIfMissing = true, options = {}) => {
      await identityReady;
      const match = /^(ipl|trn)-([a-z0-9]{4})$/i.exec(String(roomName || ''));
      if (!match) throw Object.assign(new Error('Invalid room name'), { code: 'bad_request' });
      const kind = match[1].toLowerCase(), code = match[2].toLowerCase();
      const roomKey = roomKeyFor(kind, code);
      const recovered = options.recoveryKey ? recoveryOptions.get(options.recoveryKey) : null;
      if (options.recoveryKey && !recovered) {
        throw Object.assign(new Error('Recovery option expired; verify your saved credential again'), { code: 'recovery_expired' });
      }
      if (recovered) {
        playerId = recovered.playerId;
        sessionStorage.setItem(PLAYER_ID_KEY, playerId);
      } else if (options.newPlayer) {
        playerId = createPlayerId();
        sessionStorage.setItem(PLAYER_ID_KEY, playerId);
      }
      const savedToken = sessionStorage.getItem(tokenStorageKey(roomKey));
      const rejoinToken = asHost ? null : recovered?.rejoinToken
        || (!options.newPlayer && validToken(savedToken) ? savedToken : createRejoinToken());
      if (!asHost) sessionStorage.setItem(tokenStorageKey(roomKey), rejoinToken);
      const savedHostCredential = asHost && readRecoveryCredentials().find(entry =>
        entry.roomKey === roomKey && entry.playerId === playerId);
      const activeHostToken = asHost && validToken(savedHostCredential?.rejoinToken)
        ? savedHostCredential.rejoinToken : hostToken;
      const joinInput = {
        kind, code, asHost: !!asHost, createIfMissing, playerId, hostToken: activeHostToken,
        ...(rejoinToken ? { rejoinToken } : {}),
        ...(recovered?.recoveryPlayerId ? { recoveryPlayerId: recovered.recoveryPlayerId } : {}),
        name: localStorage.getItem('ipl27name') || 'Player'
      };
      await ensureSocketConnected();
      const result = await new Promise((resolve, reject) => socket.emit('room:join', joinInput,
        r => r?.ok ? resolve(r) : reject(Object.assign(new Error(r?.error?.message || 'Could not join room'), { code: r?.error?.code || 'failed' }))));
      if (result.playerId) {
        playerId = result.playerId;
        joinInput.playerId = result.playerId;
        if (!asHost) sessionStorage.setItem(PLAYER_ID_KEY, result.playerId);
      }
      if (!asHost) {
        const issuedToken = validToken(result.rejoinToken) ? result.rejoinToken : rejoinToken;
        if (result.role === 'host') {
          joinInput.asHost = true;
          joinInput.hostToken = issuedToken;
          delete joinInput.rejoinToken;
          saveRecoveryCredential(roomKey, result.playerId || playerId, issuedToken);
        } else {
          joinInput.rejoinToken = issuedToken;
          sessionStorage.setItem(tokenStorageKey(roomKey), issuedToken);
          saveRecoveryCredential(roomKey, result.playerId || playerId, issuedToken);
        }
      } else {
        saveRecoveryCredential(roomKey, result.playerId || playerId, activeHostToken);
      }
      if (options.recoveryKey) recoveryOptions.delete(options.recoveryKey);
      const channel = new CVSocketChannel(code, kind, result.role, result.hostPlayerId, joinInput, result.state);
      channel._peers(result.peers || []);
      activeChannel = channel;
      return channel;
    },
    presence: async value => activeChannel ? activeChannel.presence(value || {}) : Promise.resolve(),
    onPeers: () => {},
    probe: async code => {
      const roomCode = String(code || '').toLowerCase().trim();
      try {
        const direct = await fetch(SERVER_URL + '/api/rooms/' + encodeURIComponent(roomCode), { cache: 'no-store' });
        if (direct.ok) {
          const room = await direct.json();
          return room?.room_kind === 'ipl' || room?.room_kind === 'trn' ? room.room_kind : null;
        }
        // The lookup endpoint answers a missing room with JSON; any other 404 means an older
        // backend without the endpoint, so fall back to the public room directory.
        if ((direct.status === 404 || direct.status === 400)
          && (direct.headers.get('content-type') || '').includes('application/json')) return null;
      } catch (_) { /* fall back to the public room directory below */ }
      const response = await fetch(SERVER_URL + '/api/rooms', { cache: 'no-store' });
      if (!response.ok) throw new Error('Room lookup failed');
      const result = await response.json();
      const room = (result.rooms || []).find(x => x.room_code === String(code || '').toLowerCase());
      return room ? room.room_kind : null;
    },
    iceReady: Promise.resolve(),
    ice: () => []
  };
  // Socket.IO rooms are listed by the backend API.
  window.CVSocketClient = socket;
})();
