/* Cricket Verse compatibility adapter: Socket.IO transport for the existing CVNet API. */
(() => {
  if (!window.io) throw new Error('Socket.IO client did not load');
  const SERVER_URL = window.CV_SOCKET_URL || 'http://localhost:3001';
  const PLAYER_ID_KEY = 'cvSocketPlayerId';
  const PLAYER_ID_MIGRATED_KEY = 'cvSocketPlayerIdMigrated';
  const createPlayerId = () => 'cv_' + (crypto.randomUUID ? crypto.randomUUID() : Math.random().toString(36).slice(2) + Date.now().toString(36));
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
        socket.emit('room:join', this.joinInput, result => {
          if (result?.ok) {
            if (result.playerId) {
              this.playerId = result.playerId;
              this.joinInput.playerId = result.playerId;
            }
            resolve(result);
          }
          else reject(Object.assign(new Error(result?.error?.message || 'Could not rejoin room'), { code: result?.error?.code || 'failed' }));
        });
      });
    }
    _fire(event, payload) { (this.handlers.get(event) || []).forEach(fn => { try { fn(payload); } catch (e) { console.error(e); } }); }
    emit(event, data) {
      const names = { state: 'room:state', act: 'room:act', chat: 'room:chat', kick: 'room:kick', 'auction:create': 'room:auction:create' };
      const target = names[event];
      if (!target) return Promise.reject(new Error('Unsupported room event: ' + event));
      return new Promise((resolve, reject) => {
        socket.emit(target, data, result => result?.ok ? resolve(result) : reject(Object.assign(new Error(result?.error?.message || 'Room event failed'), { code: result?.error?.code || 'failed' })));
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
    acceptRooms: acceptRoomSnapshot,
    hostCh: () => activeChannel,
    join: async (roomName, asHost, createIfMissing = true) => {
      await identityReady;
      const match = /^(ipl|trn)-([a-z0-9]{4})$/i.exec(String(roomName || ''));
      if (!match) throw Object.assign(new Error('Invalid room name'), { code: 'bad_request' });
      const kind = match[1].toLowerCase(), code = match[2].toLowerCase();
      if (!socket.connected) await new Promise((resolve, reject) => {
        const timer = setTimeout(() => { socket.off('connect', ready); reject(Object.assign(new Error('Connection timed out'), { code: 'timeout' })); }, 12000);
        const ready = () => { clearTimeout(timer); resolve(); };
        socket.once('connect', ready);
        if (socket.connected) ready();
      });
      const joinInput = {
        kind, code, asHost: !!asHost, createIfMissing, playerId, hostToken, name: localStorage.getItem('ipl27name') || 'Player'
      };
      const result = await new Promise((resolve, reject) => socket.emit('room:join', joinInput,
        r => r?.ok ? resolve(r) : reject(Object.assign(new Error(r?.error?.message || 'Could not join room'), { code: r?.error?.code || 'failed' }))));
      if (result.playerId) joinInput.playerId = result.playerId;
      const channel = new CVSocketChannel(code, kind, result.role, result.hostPlayerId, joinInput, result.state);
      channel._peers(result.peers || []);
      activeChannel = channel;
      return channel;
    },
    presence: async value => activeChannel ? activeChannel.presence(value || {}) : Promise.resolve(),
    onPeers: () => {},
    probe: async code => {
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
