// Private-room passwords for Cricket Verse (ESM version matching backend/package.json).
// Wired in backend/server.js right after `const io = new Server(...)`.
import crypto from 'node:crypto';

const TTL = 12 * 60 * 60 * 1000; // forget a password 12 hours after the last join
const rooms = new Map();         // "ipl-ab12" -> { salt, hash, owner, seen }
const tries = new Map();         // "address|room" -> { n, until }

const digest = (value, salt) => crypto.scryptSync(String(value), salt, 32);

const clientIp = socket => {
  const forwarded = socket.handshake.headers?.['x-forwarded-for'];
  if (typeof forwarded === 'string' && forwarded.trim()) {
    return forwarded.split(',')[0].trim();
  }
  return socket.handshake.address || 'unknown';
};

export default function attachRoomPassword(io) {
  io.on('connection', socket => {
    socket.use((packet, next) => {
      const [event, data] = packet;
      if (event !== 'room:join' || !data || typeof data !== 'object') return next();
      const ack = packet[packet.length - 1];
      if (typeof ack !== 'function') return next();

      const key = `${data.kind}-${data.code}`.toLowerCase();
      const given = String(data.password || data.setPassword || '').slice(0, 20);
      const wanted = String(data.setPassword || '').slice(0, 20);
      delete data.password;
      delete data.setPassword;

      let room = rooms.get(key);
      if (room && Date.now() - room.seen > TTL) {
        rooms.delete(key);
        room = null;
      }

      if (room) {
        const isOwner = data.asHost && typeof data.hostToken === 'string' && data.hostToken.length > 0 &&
          crypto.timingSafeEqual(digest(data.hostToken, room.salt), room.owner);
        if (!isOwner) {
          const who = `${clientIp(socket)}|${key}`;
          let t = tries.get(who);
          if (!t || Date.now() > t.until) t = { n: 0, until: Date.now() + 60000 };
          const fail = code => ack({ ok: false, error: { code, message: 'Room password needed' } });
          if (!given) return fail('password_required');
          if (t.n >= 8) return fail('password_locked');
          if (!crypto.timingSafeEqual(digest(given, room.salt), room.hash)) {
            t.n += 1;
            tries.set(who, t);
            return fail('password_wrong');
          }
          tries.delete(who);
        }
      }

      packet[packet.length - 1] = result => {
        if (result && result.ok) {
          if (room) {
            room.seen = Date.now();
          } else if (wanted && data.asHost && data.createIfMissing && typeof data.hostToken === 'string' && data.hostToken.length > 0) {
            const salt = crypto.randomBytes(16);
            rooms.set(key, {
              salt,
              hash: digest(wanted, salt),
              owner: digest(data.hostToken, salt),
              seen: Date.now()
            });
          }
          if (rooms.has(key)) result = { ...result, passwordSet: true };
        }
        ack(result);
      };
      next();
    });
  });
}
