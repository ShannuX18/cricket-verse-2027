import test from 'node:test';
import assert from 'node:assert/strict';
import {
  actAuction,
  auctionStats,
  clientAuctionState,
  createAuction,
  persistableAuction,
  restoreAuction,
  tickAuction
} from './auction-engine.js';
import { readFileSync } from 'node:fs';

const data = JSON.parse(readFileSync(new URL('./auction-data.json', import.meta.url), 'utf8'));
const players = data.players;
const config = { mode: 'real', timer: 3, gap: 1, trade: 0, aiN: 0, maxH: 2, n: 282 };

test('authoritative bid validation, sold result, purse, and timer restoration', () => {
  const start = 1_000_000;
  const context = createAuction('a1b2', config, 'host-id', 'Host', start);
  assert.equal(actAuction(context, { a: 'claim', t: 0, n: 'Host' }, 'host-id', start), true);
  assert.equal(actAuction(context, { a: 'claim', t: 1, n: 'Guest' }, 'guest-id', start), true);
  assert.equal(actAuction(context, { a: 'start' }, 'host-id', start), true);

  const playerIndex = context.state.order[context.state.i];
  const firstBid = players[playerIndex].b;
  assert.equal(actAuction(context, { a: 'bid', amt: firstBid }, 'guest-id', start + 10_999), false);
  assert.equal(actAuction(context, { a: 'bid', amt: String(firstBid) }, 'guest-id', start + 11_001), false);
  assert.equal(actAuction(context, { a: 'bid', amt: firstBid + 0.5 }, 'guest-id', start + 11_001), false);
  assert.equal(actAuction(context, { a: 'bid', amt: Number.MAX_SAFE_INTEGER + 1 }, 'guest-id', start + 11_001), false);
  assert.equal(actAuction(context, { a: 'bid', amt: firstBid }, 'outsider-id', start + 11_001), false);
  assert.equal(actAuction(context, { a: 'bid', amt: firstBid }, 'guest-id', start + 11_001), true);
  assert.equal(actAuction(context, { a: 'bid', amt: firstBid }, 'guest-id', start + 11_002), false);

  const saved = persistableAuction(context, start + 11_002);
  const restored = restoreAuction('a1b2', saved, start + 11_003);
  assert.equal(restored.state.teams[1].pk, 'guest-id');
  assert.equal(restored.state.sold.length, 0);

  assert.equal(tickAuction(restored, restored.clock.deadline + 1), true);
  assert.equal(restored.state.phase, 'sold');
  assert.deepEqual(restored.state.sold[0], [playerIndex, 1, firstBid, 0]);
  assert.equal(auctionStats(restored)[1].purse, data.teams[1][4] - firstBid);
  assert.equal(clientAuctionState(restored, restored.clock.until).phase, 'sold');
});

test('server timer marks an unbid lot unsold without a connected host', () => {
  const start = 2_000_000;
  const context = createAuction('c3d4', config, 'host-id', 'Host', start);
  assert.equal(actAuction(context, { a: 'start' }, 'host-id', start), true);
  const currentPlayer = context.state.order[context.state.i];

  assert.equal(tickAuction(context, context.clock.deadline + 1), true);
  assert.equal(context.state.phase, 'sold');
  assert.deepEqual(context.state.res, { p: currentPlayer, t: -1, a: 0, r: 0 });
  assert.ok(context.state.uns.includes(currentPlayer));
});
