import { readFileSync } from 'node:fs';

const DATA = JSON.parse(readFileSync(new URL('./auction-data.json', import.meta.url), 'utf8'));
const BASE_TEAMS = DATA.teams;
const PLAYERS = DATA.players;
const SQUADS = DATA.squads;
const AI_PICK = DATA.aiPick;
const {
  duelMs: DUELT, megaPurse: MEGA_PURSE, miniPurse: MINI_PURSE, rtmMs: RTMT,
  retainMs: RETT, tradeMs: TRADET, tradeFxMs: TFXMS, soldFxMs: SOLDFX_MS,
  maxSquad: MAXSQ, maxOverseas: MAXOS, minSquad: MINSQ
} = DATA.constants;
const ROLE_COUNTS = { BAT: 7, WK: 3, AR: 6, BOWL: 9 };
const ROLE_BONUS = { AR: 8, WK: 4, BAT: 0, BOWL: 0 };
const clone = value => JSON.parse(JSON.stringify(value));
const rand = (min, max) => min + Math.random() * (max - min);
const chunks = (value, width) => typeof value === 'string'
  ? value.match(new RegExp('.{' + width + '}', 'g')) || []
  : [];
const e36 = (value, width) => Math.max(0, value | 0).toString(36).padStart(width, '0');
const isValidIndex = index => Number.isInteger(index) && index >= 0 && index < PLAYERS.length;
const isValidTeam = (state, team) => Number.isInteger(team) && team >= 0 && team < state.teams.length;
const mega = state => state.cfg.mode === 'mega';
const real = state => state.cfg.mode === 'real';
const capOf = state => mega(state) ? MEGA_PURSE : MINI_PURSE;
const maxRet = state => mega(state) ? 6 : MAXSQ;
const sum = values => values.reduce((total, value) => total + value, 0);
const retCost = list => list.map(index => PLAYERS[index]?.price || 0);
const owners = team => team.ns?.length ? team.ns : team.pk ? [{ pk: team.pk, n: team.o || 'Player' }] : [];
const ownsId = (team, id) => !!id && owners(team).some(owner => owner.pk === id);
const teamOf = (state, id) => state.teams.findIndex(team => ownsId(team, id));
const baseOf = (state, team) => Number.isInteger(state.teams[team]?.bs) ? state.teams[team].bs : team;
const isBot = (state, team) => !state.teams[team]?.pk && (state.phase === 'wait'
  ? state.teams.map((entry, index) => entry.pk ? -1 : index).filter(index => index >= 0).slice(0, state.cfg.aiN).includes(team)
  : (state.bots || []).includes(team));
const active = (state, team) => !!state.teams[team]?.pk || isBot(state, team);

function setOwners(team, next) {
  team.ns = next;
  team.pk = next.length ? next[0].pk : null;
  team.o = next.length ? next.map(owner => owner.n).join(' & ').slice(0, 40) : null;
}

function stats(state) {
  const result = state.teams.map((_, team) => {
    const retained = state.ret[team] || [];
    return {
      sp: 0,
      n: retained.length,
      os: retained.filter(index => PLAYERS[index]?.os).length,
      r: { BAT: 0, BOWL: 0, AR: 0, WK: 0 },
      pl: []
    };
  });
  for (const [player, team, amount, rtm] of state.sold) {
    const summary = result[team];
    if (!summary) continue;
    summary.sp += amount;
    summary.n++;
    if (PLAYERS[player].os) summary.os++;
    summary.r[PLAYERS[player].role]++;
    summary.pl.push([player, amount, rtm]);
  }
  result.forEach((summary, team) => {
    const purse = real(state) ? BASE_TEAMS[baseOf(state, team)][4]
      : capOf(state) - sum(retCost(state.ret[team] || []));
    summary.purse = purse - summary.sp;
  });
  return result;
}

function canTake(state, summaries, team, player, amount) {
  const summary = summaries[team];
  return !!summary && summary.purse >= amount && summary.n < MAXSQ
    && (!player.os || summary.os < MAXOS);
}

function squadOf(state, team) {
  return [...(state.ret[team] || []), ...state.sold.filter(sold => sold[1] === team).map(sold => sold[0])];
}

function retValid(state, list, team) {
  if (!Array.isArray(list) || list.length > maxRet(state) || new Set(list).size !== list.length) return false;
  const baseTeam = baseOf(state, team);
  return list.every(index => SQUADS[baseTeam]?.includes(index))
    && sum(retCost(list)) <= capOf(state)
    && list.filter(index => PLAYERS[index]?.os).length <= MAXOS;
}

function inc(amount) { return amount < 100 ? 5 : amount < 200 ? 10 : amount < 500 ? 20 : 25; }
function nextBid(state) {
  const player = PLAYERS[state.order[state.i]];
  return state.lead < 0 ? player.b : state.bid + inc(state.bid);
}

function poolNo(player) {
  const key = player.set === 'M' ? 'M' : (player.unc ? 'U' : '') + player.role;
  const pools = ['M', 'BAT', 'AR', 'WK', 'BOWL', 'UBAT', 'UAR', 'UWK', 'UBOWL'];
  const index = pools.indexOf(key);
  return index < 0 ? pools.length : index + 1;
}

function buildOrder(state) {
  const retained = new Set(state.ret.flat());
  let indices = PLAYERS.map((_, index) => index)
    .filter(index => real(state) ? PLAYERS[index].auc : !retained.has(index));
  indices.sort((a, b) => PLAYERS[b].r - PLAYERS[a].r || PLAYERS[b].b - PLAYERS[a].b
    || PLAYERS[a].n.localeCompare(PLAYERS[b].n));
  if (mega(state)) indices = indices.slice(0, state.cfg.n);
  if (state.cfg.blind) {
    const shuffle = values => {
      for (let index = values.length - 1; index > 0; index--) {
        const other = Math.floor(Math.random() * (index + 1));
        [values[index], values[other]] = [values[other], values[index]];
      }
      return values;
    };
    return [
      ...shuffle(indices.filter(index => PLAYERS[index].b >= 200)),
      ...shuffle(indices.filter(index => PLAYERS[index].b < 200))
    ];
  }
  return indices.sort((a, b) => poolNo(PLAYERS[a]) - poolNo(PLAYERS[b])
    || PLAYERS[b].r - PLAYERS[a].r || PLAYERS[b].b - PLAYERS[a].b
    || PLAYERS[a].n.localeCompare(PLAYERS[b].n));
}

function planBots(context) {
  const { state, clock } = context;
  const player = PLAYERS[state.order[state.i]];
  const summaries = stats(state);
  clock.vals = state.teams.map((_, team) => {
    if (!isBot(state, team)) return 0;
    const summary = summaries[team];
    if (summary.n >= MAXSQ || (player.os && summary.os >= MAXOS)) return 0;
    const remaining = MAXSQ - summary.n;
    let value = (player.b + Math.max(0, player.r - 68) ** 2 * 3) * rand(0.65, 1.3);
    const count = summary.r[player.role];
    if (mega(state)) {
      if (count >= ROLE_COUNTS[player.role]) value *= 0.45;
      if (player.team === BASE_TEAMS[baseOf(state, team)][0]) value *= 1.1;
    } else {
      if (count >= 2) value *= 0.6;
      if (remaining <= 2) value *= 0.85;
    }
    if (Math.random() < 0.2) value = player.b;
    const short = Math.max(0, MINSQ - summary.n);
    const lotsLeft = state.order.length - state.i;
    if (short > 0 && lotsLeft <= short * 8) value = Math.max(value, player.b * 1.6);
    const need = mega(state) ? Math.max(0, MINSQ - summary.n - 1) : Math.max(0, remaining - 1);
    return Math.min(value, summary.purse * (mega(state) ? 0.3 : remaining <= 1 ? 1 : 0.7),
      summary.purse - need * (mega(state) ? 45 : 30));
  });
}

function startLot(context, now) {
  const { state, clock } = context;
  if (state.i >= state.order.length) {
    toPick(context, now);
    return;
  }
  Object.assign(state, { phase: 'live', bid: 0, lead: -1, hist: [], res: null, paused: 0, rtm: null, passed: [] });
  clock.deadline = now + state.cfg.timer * 1000;
  clock.botAt = now + rand(1500, 3500);
  if (state.i === 0) {
    state.cdAt = now;
    clock.deadline += 11000;
    clock.botAt += 11000;
    clock.openAt = now + 11000;
    clock.openRem = 0;
    clock.swAcc = 0;
    clock.swSince = now + 11000;
    clock.swOn = 1;
    clock.swStarted = 1;
  }
  planBots(context);
}

function openBidding(context, now) {
  const { state } = context;
  state.tfx = 0;
  state.bo = {};
  state.re = [];
  state.ub = {};
  state.order = buildOrder(state);
  state.i = 0;
  startLot(context, now);
}

function endRetain(context, now) {
  const { state, clock } = context;
  if (state.cfg.trade) {
    state.phase = 'trade';
    clock.until = now + TRADET;
    state.tready = state.teams.map(() => 0);
    state.offers = [];
    state.oid = 0;
    state.tfx = 0;
  } else openBidding(context, now);
}

function swapList(list, outgoing, incoming) {
  return list.map(index => index === outgoing ? incoming : index);
}

function tradeOK(state, from, to, outgoing, incoming) {
  if (from === to || !state.ret[from]?.includes(outgoing) || !state.ret[to]?.includes(incoming)) return false;
  const left = swapList(state.ret[from], outgoing, incoming);
  const right = swapList(state.ret[to], incoming, outgoing);
  return sum(retCost(left)) <= capOf(state) && sum(retCost(right)) <= capOf(state)
    && left.filter(index => PLAYERS[index].os).length <= MAXOS
    && right.filter(index => PLAYERS[index].os).length <= MAXOS;
}

function doTrade(state, offer) {
  state.ret[offer.f] = swapList(state.ret[offer.f], offer.g, offer.w);
  state.ret[offer.t] = swapList(state.ret[offer.t], offer.w, offer.g);
  offer.st = 'a';
  state.offers.forEach(other => {
    if (other.st === 'p' && other !== offer && [offer.g, offer.w].some(index => index === other.g || index === other.w)) other.st = 'x';
  });
}

function closeTrade(context, now) {
  const { state, clock } = context;
  const accepted = Math.min(5, (state.offers || []).filter(offer => offer.st === 'a').length);
  if (accepted && !state.tfx) {
    state.tfx = accepted;
    clock.until = now + accepted * TFXMS + 500;
  } else {
    state.tfx = 0;
    openBidding(context, now);
  }
}

function sell(context, team, amount, rtm, owner, now) {
  const { state, clock } = context;
  const player = state.order[state.i];
  state.uns = state.uns.filter(index => index !== player);
  state.sold.push([player, team, amount, rtm ? 1 : 0]);
  if (rtm) state.rtmLeft[team]--;
  state.res = { p: player, t: team, a: amount, r: rtm ? 1 : 0 };
  if (owner) state.res.u = String(owner).slice(0, 16);
  state.rtm = null;
  state.phase = 'sold';
  clock.until = now + Math.max(Math.max(1, state.cfg.gap) * 1000, SOLDFX_MS);
}

function doBid(context, team, amount, now) {
  const { state, clock } = context;
  const minimum = nextBid(state);
  if (now < clock.openAt || state.lead === team || !Number.isInteger(amount)
    || !(amount === minimum || amount > minimum) || state.passed.includes(team)) return false;
  const summaries = stats(state);
  if (!canTake(state, summaries, team, PLAYERS[state.order[state.i]], amount)) return false;
  state.bid = amount;
  state.lead = team;
  state.hist = [[team, amount], ...state.hist].slice(0, 6);
  clock.deadline = now + state.cfg.timer * 1000;
  clock.botAt = now + rand(900, 2600);
  return true;
}

function hammer(context, now) {
  const { state, clock } = context;
  const player = PLAYERS[state.order[state.i]];
  if (state.lead < 0) {
    if (!state.uns.includes(state.order[state.i])) state.uns.push(state.order[state.i]);
    state.res = { p: state.order[state.i], t: -1, a: 0, r: 0 };
    state.phase = 'sold';
    clock.until = now + Math.max(1, state.cfg.gap) * 1000;
    return;
  }
  if (mega(state)) {
    const summaries = stats(state);
    const eligible = state.teams.map((_, team) => team)
      .filter(team => BASE_TEAMS[baseOf(state, team)][0] === player.team && team !== state.lead
        && state.rtmLeft[team] > 0 && active(state, team)
        && canTake(state, summaries, team, player, state.bid));
    if (eligible.length) {
      const humanTeams = eligible.filter(team => state.teams[team].pk);
      const group = humanTeams.length ? humanTeams : eligible.slice(0, 1);
      state.phase = 'rtm';
      state.rtm = { ft: group[0], grp: group, w: state.lead, amt: state.bid, step: 'ask', mu: group.length > 1 ? 1 : 0, dec: [] };
      clock.until = now + RTMT;
      clock.botAt = now + rand(1500, 3000);
      return;
    }
  }
  sell(context, state.lead, state.bid, 0, null, now);
}

function rtmAct(context, kind, value, peer, now) {
  const { state, clock } = context;
  const event = state.rtm;
  if (state.phase !== 'rtm' || !event) return false;
  const player = PLAYERS[state.order[state.i]];
  const ownerName = team => owners(state.teams[team])[0]?.n || '';
  if (kind === 'ask' && event.step === 'ask') {
    if (value) {
      const selectedTeam = peer ? teamOf(state, peer) : event.ft;
      if (event.grp.includes(selectedTeam)) event.ft = selectedTeam;
      event.un = ownerName(event.ft);
      event.step = 'raise';
      clock.until = now + RTMT;
      clock.botAt = now + rand(1500, 3000);
    } else {
      if (event.mu && peer) {
        event.dec = (event.dec || []).concat([teamOf(state, peer)]);
        if (event.grp.some(team => !event.dec.includes(team))) return true;
      }
      sell(context, event.w, event.amt, 0, null, now);
    }
  } else if (kind === 'raise' && event.step === 'raise') {
    const summaries = stats(state);
    const nextAmount = Number(value) | 0;
    if (nextAmount > event.amt && summaries[event.w].purse >= nextAmount) {
      if (canTake(state, summaries, event.ft, player, nextAmount)) {
        event.amt = nextAmount;
        event.step = 'match';
        clock.until = now + RTMT;
        clock.botAt = now + rand(1500, 3000);
      } else sell(context, event.w, nextAmount, 0, null, now);
    } else sell(context, event.ft, event.amt, 1, event.un, now);
  } else if (kind === 'match' && event.step === 'match') {
    if (value) {
      const summaries = stats(state);
      const duel = event.mu ? event.grp
        .filter(team => team === event.ft || (state.rtmLeft[team] > 0 && canTake(state, summaries, team, player, event.amt)))
        .map(team => ({ t: team, n: ownerName(team) })) : [];
      if (duel.length > 1) {
        event.step = 'duel';
        event.d = duel;
        event.lp = event.ft;
        event.ln = event.un || ownerName(event.ft);
        clock.until = now + DUELT;
      } else sell(context, event.ft, event.amt, 1, event.un, now);
    } else sell(context, event.w, event.amt, 0, null, now);
  } else if (kind === 'duel' && event.step === 'duel') {
    if (peer) {
      const team = teamOf(state, peer);
      const contender = event.d.find(entry => entry.t === team);
      const nextAmount = Number(value) | 0;
      const summaries = stats(state);
      if (!contender || team === event.lp || nextAmount < event.amt + inc(event.amt)
        || !canTake(state, summaries, team, player, nextAmount)) return false;
      event.amt = nextAmount;
      event.lp = team;
      event.ln = contender.n;
      clock.until = now + DUELT;
    } else sell(context, event.lp, event.amt, 1, event.ln, now);
  } else return false;
  return true;
}

function botRtm(context, now) {
  const { state, clock } = context;
  const event = state.rtm;
  if (event.step === 'duel') return false;
  const actor = event.step === 'raise' ? event.w : event.ft;
  if (!isBot(state, actor)) return false;
  const value = clock.vals[actor] || 0;
  if (event.step === 'ask') return rtmAct(context, 'ask', value >= event.amt * 0.95, null, now);
  if (event.step === 'match') return rtmAct(context, 'match', value >= event.amt, null, now);
  let amount = 0;
  if (value > event.amt * 1.12) {
    const summaries = stats(state);
    amount = Math.round(Math.min(value, event.amt * 1.3, summaries[event.w].purse) / 25) * 25;
    if (amount <= event.amt) amount = 0;
  }
  return rtmAct(context, 'raise', amount, null, now);
}

function addSlot(context, baseTeam) {
  const { state, clock } = context;
  const index = state.teams.length;
  state.teams.push({ o: null, pk: null, ns: [], bs: baseTeam });
  state.rtmLeft.push(mega(state) ? 6 : 0);
  state.ret.push([]);
  state.ready.push(0);
  if (state.xi) {
    state.xi.push([]);
    state.xiImp.push(-1);
    state.xiReady.push(0);
  }
  if (state.tready) state.tready.push(0);
  clock.vals.push(0);
  return index;
}

function freePlayer(context, playerId, now) {
  const { state } = context;
  state.teams.forEach((team, index) => {
    if (!ownsId(team, playerId)) return;
    const formerOwner = owners(team).find(owner => owner.pk === playerId)?.n || team.o || 'Player';
    const remaining = owners(team).filter(owner => owner.pk !== playerId);
    setOwners(team, remaining);
    if (remaining.length) return;
    const baseTeam = baseOf(state, index);
    if (baseTeam !== index) {
      state.ret[index] = [];
      state.ready[index] = 0;
      return;
    }
    if (state.phase === 'retain') state.ready[index] = 0;
    if (state.phase !== 'wait' && state.cfg.aiN > 0 && !state.bots.includes(index)) state.bots.push(index);
    if (!['wait', 'done'].includes(state.phase)) {
      state.gone = Array.isArray(state.gone) ? state.gone : [];
      state.goneBy = state.goneBy || {};
      if (!state.gone.includes(index)) state.gone.push(index);
      state.goneBy[index] = String(formerOwner).slice(0, 16);
    }
  });
  return true;
}

function autoXI(state, team) {
  const points = index => Math.max(5, Math.round((PLAYERS[index].r - 55) * 3 + ROLE_BONUS[PLAYERS[index].role]));
  const pool = squadOf(state, team).sort((a, b) => points(b) - points(a));
  const output = [];
  let overseas = 0;
  const need = role => {
    if (output.length >= 12) return;
    const candidate = pool.find(index => !output.includes(index) && PLAYERS[index].role === role
      && (!PLAYERS[index].os || overseas < 4));
    if (candidate != null) {
      output.push(candidate);
      if (PLAYERS[candidate].os) overseas++;
    }
  };
  need('WK');
  for (const index of pool) {
    if (output.length >= 12) break;
    if (output.includes(index)) continue;
    if (PLAYERS[index].os) {
      if (overseas >= 4) continue;
      overseas++;
    }
    output.push(index);
  }
  const impact = output.slice().sort((a, b) => points(a) - points(b))[0];
  return { list: output, impact: impact ?? -1 };
}

function toPick(context, now) {
  const { state, clock } = context;
  state.phase = 'pick';
  state.res = null;
  state.rtm = null;
  state.xi = state.teams.map(() => []);
  state.xiImp = state.teams.map(() => -1);
  state.xiReady = state.teams.map(() => 0);
  state.teams.forEach((_, team) => {
    const lineup = autoXI(state, team);
    state.xi[team] = lineup.list;
    state.xiImp[team] = lineup.impact;
  });
  clock.until = now + 180000;
}

function validateLineup(state, team, action) {
  const squad = squadOf(state, team);
  if (!Array.isArray(action?.o) || action.o.length !== 11) return null;
  const order = action.o.map(Number);
  if (new Set(order).size !== 11 || !order.every(index => squad.includes(index))) return null;
  if (order.filter(index => PLAYERS[index].os).length > 4) return null;
  const impact = Number.isInteger(action.i) ? action.i : -1;
  const validImpact = impact >= 0 && (!squad.includes(impact) || order.includes(impact)) ? -1 : impact;
  const substitutes = (Array.isArray(action.s) ? action.s : []).map(Number)
    .filter((index, i, all) => squad.includes(index) && !order.includes(index)
      && index !== validImpact && all.indexOf(index) === i).slice(0, 5);
  return { o: order, i: validImpact, s: substitutes };
}

function validateXI(state, team, list) {
  if (!Array.isArray(list) || list.length > 12 || new Set(list).size !== list.length) return false;
  const squad = squadOf(state, team);
  return list.every(index => squad.includes(index)) && list.filter(index => PLAYERS[index].os).length <= 4;
}

function setDeadlineForReady(context, readyList, now, delay) {
  const humanTeams = context.state.teams.map((team, index) => team.pk ? index : -1).filter(index => index >= 0);
  if (humanTeams.length && humanTeams.every(index => readyList[index])) {
    context.clock.until = Math.min(context.clock.until, now + delay);
  }
}

export function createAuction(code, cfg, hostId, hostName, now = Date.now()) {
  const safeCfg = {
    mode: ['mini', 'mega', 'real'].includes(cfg?.mode) ? cfg.mode : 'mini',
    purse: Math.max(0, Number(cfg?.purse) || 0),
    timer: Math.min(30, Math.max(3, Number(cfg?.timer) || 10)),
    trade: cfg?.trade ? 1 : 0,
    gap: Math.min(10, Math.max(1, Number(cfg?.gap) || 3)),
    n: Math.min(PLAYERS.length, Math.max(1, Number(cfg?.n) || 100)),
    ai: !!cfg?.ai,
    aiN: Math.min(10, Math.max(0, Number(cfg?.aiN) | 0)),
    maxH: Math.min(10, Math.max(1, Number(cfg?.maxH) | 0 || 1)),
    blind: cfg?.blind ? 1 : 0
  };
  const state = {
    v: 0, code, phase: 'wait', cfg: safeCfg, order: [], i: 0, bid: 0, lead: -1,
    hist: [], teams: BASE_TEAMS.map(() => ({ o: null, pk: null, ns: [] })),
    sold: [], uns: [], res: null, hn: String(hostName || 'Host').slice(0, 16), hpk: hostId,
    paused: 0, left: 0, rtm: null, rtmLeft: BASE_TEAMS.map(() => safeCfg.mode === 'mega' ? 6 : 0),
    ret: BASE_TEAMS.map((_, team) => safeCfg.mode === 'mega' ? AI_PICK[team].slice() : SQUADS[team].slice()),
    ready: BASE_TEAMS.map(() => 0), bots: []
  };
  const context = {
    state,
    clock: {
      deadline: 0, botAt: 0, vals: [], until: 0, rem: 0, lastB: now, openAt: 0,
      openRem: 0, swAcc: 0, swSince: 0, swOn: 0, swStarted: 0
    }
  };
  return context;
}

function legacyState(saved) {
  const state = clone(saved);
  if (typeof state.order === 'string') {
    const indices = chunks(state.order, 2).map(value => parseInt(value, 36));
    state.order = indices.length ? new Array(Math.max(0, state.oi | 0)).fill(indices[0]).concat(indices) : [];
  }
  if (typeof state.uns === 'string') state.uns = chunks(state.uns, 2).map(value => parseInt(value, 36));
  if (typeof state.sold === 'string') {
    state.sold = chunks(state.sold, 6).map(value => {
      const teamCode = value[2];
      const isRtm = teamCode >= 'a';
      return [
        parseInt(value.slice(0, 2), 36),
        isRtm ? teamCode.charCodeAt(0) - 97 : teamCode.charCodeAt(0) - 65,
        parseInt(value.slice(3), 36),
        isRtm ? 1 : 0
      ];
    });
  }
  state.ret = (state.ret || []).map(value => typeof value === 'string'
    ? chunks(value, 2).map(index => parseInt(index, 36)) : value);
  state.xi = (state.xi || []).map(value => typeof value === 'string'
    ? chunks(value, 2).map(index => parseInt(index, 36)) : value);
  state.i = Math.max(0, Number(state.oi ?? state.i) | 0);
  return state;
}

export function restoreAuction(code, saved, now = Date.now()) {
  if (!saved) return null;
  let state;
  let clock;
  if (saved.engineVersion === 1 && saved.engine && saved.clock) {
    state = clone(saved.engine);
    clock = clone(saved.clock);
  } else {
    state = legacyState(saved);
    clock = {
      deadline: now + Math.max(0, Number(state.left) || 0),
      botAt: 0,
      vals: [],
      until: now + Math.max(0, Number(state.left) || 0),
      rem: Math.max(0, Number(state.left) || 0),
      lastB: now,
      openAt: now + Math.max(0, Number(state.openIn) || 0),
      openRem: Math.max(0, Number(state.openIn) || 0),
      swAcc: Math.max(0, Number(state.sw) || 0),
      swSince: now,
      swOn: state.swRun ? 1 : 0,
      swStarted: state.swS ? 1 : 0
    };
    if (state.phase === 'live') {
      clock.deadline = now + Math.max(0, Number(state.left) || 0);
      clock.botAt = now + 1500;
    }
    if (['retain', 'trade', 'sold', 'rtm', 'pick'].includes(state.phase)) {
      clock.until = now + Math.max(0, Number(state.left) || 0);
    }
  }
  state.code = code;
  if (!Array.isArray(state.teams) || !Array.isArray(state.ret) || !Array.isArray(state.sold)
    || !state.cfg || !['wait', 'retain', 'trade', 'live', 'sold', 'rtm', 'pick', 'done'].includes(state.phase)) {
    throw new Error('Stored auction state is invalid');
  }
  if (!Array.isArray(clock.vals)) clock.vals = [];
  const context = { state, clock };
  if (state.phase === 'live' && (!clock.vals.length || !clock.botAt)) planBots(context);
  if (state.phase === 'live' && !clock.botAt) clock.botAt = now + 1500;
  if (state.phase === 'rtm' && !clock.botAt) clock.botAt = now + 1500;
  return context;
}

export function actAuction(context, action, playerId, now = Date.now()) {
  if (!context || !action || typeof action !== 'object') return false;
  const { state, clock } = context;
  const team = teamOf(state, playerId);
  if (action.a === 'claim') {
    let selected = action.t;
    if (!Number.isInteger(selected) || selected < 0 || selected >= state.teams.length || state.phase === 'done') return false;
    if (ownsId(state.teams[selected], playerId)) return false;
    const selectedBase = baseOf(state, selected);
    if (state.teams.some((entry, index) => baseOf(state, index) === selectedBase
      && owners(entry).some(owner => owner.pk !== playerId))) return false;
    const humanCount = state.teams.reduce((total, entry) => total + owners(entry).length, 0);
    if (team < 0 && humanCount >= state.cfg.maxH) return false;
    if (state.phase !== 'wait' && !(state.gone || []).includes(selected)) return false;
    if (team >= 0) freePlayer(context, playerId, now);
    if (owners(state.teams[selected]).length) {
      const baseTeam = baseOf(state, selected);
      let openSlot = state.teams.findIndex((entry, index) => index !== baseTeam
        && baseOf(state, index) === baseTeam && !owners(entry).length);
      if (openSlot < 0) {
        if (state.teams.length >= 24) return false;
        openSlot = addSlot(context, baseTeam);
      }
      selected = openSlot;
      if (!(state.ret[selected] || []).length && ['wait', 'retain'].includes(state.phase)) {
        state.ret[selected] = state.ret[baseTeam].slice();
      }
    }
    setOwners(state.teams[selected], [{ pk: playerId, n: String(action.n || 'Player').slice(0, 16) }]);
    if (state.phase === 'retain') state.ready[selected] = 0;
    state.gone = (state.gone || []).filter(index => index !== selected);
    if (state.goneBy) delete state.goneBy[selected];
    state.bots = (state.bots || []).filter(index => index !== selected);
    return true;
  }
  if (action.a === 'buyu') {
    const player = action.p;
    if (!['live', 'sold'].includes(state.phase) || !isValidIndex(player) || !state.uns.includes(player)
      || player === state.order[state.i] || state.sold.some(sold => sold[0] === player) || team < 0) return false;
    const base = PLAYERS[player].b0 ?? PLAYERS[player].b;
    const price = Math.max(5, Math.round(base / 2 / 5) * 5);
    if (!canTake(state, stats(state), team, PLAYERS[player], price)) return false;
    state.uns = state.uns.filter(index => index !== player);
    state.sold.push([player, team, price, 0]);
    state.ub = state.ub || {};
    state.ub[player] = team;
    return true;
  }
  if (action.a === 'bid') {
    return state.phase === 'live' && !state.paused && team >= 0
      && actBid(context, team, action.amt, now);
  }
  if (action.a === 'pass') {
    if (state.phase !== 'live' || state.paused || now < clock.openAt || team < 0
      || team === state.lead || state.passed.includes(team)) return false;
    state.passed.push(team);
    return true;
  }
  if (action.a === 'retain' || action.a === 'ready') {
    if (state.phase !== 'retain' || team < 0) return false;
    if (action.a === 'retain') {
      const list = Array.isArray(action.list) ? action.list.map(Number) : null;
      if (!retValid(state, list, team)) return false;
      state.ret[team] = list;
      state.ready[team] = 0;
    } else state.ready[team] = action.v ? 1 : 0;
    setDeadlineForReady(context, state.ready, now, 1500);
    return true;
  }
  if (['offer', 'respond', 'cancel', 'tready'].includes(action.a)) {
    if (state.phase !== 'trade' || state.tfx || team < 0) return false;
    if (action.a === 'offer') {
      const to = action.t, outgoing = Number(action.g) | 0, incoming = Number(action.w) | 0;
      if (!isValidTeam(state, to) || !active(state, to)
        || state.offers.filter(offer => offer.f === team && offer.st === 'p').length >= 3
        || !tradeOK(state, team, to, outgoing, incoming)) return false;
      state.offers.push({ id: ++state.oid, f: team, t: to, g: outgoing, w: incoming, st: 'p', at: now + rand(1500, 3000) });
      state.offers = state.offers.slice(-14);
      state.tready[team] = 0;
    } else if (action.a === 'respond') {
      const offer = state.offers.find(entry => entry.id === action.id && entry.st === 'p' && entry.t === team);
      if (!offer) return false;
      if (action.v && tradeOK(state, offer.f, offer.t, offer.g, offer.w)) doTrade(state, offer);
      else offer.st = 'd';
    } else if (action.a === 'cancel') {
      const offer = state.offers.find(entry => entry.id === action.id && entry.st === 'p' && entry.f === team);
      if (!offer) return false;
      offer.st = 'x';
    } else {
      state.tready[team] = action.v ? 1 : 0;
      const humanTeams = state.teams.map((entry, index) => entry.pk ? index : -1).filter(index => index >= 0);
      if (humanTeams.length && humanTeams.every(index => state.tready[index])
        && !state.offers.some(offer => offer.st === 'p' && state.teams[offer.t].pk)) {
        clock.until = Math.min(clock.until, now + 1500);
      }
    }
    return true;
  }
  if (['rtm', 'raise', 'match', 'duel'].includes(action.a) && state.phase === 'rtm' && state.rtm) {
    const event = state.rtm;
    if (action.a === 'rtm' && event.step === 'ask' && event.grp.includes(team)) {
      return rtmAct(context, 'ask', !!action.v, playerId, now);
    }
    if (action.a === 'raise' && event.step === 'raise' && ownsId(state.teams[event.w], playerId)) {
      return rtmAct(context, 'raise', Number(action.amt) | 0, null, now);
    }
    if (action.a === 'match' && event.step === 'match' && ownsId(state.teams[event.ft], playerId)) {
      return rtmAct(context, 'match', !!action.v, playerId, now);
    }
    if (action.a === 'duel' && event.step === 'duel' && event.d?.some(entry => entry.t === team)) {
      return rtmAct(context, 'duel', Number(action.amt) | 0, playerId, now);
    }
    return false;
  }

  if (action.a === 'lu' && ['done', 'pick'].includes(state.phase) && team >= 0) {
    const lineup = validateLineup(state, team, action);
    if (!lineup) return false;
    state.lu = state.lu || {};
    state.lu[team] = lineup;
    if (state.phase === 'pick') {
      state.xiReady[team] = 1;
      setDeadlineForReady(context, state.xiReady, now, 9000);
    }
    return true;
  }
  if (['xi', 'xiimp', 'xiready'].includes(action.a) && state.phase === 'pick' && team >= 0) {
    if (action.a === 'xi') {
      const list = Array.isArray(action.list) ? action.list.map(Number) : null;
      if (!validateXI(state, team, list)) return false;
      state.xi[team] = list;
      if (!list.includes(state.xiImp[team])) state.xiImp[team] = -1;
      state.xiReady[team] = 0;
    } else if (action.a === 'xiimp') {
      const index = Number(action.i) | 0;
      if (!state.xi[team].includes(index)) return false;
      state.xiImp[team] = index;
      state.xiReady[team] = 0;
    } else {
      state.xiReady[team] = action.v ? 1 : 0;
      setDeadlineForReady(context, state.xiReady, now, 1500);
    }
    return true;
  }
  if (playerId !== state.hpk) return false;
  if (action.a === 'start' && state.phase === 'wait') {
    state.bots = state.teams.map((entry, index) => entry.pk ? -1 : index)
      .filter(index => index >= 0).slice(0, state.cfg.aiN);
    if (real(state)) openBidding(context, now);
    else {
      state.phase = 'retain';
      clock.until = now + RETT;
    }
    return true;
  }
  if (action.a === 'open' && state.phase === 'retain') {
    endRetain(context, now);
    return true;
  }
  if (action.a === 'open' && state.phase === 'trade' && !state.tfx) {
    closeTrade(context, now);
    return true;
  }
  if (action.a === 'pause' && state.phase === 'live') {
    if (state.paused) {
      state.paused = 0;
      clock.deadline = now + clock.rem;
      if (clock.openRem > 0) {
        clock.openAt = now + clock.openRem;
        if (clock.botAt < now) clock.botAt = now + rand(900, 2600);
      }
      clock.openRem = 0;
      clock.swSince = Math.max(now, clock.openAt);
      clock.swOn = clock.swStarted ? 1 : 0;
    } else {
      state.paused = 1;
      clock.rem = Math.max(0, clock.deadline - now);
      clock.openRem = Math.max(0, clock.openAt - now);
      clock.swAcc = stopwatchNow(context, now);
      clock.swOn = 0;
    }
    return true;
  }
  if (action.a === 'skip' && state.phase === 'live' && !state.paused) {
    clock.deadline = 0;
    return true;
  }
  if (action.a === 'unsm' && Array.isArray(action.ps) && ['live', 'sold', 'rtm'].includes(state.phase)) {
    let changed = false;
    action.ps.slice(0, 60).forEach(player => {
      if (!isValidIndex(player)) return;
      const position = state.order.indexOf(player);
      if (position > state.i) {
        state.order.splice(position, 1);
        if (!state.uns.includes(player) && !state.sold.some(entry => entry[0] === player)) {
          state.uns.push(player);
          changed = true;
        }
      }
    });
    return changed;
  }
  if (action.a === 'rm' && ['live', 'sold', 'rtm'].includes(state.phase) && isValidIndex(action.p)) {
    const position = state.order.indexOf(action.p);
    if (position <= state.i) return false;
    state.order.splice(position, 1);
    return true;
  }
  if (action.a === 'end') {
    if (state.phase === 'pick') {
      state.phase = 'done';
      return true;
    }
    if (['live', 'sold', 'rtm'].includes(state.phase)) {
      toPick(context, now);
      return true;
    }
  }
  return false;
}

export function renameAuctionPlayer(context, playerId, name) {
  if (!context || !playerId) return false;
  const { state } = context;
  const safePlayerName = String(name || 'Player').slice(0, 16);
  let changed = false;
  const ownedTeams = new Set();
  for (const [index, team] of state.teams.entries()) {
    const currentOwners = owners(team);
    const next = currentOwners.map(owner => {
      if (owner.pk !== playerId || owner.n === safePlayerName) return owner;
      changed = true;
      ownedTeams.add(index);
      return { ...owner, n: safePlayerName };
    });
    if (next.some((owner, position) => owner !== currentOwners[position])) setOwners(team, next);
  }
  if (state.hpk === playerId && state.hn !== safePlayerName) {
    state.hn = safePlayerName;
    changed = true;
  }
  if (state.rtm) {
    if (ownedTeams.has(state.rtm.ft) && state.rtm.un) state.rtm.un = safePlayerName;
    if (ownedTeams.has(state.rtm.lp) && state.rtm.ln) state.rtm.ln = safePlayerName;
    if (Array.isArray(state.rtm.d)) {
      state.rtm.d = state.rtm.d.map(entry => ownedTeams.has(entry.t)
        ? { ...entry, n: safePlayerName }
        : entry);
    }
  }
  return changed;
}

export function transferAuctionHost(context, playerId, name) {
  if (!context || typeof playerId !== 'string' || !playerId) return false;
  const safePlayerName = String(name || 'Player').slice(0, 16);
  context.state.hpk = playerId;
  context.state.hn = safePlayerName;
  return true;
}

function actBid(context, team, amount, now) {
  return doBid(context, team, amount, now);
}

export function tickAuction(context, now = Date.now()) {
  if (!context) return false;
  const { state, clock } = context;
  let changed = false;
  if (state.phase === 'retain' && now >= clock.until) {
    endRetain(context, now);
    return true;
  }
  if (state.phase === 'pick' && now >= clock.until) {
    state.phase = 'done';
    return true;
  }
  if (state.phase === 'trade') {
    if (now >= clock.until) {
      closeTrade(context, now);
      return true;
    }
    if (state.tfx) return false;
    for (const offer of state.offers || []) {
      if (offer.st !== 'p' || !isBot(state, offer.t) || now < (offer.at || 0)) continue;
      const give = PLAYERS[offer.g], want = PLAYERS[offer.w];
      if (tradeOK(state, offer.f, offer.t, offer.g, offer.w)
        && (give.r >= want.r || (give.r >= want.r - 2 && give.price <= want.price))) doTrade(state, offer);
      else offer.st = 'd';
      changed = true;
    }
    return changed;
  }
  if (state.phase === 'sold' && now >= clock.until) {
    state.i++;
    startLot(context, now);
    return true;
  }
  if (state.phase === 'rtm') {
    if (now >= clock.until) {
      const event = state.rtm;
      return rtmAct(context, event.step, ['raise', 'duel'].includes(event.step) ? 0 : false, null, now);
    }
    if (now >= clock.botAt) {
      clock.botAt = Infinity;
      changed = botRtm(context, now);
      if (state.phase !== 'rtm' || clock.botAt !== Infinity) return true;
    }
    return changed;
  }
  if (state.phase === 'live' && !state.paused) {
    if (now >= clock.deadline) {
      hammer(context, now);
      return true;
    }
    if (now >= clock.botAt) {
      const minimum = nextBid(state);
      const summaries = stats(state);
      const player = PLAYERS[state.order[state.i]];
      const eligible = clock.vals.map((value, team) => value >= minimum && state.lead !== team
        && canTake(state, summaries, team, player, minimum) ? team : -1).filter(team => team >= 0);
      if (eligible.length) {
        doBid(context, eligible[Math.floor(Math.random() * eligible.length)], minimum, now);
        return true;
      }
      clock.botAt = now + 600;
      const humans = state.teams.map((entry, team) => entry.pk && team !== state.lead ? team : -1).filter(team => team >= 0);
      if (humans.length && humans.every(team => state.passed.includes(team))) {
        clock.deadline = Math.min(clock.deadline, now + 900);
      }
    }
  }
  if (now - clock.lastB > 1000) {
    clock.lastB = now;
    return true;
  }
  return changed;
}

function stopwatchNow(context, now) {
  const { clock } = context;
  return clock.swOn ? clock.swAcc + Math.max(0, now - clock.swSince) : clock.swAcc;
}

export function clientAuctionState(context, now = Date.now()) {
  const { state, clock } = context;
  state.sw = Math.round(stopwatchNow(context, now));
  state.swRun = clock.swOn ? 1 : 0;
  state.swS = clock.swStarted ? 1 : 0;
  state.openIn = state.phase === 'live'
    ? state.paused ? clock.openRem : Math.max(0, clock.openAt - now)
    : 0;
  state.left = state.phase === 'live'
    ? state.paused ? clock.rem : Math.max(0, clock.deadline - now)
    : ['sold', 'rtm', 'retain', 'trade', 'pick'].includes(state.phase) ? Math.max(0, clock.until - now) : 0;
  const packet = clone(state);
  packet.oi = state.i;
  packet.xi = (state.xi || []).map(list => list.map(index => e36(index, 2)).join(''));
  packet.offers = (state.offers || []).map(({ id, f, t, g, w, st }) => ({ id, f, t, g, w, st }));
  packet.order = state.order.slice(state.i).map(index => e36(index, 2)).join('');
  packet.sold = state.sold.map(([player, team, amount, rtm]) => e36(player, 2)
    + (rtm ? String.fromCharCode(97 + team) : String.fromCharCode(65 + team)) + e36(amount, 3)).join('');
  packet.uns = state.uns.map(index => e36(index, 2)).join('');
  packet.ret = state.ret.map(list => list.map(index => e36(index, 2)).join(''));
  return packet;
}

export function auctionStats(context) {
  return stats(context.state);
}

export function persistableAuction(context, now = Date.now()) {
  return {
    engineVersion: 1,
    engine: clone(context.state),
    clock: clone(context.clock),
    client: clientAuctionState(context, now)
  };
}

export function releaseAuctionPlayer(context, playerId, now = Date.now()) {
  if (!context || context.state.hpk === playerId) return false;
  return freePlayer(context, playerId, now);
}

