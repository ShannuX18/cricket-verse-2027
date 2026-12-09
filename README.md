# Cricket Verse 2027 — Socket.IO + Supabase

The existing Cricket Verse 2027 interface, themes, animations, player database, auction rules, and hand-cricket experience are retained. The standalone frontend now uses Socket.IO; the bundled PeerJS client and relay have been removed.

## What runs where

- **Auction:** `backend/auction-engine.js` owns room state transitions, bid validation, purse/squad checks, AI bidding, deadlines, timers, unsold players, trades, retentions, RTM, and lineup validation. The browser only renders state and submits actions.
- **Persistence:** the backend stores the engine state and absolute timer deadlines in `cv_rooms.state` after actions and timer transitions. Franchise claims use a row-locked Supabase function so concurrent backend requests cannot assign the same franchise. Open rooms are restored at backend startup.
- **Reconnect and presence:** player IDs are tab-scoped in `sessionStorage`, so separate tabs can join as separate players while refreshes and socket reconnects retain that tab's identity and franchise. The previous profile-wide ID is migrated once. Host recovery keeps using the persisted public host ID after credential verification. Guest disconnects retain active membership for 45 seconds and mark the participant offline without releasing their franchise or auction progress. A quick host refresh has a five-second reconnect grace; an intentional host leave closes the room immediately.
- **Room directory and cleanup:** the public room directory contains valid, open, incomplete rooms and receives live Socket.IO updates. There is no inactivity timeout for rooms. Host disconnection closes the room after the reconnect grace; guest departure never closes it. Offline roster entries are cleaned only for closed rooms after 30 days, and closed room records and auction state remain in Supabase.
- **Host recovery:** use **Resume my room** with the existing room code in the same browser profile. A random host credential is stored in that browser's local storage; only its SHA-256 digest is stored in `cv_rooms.host_id`. A room code alone does not grant host access. Clearing browser storage or switching profiles loses that recovery credential.
- **Hand cricket:** its existing game engine remains in the host browser; its room messages use Socket.IO. Unlike auctions, hand cricket still needs the host page open to advance play.
- **Scaling:** run one backend instance. Franchise claims are row-locked in Supabase, but other auction transitions and timers remain process-local, and Socket.IO room broadcasts are instance-local; multiple backend replicas still need shared coordination and a Socket.IO adapter.

## Project layout

- `frontend/cricket-verse-2027-socket-phase1.html` — existing site with Socket.IO integration.
- `frontend/cv-socket-adapter.js` — source adapter; the same adapter is embedded in the HTML.
- `backend/server.js` — Express, Socket.IO, Supabase persistence and room recovery.
- `backend/auction-engine.js` and `backend/auction-data.json` — server auction engine and extracted existing player/team data.
- `backend/.env.example` — backend environment template.
- `supabase/schema.sql` — room table and atomic franchise-claim function.

## Configure Supabase

1. For a new Supabase project, run `supabase/schema.sql` in the Supabase SQL editor. For an existing project that already has `public.cv_rooms` but is missing franchise selection, run `supabase/migrations/20261209161200_add_atomic_franchise_claim.sql` instead; it installs the atomic claim function without modifying saved auction rows.
2. Copy the project URL and the **service-role** key into `backend/.env`. Keep this secret on the backend only; never put it in frontend code or a public hosting variable.

```env
PORT=3001
FRONTEND_ORIGINS=http://localhost:5500,https://YOUR-VERCEL-DOMAIN.vercel.app
SUPABASE_URL=https://YOUR-PROJECT.supabase.co
SUPABASE_SERVICE_ROLE_KEY=YOUR_PRIVATE_SERVICE_ROLE_KEY
```

The server mediates all room database access. The service-role key must have permission to read and update `public.cv_rooms` and execute `public.claim_auction_franchise`.

## Run and test locally

From `backend`:

```bash
npm install
npm start
```

The backend listens on port 3001 by default. `http://localhost:3001/health` is its health endpoint. Configure the frontend's `CV_SOCKET_URL` (or its `SERVER_URL` fallback) to this backend URL.

Run the backend tests with:

```bash
npm test
```

The integration tests start a local Supabase-compatible stub and exercise Socket.IO room creation/join, host authorization, bid validation, sale and purse accounting, reconnect, host recovery, player kick, and auction progression after the host socket disconnects. They also race continuation claims across backend instances and verify one persisted owner plus the Socket.IO state update. They do **not** substitute for verifying permissions or writes against your actual Supabase project.

## Production deployment (Vercel frontend, Render backend)

The repository includes a Vercel static build (`vercel.json`). It generates `frontend/dist/index.html` from the existing page and injects `window.CV_SOCKET_URL` at the start of `<head>`, before Socket.IO and the embedded adapter load. The build fails unless `CV_SOCKET_URL` is a public HTTPS origin, so production cannot silently fall back to `localhost`.

The Render Blueprint uses `npm ci` and `npm start` from `backend`, sets `NODE_ENV=production`, and prompts for the backend environment values. Production startup rejects missing, non-HTTPS, localhost, or non-exact `FRONTEND_ORIGINS` entries. CORS allows only the configured exact origins for HTTP and Socket.IO.

Required deployment values:

| Platform | Variable | Value |
| --- | --- | --- |
| Vercel (Production build) | `CV_SOCKET_URL` | Public HTTPS origin of the deployed Render backend; no path or trailing slash |
| Render backend | `FRONTEND_ORIGINS` | Exact Vercel production origin, e.g. `https://your-project.vercel.app`; comma-separate additional exact origins |
| Render backend | `SUPABASE_URL` | Supabase project URL |
| Render backend | `SUPABASE_SERVICE_ROLE_KEY` | Private service-role credential; backend only |

Render supplies `PORT`; local development can continue to use the default port 3001 and `http://localhost:5500`. Do not put either Supabase variable in Vercel. The Vercel production origin is not recorded in this repository, so replace the example above with the exact origin shown in the Vercel project before deploying. `CV_SOCKET_URL` is required for every Vercel build; preview builds intentionally fail unless configured. Use a staging backend and explicitly allow its exact preview origin, or avoid preview deployments; do not use a broad wildcard.

Deployment steps:

1. In Vercel, create or select the project with this repository as its root directory (`.`), and confirm its production domain in Project Settings → Domains.
2. Create the Render service from `render.yaml`. Set `FRONTEND_ORIGINS` to that exact Vercel origin, and set `SUPABASE_URL` and `SUPABASE_SERVICE_ROLE_KEY` in Render only.
3. After Render assigns the service URL, set Vercel's Production `CV_SOCKET_URL` to that public HTTPS origin.
4. Deploy the Vercel project. Its configured build command is `node frontend/build.mjs`, with output in `frontend/dist`.
5. Verify the Render `/health` endpoint, then open the Vercel production site and test room creation/joining and multiplayer actions. The backend must remain a single instance until shared locking and a shared Socket.IO adapter are configured.

No deployment was run as part of this preparation.

Other deployment notes:

- The current browser-level host credential is not recoverable from a room code on another browser. Existing rooms created before host credentials were introduced cannot be securely resumed; their old host ID was not a secret.
- Real Supabase persistence must be verified with the configured service-role credential. A database permission error means the backend is not fully configured, even if the local integration tests pass.
