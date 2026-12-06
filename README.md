# VICE CITY DRIFT — online server
Node.js server (ws) that serves the game page (`public/index.html`), accounts, chat, PvP and the RP economy.

* Deploy on Render: `render.yaml` (free plan, accounts restored from a signed copy kept in each player's browser) or `render.paid.yaml` (Starter + persistent disk).
* Local run: `npm install && node server.js` then open http://localhost:8080
* Env: `PORT`, `DATA_DIR`, `TRUST_PROXY`, `VAULT_SECRET`, `SERVER_NAME`, `MAX_PLAYERS`, `ALLOW_REGISTER`, `ADMINS`.
* Admin: set `ADMIN_CODE` (>= 8 chars) in the service's Environment tab, then type `/admin <code>` in the in-game chat. Never commit the code to the repo.
* The account named `admin` (env `ADMIN_LOGIN_NAMES`, default `admin`) that logs in with a password equal to `ADMIN_CODE` is admin straight away; other names with the same password are not. The name `admin` is reserved: it can only be registered with that password.
* Admin spawn: the 🚗 tab (or `/spawn <model>`, e.g. `/spawn ratel`) spawns any vehicle in the game next to the admin, including the military ones (Willys, GAZ Tiger, APC, Ratel, HEMTT); the server checks admin rights, max 12 spawned cars alive.
* Admin panel: tap **Alt** in-game (holding Alt still slow-walks). The 🎁 tab gives money / items / cars / weapons and rolls gacha boxes for online players (`/givemoney`, `/giveitem`, `/givecar`, `/giveweapon`, `/gacha`).
* Weapon reset: `/clearguns` (admin) or env `WEAPON_EPOCH=<n>` removes all weapons from every account (also from old vault copies).
* Sessions are stateless signed tokens (HMAC keyed from `VAULT_SECRET`): keep `VAULT_SECRET` constant and players who stay on the page reconnect automatically after Render restarts/sleeps, without logging in again. The client retries for ~3 minutes with back-off.
* Graphics: quality defaults to **Auto** (steps down High → Medium → Low → 80% → 65% resolution → shadows off when FPS stays under ~34 for ~4 s, two steps at once below ~12 FPS; never steps back up). The ground, trees and lamps are drawn in culled tiles and people behind the camera / far away are skipped, which cuts the triangles per frame by roughly 35-60%.. Pause menu / phone ⚙ also have FOV, invert-Y, music/SFX volume and an FPS counter.
* Phone (press K): friends list, private SMS with history and offline delivery, location cards (own or another online player's position, tap to navigate) and **voice calls** — microphone audio is G.711 µ-law frames relayed over the game WebSocket (no WebRTC/TURN needed). Needs https (or localhost) for the microphone. Keys during a call: Y answer · X hang up · Z mute. SMS history lives in `accounts.json` (lost on hosts with an ephemeral disk); friends/blocked are also kept in the signed vault copy.
* Cars: the generic sedan / suv / van / taxi / police / muscle / sports classes use the low-poly bodies of "Ultimate Low-Poly Car Pack 3" (7 models); the body is picked from the paint colour so every client shows the same one with no extra network data, and these light models are exempt from the 5-heavy-model cap.

### Credits
* "Ultimate Low-Poly Car Pack 3" by ProbablyNotG — https://sketchfab.com/3d-models/ultimate-low-poly-car-pack-3-abbedf178cfa4d388af36b953c23c030 — licensed under CC-BY 4.0 (https://creativecommons.org/licenses/by/4.0/). Changes: split into body + four wheels, front axis/ground aligned, materials renamed, paint made recolourable, taxi sign and police livery added.
* Other car/military models are credited on the game's title screen.
