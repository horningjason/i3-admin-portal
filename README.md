# i3 Admin Portal

A local observability dashboard for **multiple** i3 front-end nodes at
once — any mix of LVF, ECRF, MCS, GCS, MDS, since they all share
`i3-fe-core`'s logging and SIP notifier shape. It does **not** modify or
depend on the internals of `lvf-service` or `i3-fe-core` — it only speaks
the two wire protocols those repos already expose:

1. **LogEvent receiver** (§4.12.3.1.2) — accepts the same `POST {uri}/LogEvents`
   JSON payload an FE's `LoggingClient` sends, and shows every query,
   response, state change, DR, and subscribe log live, attributed to the
   sending node.
2. **Persistent SIP subscriber** (§2.4.1 / §2.4.2), **one instance per
   configured node** — stays SUBSCRIBEd to each node's
   `emergency-ElementState` and `emergency-ServiceState` event packages over
   raw UDP, refreshing before expiry, and shows every NOTIFY live.
3. **Discrepancy Reporting receiver** (§3.7.1) — accepts `POST {uri}/Reports`,
   matching `i3-fe-core`'s `DiscrepancyReporting.submit()` client, and
   acknowledges with a `201 DiscrepancyReportResponse`. Passive receiver
   only: accept, log, acknowledge — no resolution workflow.

All three feeds land on one page (`/`) via Server-Sent Events: a LogEvents
panel and a SIP panel side by side, with a full-width Discrepancy Reports
panel beneath them, a node status strip, click-to-expand raw JSON, and
toggle chips to filter by event kind and by source node.

## Run

```powershell
uv venv
uv pip sync requirements.txt

# Activate it once per shell
.venv\Scripts\Activate.ps1      # Windows PowerShell
source .venv/Scripts/activate   # Windows Git Bash
source .venv/bin/activate       # macOS / Linux

copy .env.example .env
copy nodes.json.example nodes.json    # then edit to your actual nodes
uvicorn app.main:app --reload --port 9100
```

Open `http://localhost:9100`.

**Prerequisites:** [uv](https://docs.astral.sh/uv/). It installs Python 3.14,
the version in `.python-version` and in the `Dockerfile`'s base image; local
and container builds deliberately use the same version. `uv pip` installs
into whichever venv is active (`VIRTUAL_ENV`) in preference to the `.venv` in
the current directory, so deactivate a sibling service's venv first, or pass
`--python .venv`.

**Updating dependencies.** `requirements.in` lists the packages the portal
uses directly, and is the file to edit. `requirements.txt` is generated from it
and pins every package, indirect ones included, for Windows and Linux alike;
do not edit it by hand. After changing `requirements.in`:

```bash
uv pip compile requirements.in --universal --python-version 3.14 -o requirements.txt
uv pip sync requirements.txt
```

Commit both files. The `Dockerfile` installs from `requirements.txt`, so the
image gets exactly the versions tested locally. To take newer versions of
indirect dependencies without changing `requirements.in`, add `--upgrade` to
the compile.

## Run on Windows, next to services on another machine

The lab layout since 2026-12-18: every service runs in Docker on the Mac (i3-deploy), and
the portals (this one and i3-demo-portal) run on the Windows development machine. Three
things differ from running it beside the services:

- **`nodes.json` comes from the Mac.** `uv run i3 dns` (and `i3 up`) in i3-deploy writes
  `~/i3/run/admin-portal/nodes.json`, with each FE as the Mac's address and its
  *published* SIP port. Container names (`child-lvf:5060`) only resolve inside Docker.
- **Listen on the LAN**, not just localhost (`--host 0.0.0.0`): every FE posts LogEvents
  and discrepancy reports to `I3_LOGGING_URI` (i3-deploy's `i3.env`), which is
  `http://<this machine's address>:9100`.
- **Fixed SIP ports and two firewall rules.** NOTIFYs arrive unsolicited, so set
  `PORTAL_SIP_BASE_PORT` (one UDP port per SIP node from there, in file order) and allow
  that range and TCP 9100 in from the Mac.

Replace `<MAC_IP>` and `<MAC_USER>` below with the Mac's LAN address and login name.

🪟 WINDOWS — PowerShell (as Administrator, once)
```powershell
$MacIp = "<MAC_IP>"
New-NetFirewallRule -DisplayName "i3 admin portal (LogEvents, DRs)" -Direction Inbound -Protocol TCP -LocalPort 9100 -RemoteAddress $MacIp -Profile Any -Action Allow
New-NetFirewallRule -DisplayName "i3 admin portal (SIP NOTIFY)" -Direction Inbound -Protocol UDP -LocalPort 5960-5979 -RemoteAddress $MacIp -Profile Any -Action Allow
```

🪟 WINDOWS — PowerShell
```powershell
cd D:\geosos\software\projects\i3-admin-portal
uv venv
uv pip sync --python .venv requirements.txt
$MacIp = "<MAC_IP>"
$MacUser = "<MAC_USER>"
scp "${MacUser}@${MacIp}:i3/run/admin-portal/nodes.json" nodes.json
$env:PORTAL_NODES_FILE = "nodes.json"
$env:PORTAL_SIP_BASE_PORT = "5960"
.venv\Scripts\python -m uvicorn app.main:app --host 0.0.0.0 --port 9100
```

Copy `nodes.json` again and restart the portal whenever `i3 dns` reports it changed.

## Configure nodes (`nodes.json`)

One entry per FE instance you want watched:

```json
{ "name": "lvf-child", "role": "LVF", "sip_host": "192.168.1.10", "sip_port": 5060, "element_id": "lvf-child.nd911.nd.gov" }
```

- `name` / `role` — free text, shown in the dashboard's node strip and
  source filter. `role` groups nodes by FE type (LVF/ECRF/MCS/GCS/MDS/…).
- `sip_host` / `sip_port` — omit both to skip SIP subscription for that
  node (LogEvents attribution still works if `element_id` is set).
- `element_id` — optional. Must match that node's `ElementIdentity.element_id`
  (whatever it stamps into `LogEvent.elementId`). When set, inbound
  LogEvents from that node are attributed to `name`/`role` instead of
  showing the raw elementId with an unknown role.

`PORTAL_NODES_FILE` (default `nodes.json`) picks the config file path.
`PORTAL_SIP_BASE_PORT` (optional) fixes the subscribers' local UDP ports, see above.
Missing/invalid file → no SIP watching, but the LogEvents receiver still
works and attributes by raw `elementId`/`agencyId`.

## Point a node at it

In that node's env (`.env` or docker-compose environment) — the variable
name is LVF's; other FEs built on `i3-fe-core` will have their own but the
target and payload are identical:

```
LVF_LOGGING_SERVICE_URI=http://localhost:9100
```

Posts unsigned JSON today (no JWS signer configured on any node yet — see
LVF's `CLAUDE.md`, `requiredAlgorithms: []`), which this receiver accepts
as-is.

## Point a node's DR endpoint at it

`i3-fe-core`'s `DiscrepancyReporting.submit()` POSTs to `{base_uri}/Reports`,
so point a node's DR endpoint at this portal's base URL the same way as
`LVF_LOGGING_SERVICE_URI` — no `/Reports` suffix, the FE appends it:

```
LVF_DR_ENDPOINT=http://localhost:9100
```

The portal accepts the DR, logs it (attributed by `reportingAgencyName`
against `nodes.json`'s `element_id`, same best-effort matching as LogEvents),
and returns `201` with a minimal `DiscrepancyReportResponse` — no `GET
.../StatusUpdates` or `.../Resolutions` polling, and no resolution is ever
issued back to the reporter.

## Scope

This is a local dev/ops tool: single process, in-memory ring buffer (2000
events), no auth, no persistence across restarts. It exists to make i3 FE
interfaces (logging, SIP notify, and eventually DR/metrics) observable in
one place across a whole node fleet while testing topology, without
touching `lvf-service` or `i3-fe-core`.

## Roadmap

- [x] LogEvent receiver + live feed
- [x] Persistent SIP subscriber (ElementState/ServiceState) + live feed
- [x] Multi-node config, per-node SIP subscriber, source/role attribution + filtering
- [x] Discrepancy Reporting peer (receive reports filed via `LVF_DR_ENDPOINT`)
- [ ] Prometheus `/metrics` scrape + summary tiles per node
