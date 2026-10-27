# TURN probe

Manual check that a real browser accepts what `TurnAllocation` answers (the "TURN smuggling"
work). It needs no SFU running: a throwaway listener (`../turn_probe.rs`) wraps a
`TurnAllocation` per TCP connection and logs every message.

## Quick use

1. Start the listener: `cargo test -p o-sfu-core --lib turn_probe_listener -- --ignored --nocapture`
   and wait for `listening on ...`.
2. Open `index.html` in Chrome, keep the defaults, click **Run**. This is the **Allocate**
   scenario: the browser asks the listener for a relay address. Expect PASS.
3. Switch the scenario to **Connect** and click **Run** again. Two peers in the page try to
   talk, peer A through the listener. The checklist shows how far they got, and the listener
   log shows which TURN messages the browser sent.

Details below.

## What it proves

A peer set to `TURN` can only produce candidates by allocating on the TURN server. A
`typ relay` candidate carrying the address invented by the server means the browser
accepted the Allocate response.

Known result (Chrome 152), each variant tested on its own:

| First reply to an Allocate without credentials | Result |
|---|---|
| Plain success, no integrity | Rejected: the browser re-sends Allocate until it gives up |
| Success signed with the long-term key, no 401 | Rejected, same retry loop |
| 401 with REALM and NONCE, then a signed success | Accepted, relay candidate gathered |

The signature uses the long-term key `MD5(user:realm:password)`. The browser sends no
credentials until it is challenged, so the 401 round trip is required.

## Run

1. Start the listener (from the repo root). It answers for `TURN_PROBE_SECS` seconds
   (default 60) on `127.0.0.1:TURN_PROBE_PORT` (default 3479), and prints every STUN message
   it receives and sends to stderr:

   `cargo test -p o-sfu-core --lib turn_probe_listener -- --ignored --nocapture`

   The first run compiles, wait for the `listening on ...` line before opening the page.

   The listener panics on bind if the port is taken. Check that first: a listener from a
   previous run that is still alive keeps answering with its own code, and will give a
   misleading result. Wait for it to expire (`TURN_PROBE_SECS`) before starting another.

2. Open `index.html` in Chrome (a `file://` URL works), pick the settings and click **Run**.
   The credentials must match the listener (user `u`, password `p`, realm `r`).

3. Read the verdict and the checklist at the top of the page, then the listener log.

## Settings

| Field | Meaning |
|---|---|
| host, port, transport | TURN server URL, `turn:<host>:<port>?transport=<transport>`. The listener only speaks TCP. |
| user, password | TURN credentials. |
| scenario | `allocate`: peer A alone asks for a relay address. `connect`: peer A connects to peer B, both in the page, and sends a data channel message that B echoes. |
| peer A / peer B | Which addresses the peer may use. `TURN`: only the relay address from the server (query value `relay`). `Direct`: local addresses only, no server (`host`). Peer B is only used by `connect`. |
| timeout (s) | How long the scenario may take before the verdict. |

Every field can be preset from the query string by its name, and `auto` runs on load, e.g.
`index.html?scenario=connect&peerA=relay&peerB=host&secs=15&auto`.

## Reading the output

Page:
- **Verdict**: PASS when every checklist step was reached, otherwise the step it is stuck at.
- **Checklist**: the steps of the scenario in plain words, with the time each one was
  reached. The WebRTC term of each step is in a comment next to `STEPS` in `index.html`.
- **Candidates**: every candidate of every peer.
- **Timeline**: ms since Run, with gathering/ICE/signaling state changes, every candidate,
  every `icecandidateerror`, and at the end the browser's own stats: local candidates and
  candidate pairs with their request and response counts.

ICE error codes: 701 = server unreachable, 401/438 = authentication problem.

Listener log (terminal):
- `STUN Allocate Request` repeated many times with the same client: the browser is
  rejecting the reply. Compare the reply sizes to see which one it got.
- `STUN ignored`: `TurnAllocation` does not handle that message yet.
- `closed by peer` right after a reply: the browser gave up on it.

For a second view, open `chrome://webrtc-internals` before clicking Run and look at the
ICE candidate grid and the event log of the peer connection.

## Connect and mDNS

Chrome hides host addresses behind a random `.local` name. Peer A then has to resolve it
over mDNS before it can ask the TURN server for a permission, which may fail on a machine
without an mDNS responder (the timeline warns when a candidate is a `.local` name). To get
real addresses, start Chrome with `--disable-features=WebRtcHideLocalIpsWithMdns`.

## Current state (Chrome 156 headless)

- `allocate` with peer A `TURN`: PASS. The page closes the peer at the end, so the log
  also shows the Refresh with LIFETIME 0 that deletes the allocation.
- `connect` with peer A `TURN`, peer B `Direct`: stuck at "A reached B".
  Expected, since the listener relays nothing. After the Allocate, Chrome sends a
  CreatePermission for peer B's address (retransmitted while unanswered), and its
  connectivity checks as Send indications without waiting for the permission. No
  ChannelBind is sent while the CreatePermission stays unanswered.
