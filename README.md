# NTv2 — Universal GVG K-Frame CPL Bridge (`V100`)

A Python WebSocket-to-UDP bridge for Grass Valley (GVG) K-Frame video switchers (compatible with firmware `14.7.1` – `20.1.1`). It implements the full GVG UDP handshake, dynamic port negotiation, heartbeat supervision, and real-time TCP ETP tally parsing.
Serial 422 Editor mode is for future implementation.
---

## Features

* **Full GVG UDP Session State Machine**: Executes the two-stage UDP handshake (`5000` / `5001` port announcement -> dynamic comms port), suite selection (`Suite 1`–`4`), packet acknowledgments, and 1-second heartbeat keep-alives with automatic exponential back-off reconnection.
* **5 M/E Bus Support**: Controls and monitors `ME1` (`0`), `ME2` (`1`), `ME3` (`2`), `PGM` (`3`), and `ME4` (`4`).
* **Switcher Control**:
  * **Crosspoints**: Route sources (`1–809`) to A (`pgm`) and B (`pvw`) buses.
  * **Transitions**: Trigger `CUT` and `AUTO` transitions per M/E.
  * **AUX Routing**: Direct source takes on AUX buses `1–48`.
  * **Transition & Keyer Rates**: Set durations in seconds (`0–99s`) or frames (auto-converted via `--fps`).
  * **Keyers**: Turn keyers `1–8` on/off per M/E.
  * **Macro Playback**: Queued execution of macros `1–999` with frame acknowledgment tracking.
* **Dual Real-Time Feedback**:
  * **TCP ETP Tally (`Port 2012`)**: Streams live XML tally updates (`VPEInputContribution` / `VPEOutputContribution`) to resolve actual on-air `PGM` and `PVW` sources.
  * **UDP ME-Bus Subscriptions**: Subscribes directly to A/B bus states across all 5 M/E addresses.
* **Safe Dry-Run Mode**: Runs without `--live` by default to validate JSON payloads and log commands without transmitting packets to the switcher.

---

## Running

Use `CONNECT100.bat` to start the bridge in live mode; it asks for the frame IP, software version, suite, FPS and panel name. `DRY-RUN100.bat` starts it without `--live`, so commands are logged but not sent.

On the GVG frame, add the IP of the bridge machine in two places: under the node control panel, and as the IP port for tally.

To change other options, edit the `python GVG_CPL_V100.py ...` line in `CONNECT100.bat`.

| Flag | Default | Description |
|---|---|---|
| `--ip` | `127.0.0.1` | IP address or hostname of the GVG K-Frame. |
| `--suite` | `1` | Target switcher suite (1, 2, 3 or 4). |
| `--ws-host` | `0.0.0.0` | Local WebSocket bind address. |
| `--ws-port` | `8765` | Local WebSocket bind port. |
| `--live` | off | Enable live UDP/TCP communication with the frame (omit for dry-run). |
| `--name` | `NTv2` | Base panel name shown in K-Frame connections (`<name> - Suite N`, max 24 ASCII chars). |
| `--ports` | auto | Override local UDP MAIN:LISTENER ports per suite, e.g. `1=6130:6131,2=6132:6133`. Defaults to 6130/6131 for suite 1, +2 per suite. |
| `--fps` | `30` | Frame rate used to convert `"frames": n` rates to seconds (e.g. 23.976, 24, 25, 29.97, 30, 50, 59.94, 60). |
| `--version` | `20.1.1` | Software version announced to the frame; set it to match your frame. |
| `--no-aux-sub` | off | Don't subscribe to the AUX buses (the UI then only shows the last AUX route it sent). |
| `--aux-sub-pid` | `0x104A` | Parameter ID used for the AUX subscriptions. |
| `--log-rx` | off | Log every inbound data packet from the frame (hex). |
| `--log-file` | none | Also write the log to this file, e.g. `aux_capture.log`. |

Ask Nava if you are lost. My recommendation is to give `GVG_CPL_V100.py` to your preferred AI assistant and have it build a custom web UI for your needs; the supported actions are documented at the top of the file.

## EDL export (CMX3600)

The web UI can log the program output of one M/E and export it as a CMX3600 `.edl` for Avid Media Composer or Adobe Premiere Pro. The controls are in the **EDL Recorder** panel at the bottom of the **IP CPL CONTROL** tab, with a shortcut (**EDL M/E** + **START EDL**) next to **TARGET M/E** above the crosspoint buttons.

1. Choose the **Record M/E** (M/E 1–4, PGM/PST, or *Follow TARGET M/E*). You can change it while recording: the EDL continues with the new M/E's program from that point.
2. Choose the **timecode source**: LTC input (turn on **LTC IN**; the EDL uses the LTC format), time of day from the PC clock, or elapsed time from a start timecode. Set the **EDL frame rate** to match your recordings (23.976 to 60, drop or non-drop frame).
3. Press **START EDL**, switch the show, then **STOP EDL** and **EXPORT .EDL**.

What gets logged:
* Switches from the UI (PGM buttons, TAKE, AUTO TRANS, cue list takes) and, with `--live`, program changes reported by the frame's tally, so cuts made on the physical panel are logged too.
* AUTO TRANS from the UI becomes a dissolve at the M/E's TRANS RATE. Transitions done on the frame's own panel are logged as cuts.
* Reel names are the source names from **CONFIGURE SOURCE NAMES**, reduced to 8 letters/digits (e.g. `CAM 12` → `CAM12`). The full name is kept as a `* FROM CLIP NAME:` comment. Source timecode equals record timecode, so the EDL relinks to ISO recordings of each source that share the show timecode: name the ISO clips' reels/tapes to match.

## Requirements

* Python 3.9+
* `websockets` library:
  ```bash
  pip install websockets
  ```
