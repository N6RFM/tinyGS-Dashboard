# 🛰️ TinyGS Serial Dashboard

*Code written by N6RFM with help from Claude AI*

A live web dashboard for monitoring TinyGS ESP32 ground station serial output on Linux Mint / Ubuntu-based systems.

## What it does

- Connects to your ESP32 via USB serial (auto-detects CP2102, CH340, native USB chips by their actual USB vendor/product ID)
- Displays live LoRa frame data in a web browser, with color-coded terminal output
- Filters by event type (All / JSON / TX / RX / Errors)
- Saves **two** log files per session to disk (see "Log Files" below)
- Lets you browse and view saved log files right from the dashboard (📂 Logs button)
- Extracts and exports parsed JSON telemetry frames separately
- Optional watchdog: hard-resets the board if it stops decoding telemetry or its web panel stops responding (see "Watchdog" below)
- Works from any device on your network, not just the machine it's running on

## Quick Start

```bash
# 1. Get the code: either
#      git clone <this-repo-url> && cd tinyGS-Dashboard
#    or download/extract the zip and open a terminal in that folder
# 2. Run the installer
bash install.sh

# 3. LOG OUT and log back in (required for serial port permissions - the
#    installer adds you to the `dialout` group, which only takes effect
#    on your next login)

# 4. Plug in your ESP32

# 5. Start the server - NOTE: always run this from ~/tinyGS-Dashboard,
#    NOT from wherever you cloned/extracted the repo. See "Where things
#    live" below.
cd ~/tinyGS-Dashboard
source venv/bin/activate
python3 tinygs_server.py

# 6. Open http://localhost:5000 in Firefox/Chrome
```

## Where things live (read this if anything seems missing)

`install.sh` always installs to **`~/tinyGS-Dashboard`**, regardless of what
folder you cloned or extracted the code into or what you renamed it to. If
you cloned to, say, `~/TinyGS_Serial_Dashboard` and later can't find the
venv or the server won't start from that folder - that's why. Everything
(venv, logs, the server script) actually lives in `~/tinyGS-Dashboard`.
Always `cd` there before running anything manually.

**Logs and saved settings live in that same folder.** The server writes
`logs/` and `config.json` (saved WiFi Console IP/password, last USB device)
right next to `tinygs_server.py`, wherever you put it, so one folder holds
everything. Back that folder's `logs/` and `config.json` up if you care about
your logs and credentials. (Versions before the fix for this wrote them to a
fixed `~/tinygs-dashboard/` regardless of install location; if you have an
older setup with data there, copy `logs/` and `config.json` into the folder
you run the server from.)

## Auto-Start on Boot

```bash
sudo bash install_service.sh
```

Then access it anytime at `http://your-mint-ip:5000`. The service uses
`Restart=always`, meaning systemd will immediately relaunch the server if you
kill it manually. **If you want to run a one-off manual instance for
testing while the service is installed, stop the service first:**

```bash
sudo systemctl stop tinygs-dashboard
```
(it'll come back on next boot unless you also `sudo systemctl disable tinygs-dashboard`)

Running both at once causes "device disconnected or multiple access" errors,
since two processes end up fighting over the same serial port.

## Log Files

Every session creates **two** files in `logs/` (next to `tinygs_server.py` - see "Where things live" above), named with
a UTC timestamp:

| File | Contents |
|------|----------|
| `stream_YYYYMMDDTHHMMSSZ.log` | Processed, timestamped, human-readable log - one line per serial line received |
| `raw_YYYYMMDDTHHMMSSZ.bin` | The exact, unprocessed bytes as they came off the wire, written *before* any decoding or line-splitting touches them |

**Timestamp format inside `stream_*.log`:** each line is prefixed with
`[YYYY-MM-DD HH:MM:SS.mmmZ (±HH:MM local)]` - date and time in GMT/UTC (the
trailing `Z` marks it as UTC per ISO 8601 convention), followed by the local
UTC offset *at the moment that line was logged*. This makes log files
directly comparable across sessions/timezones without any guesswork, while
still letting you reconstruct local time by adding the offset algebraically
(e.g. `07:15 UTC` with `-07:00` → `00:15 local`). The offset is computed
fresh per line rather than once per file, so it stays correct even if a
session happens to span a DST transition. (The live browser terminal still
shows local time only, since that's more natural to read in real time while
watching a pass - only the persisted files use UTC.)

The raw file (`raw_*.bin`) is a byte-for-byte capture with **no timestamps
injected** - adding any text to it would break its purpose as a pure
ground-truth copy of the wire data. It exists specifically so you never need
a second program (like `picocom`) to get that ground truth - if you ever
suspect the dashboard is dropping or mangling data, compare it against the
processed `stream_*.log` for the same time window. If the raw file is
complete but the processed one isn't, the bug is in the dashboard's
processing. If the raw file is *also* incomplete, the data was already lost
before it even reached the dashboard (upstream - the ESP32 firmware or the
USB/serial transport itself), and no change to this codebase can fix that.

Exported JSON telemetry (via the "Export JSON" button) is saved separately as
`frames_YYYYMMDDTHHMMSSZ.json`, with each frame's `_receivedAt` field also in
UTC, and a `_source` field (`"serial"` or `"wifi"`) noting which connection
it came from - see "WiFi Console" below.

Browse and view any of these files without leaving the browser via the 📂
**Logs** button in the dashboard toolbar.

## Utility Scripts

**`parse_telemetry.py`** extracts telemetry frames (the 60-byte hex packets)
out of one or more saved WiFi Console logs, tags each with its UTC capture
timestamp, and drops duplicates - useful if you've pulled several
overlapping `stream_*.log` files (e.g. from re-polling before a gap in
coverage) and want one clean, chronological list of unique packets rather
than manually cross-referencing them.

```bash
python3 parse_telemetry.py stream_20260722T120000Z.log
# or across several overlapping logs at once:
python3 parse_telemetry.py stream_*.log
```

Output goes to stdout as `<UTC timestamp>` followed by the packet's hex
bytes on the next line, one frame per blank-line-separated block - pipe or
redirect it if you want it saved:
```bash
python3 parse_telemetry.py stream_*.log > frames.txt
```
Progress/summary info (how many frames found per file, how many duplicates
were dropped) goes to stderr instead, so it won't clutter piped output.

**How duplicates are detected:** by exact UTC timestamp match, not by
comparing packet contents. In the extremely unlikely case that two
genuinely different packets were logged with the identical millisecond
timestamp, the second would be dropped - a narrow theoretical edge case
given real capture timestamps have natural jitter, not something addressed
by this tool as written.

**Note:** this only looks for `[WiFi]`-tagged packet blocks (matching the
WiFi Console's log format specifically) - it won't pick up hex dumps from
plain USB serial logs, which can be truncated by the firmware's Serial
buffer limit anyway (see "Known/Accepted Behavior" below) and so aren't a
reliable source for this kind of complete-frame extraction to begin with.

## File Layout

```
~/tinyGS-Dashboard/
├── tinygs_server.py      # Main server (single file: backend + inline HTML/JS/CSS frontend)
├── parse_telemetry.py    # Standalone utility: extract/dedupe telemetry frames from saved logs
├── requirements.txt      # Python dependencies
├── venv/                 # Python virtual environment (created by install.sh, gitignored)
├── logs/                 # Auto-created (contents gitignored, folder itself tracked via .gitkeep)
│   ├── stream_YYYYMMDDTHHMMSSZ.log    # Processed serial log (GMT timestamps, local offset per line)
│   ├── raw_YYYYMMDDTHHMMSSZ.bin       # Raw unprocessed byte capture (ground truth, no timestamps)
│   └── frames_YYYYMMDDTHHMMSSZ.json   # Exported JSON telemetry frames
├── install.sh             # Installer (creates venv, installs deps, sets up dialout group)
├── install_service.sh     # Optional: installs as a systemd service for auto-start on boot
├── config.json            # WiFi Console credentials, Watchdog settings, remembered device - gitignored (see "Security note" under WiFi Console above)
├── LICENSE                # MIT
└── .gitignore
```

## Dashboard Features

| Feature | Description |
|---------|-------------|
| **Connect/Disconnect** | One-click serial port control |
| **Auto-detect** | Finds CP2102, CH340, native USB ESP32s by USB vendor/product ID - see below |
| **Live meters** | Frames received = radio packets received, not console lines (counted from the firmware's `Packet (N bytes):` line; the same packet seen over USB and WiFi counts once, and the board's replayed saved log at startup is not counted). Restarts at 0 on Connect, Start Polling, a board reboot, and Clear. Plus bytes, JSON objects, uptime |
| **🎨 Theme** | Button cycles five looks for the whole page, including dialogs: **Dark** (default), **Medium** (soft slate gray, between dark and light - easiest on the eyes for long sessions), **Light** (dark text on white), **High contrast dark** (bright text on pure black) and **High contrast light** (pure black text on white with strong borders and dark line colors). Remembered in the browser, so it survives reloads and server restarts. All colors are CSS variables at the top of the page's `<style>` block, so adding or tweaking a theme is a one-block edit |
| **Scrollable console** | Visible scrollbar on the right of the console; the view follows new output only while you're at the bottom, so you can scroll up and read without being pulled back down. The pane draws the newest 1000 lines; older ones are in the log files |
| **Filters** | View All / JSON / TX / RX / Errors only |
| **📂 Logs** | Browse and view any saved log file (processed or raw) without leaving the browser |
| **🌐 WiFi Console** | Polls the ESP32's own local web dashboard over WiFi for guaranteed-complete console text (bypasses the USB serial buffer limit entirely - see below) |
| **🐕 Watchdog** | Hard-resets the board over serial if telemetry goes silent too long, or its web panel stops responding - see below |
| **Export JSON** | Download all parsed telemetry frames as `.json` |
| **Clear** | Reset terminal and counters |
| **📋 Copy / 💾 Save** | Copy the console text to the clipboard, or save it as `tinygs_console_<UTC>.txt`. Both respect the active filter chip and cover up to the last 2000 lines in the browser (not just the newest 1000 drawn on screen); each line is stamped `[YYYY-MM-DD HH:MM:SS.mmmZ (±HH:MM local)]` like the log files. **Save asks which folder**: it remembers your last choice, accepts any path inside your home folder (e.g. `~/Documents/tinygs`, created if missing), never overwrites an existing file, and falls back to a plain browser download if you leave the folder empty. Anything older than 2000 lines is in `logs/stream_*.log`. |
| **Dark theme** | Easy on the eyes for long monitoring sessions |

## Auto-detect

Auto-detect matches connected USB devices by their actual **USB vendor:product
ID** (`10c4:ea60` for Silicon Labs CP2102, `1a86:7523` for CH340, plus
Espressif's own native-USB IDs for boards without a separate bridge chip) -
not by scanning the human-readable description text for words like "CP210x"
or "serial", which is far less reliable.

**FT232 is deliberately excluded**, even though it's a common USB-serial
chip on plenty of other hardware. It isn't actually characteristic of ESP32
dev boards specifically (CP2102/CH340/native-USB dominate that space), and
including it caused a real problem in practice: FT232 is *very* common in
ham radio gear generally - rotor controllers and CAT interfaces frequently
use it - so a station with one of those connected alongside the ESP32 could
have Auto-detect pick the wrong device entirely, non-deterministically,
each time it (re)connected. If you have an FT232-based ESP32 board
specifically (uncommon, but not impossible), select its exact port from the
dropdown instead of relying on Auto-detect.

**If more than one device matches** (e.g. two different CP2102-based
gadgets connected at once), Auto-detect remembers which exact device
actually worked on your last successful connection (saved to
`config.json` next to the server script, same as WiFi Console credentials) and
prefers that one specifically on future attempts, rather than gambling on
whichever one the OS happens to enumerate first. This matters most for the
Watchdog's automatic reconnect-after-reset, which calls Auto-detect
repeatedly in the background with no one watching to correct a wrong guess.

## WiFi Console

USB serial has a hard limitation: the ESP32's own internal Serial transmit
buffer is fixed-size (256 bytes by default), and a high-volume burst (a full
packet hex dump) can exceed it - when that happens, the firmware itself
gracefully truncates its console output with `...` (see "Known/Accepted
Behavior" below). **No actual satellite data is lost when this happens** -
the full packet is captured and sent to the TinyGS network via MQTT
regardless - but the local text preview can be incomplete.

The **🌐 WiFi Console** button polls your ESP32's own local web dashboard
(the same page you'd visit in a browser at its IP address) over WiFi,
reading its complete, untruncated internal log buffer directly - the same
data source that page's own live console uses. This is independent of the
USB serial connection; run either one alone, or both together.

To use it: find your ESP32's local IP (shown on its own web dashboard page,
or check your router), click **🌐 WiFi Console**, enter the IP and your
device's **admin/AP password** (the same one you use to log into its web
config panel), click **Start Polling**.

Enter just the address (e.g. `192.168.113.209`). If you paste the whole
browser address (`http://192.168.113.209/`) the dashboard strips the
`http://` and trailing slash for you; before this was handled, a pasted URL
produced `Cannot connect to host http:80 ... Name or service not known`
(the program was trying to reach a host literally named `http`).

The password is required, not optional - confirmed directly from the
firmware source (`ConfigManager.cpp`: `handleRefreshConsole()` calls
`server.authenticate(...)` and rejects the request entirely if it fails).
Without it, every poll attempt is silently rejected by the device and no
data ever comes through - if you forget it, the WiFi Console panel will
show a 🟡 status with a specific `HTTP 401` error instead of the normal 🟢,
so it's visible rather than silently doing nothing.

### Is any console output lost? (ring buffer limits)

The ESP32 does not stream its console to the WiFi poller; it keeps the most
recent lines in a **fixed 4000-byte ring buffer** (`MAX_LOG_SIZE` in the
firmware's `Logger.cpp`) and the poller reads from it every ~2.3 s. Old
lines are overwritten as new ones arrive - this is the "scrolls off and is
gone" behavior of the device's own web console. A 60-byte packet dump is
roughly 500-600 bytes, so the ring holds about 7 packets' worth.

What that means in practice:

| Situation | Result |
|---|---|
| Normal operation (dashboard polling every 2.3 s) | Nothing lost - far less than 4000 bytes is logged between polls. |
| A single poll fails (WiFi blip) | Nothing lost - the position is not advanced, the next poll fetches it. |
| Dashboard stopped/restarted, device kept running | Ring is replayed on the next start (so you may see repeated lines - `parse_telemetry.py` dedupes frames). Anything that scrolled off while the dashboard was down is gone. |
| Dashboard or WiFi down long enough to log >4000 bytes | Oldest entries lost. **The dashboard now writes a `WiFi console: N console entries lost between id X and Y` warning line** into the terminal and `stream_*.log`. |
| Device reboots / watchdog hard reset / opening the USB port (some boards reset when it opens) | Ring clears; unpolled lines (up to ~2.3 s) are lost. The dashboard recognizes the restart from the entry index going backwards and logs `the board restarted since the last poll`, noting the new boot log was captured in full - rather than a large, meaningless "entries lost" count. |
| Response cut off mid-transfer | Same warning is written. |

The gap warning works by arithmetic on the firmware's own entry index
(1-255, wrapping): it knows how many entries should have arrived between two
polls and flags any shortfall. It cannot recover the lost text - it only
makes the loss visible instead of silent. Check for it with:

    grep -h "console entr" logs/stream_*.log        # run from the install folder

Two limits no dashboard code can fix: lines the firmware itself drops
before they reach the ring (its async log queue holds 30 messages and drops
silently if full), and anything the device logged before the dashboard first
connected and that had already scrolled out of the ring. The full satellite
packets are still sent to the TinyGS network over MQTT independently of all
of this. Use **USB serial and WiFi Console together** for belt and braces:
serial has the byte-exact `raw_*.bin` record, WiFi has the untruncated text.

### Heartbeat: telling "quiet board" from "dashboard not running"

Between satellite passes the board prints almost nothing, so a log with no
new lines could mean either "nothing happened" or "the dashboard stopped,
hung or lost its connection" - and after the fact you could not tell which.
So every 10 minutes the dashboard writes one status line to the terminal and
to `stream_*.log`:

    Heartbeat: serial connected; WiFi polling OK (last good poll 2s ago); 3 packet(s) this session

How to read the log afterwards:

| What you see | What it means |
|---|---|
| Heartbeat lines present, no packets | Capture was running; the board simply heard nothing. |
| Heartbeat lines missing for a stretch | The dashboard itself was not running (stopped, computer asleep, or hung). |
| `WiFi polling STALLED` (shown as a warning) | The dashboard was running but had no successful poll recently - board unreachable, wrong IP/password, or WiFi down. |
| `WiFi polling stopped` | Polling was switched off (Stop Polling, or never started). |

Check with: `grep -h Heartbeat logs/stream_*.log | tail`

**Telling sources apart:** lines from the WiFi poller are tagged with a
cyan **🌐 WiFi** marker in the terminal; USB serial lines have no tag. This
distinction also carries through to exported JSON telemetry - every frame
in `frames_*.json` has a `_source` field (`"serial"` or `"wifi"`) so you can
tell, even after the fact, which connection a given decoded packet came
through.

**Credentials persist across restarts.** Once you've entered your IP and
password successfully, they're saved to `config.json` next to the server script
(permissions locked to owner-only) - a server restart or `git pull` +
upgrade won't make you re-enter them. If WiFi Console was actively polling
when the server last stopped (a crash or restart, not a deliberate "Stop
Polling" click), it **automatically resumes on the next startup**, with no
browser interaction needed at all.

**Security note:** the password is stored in plaintext on disk, protected
only by OS file permissions (`chmod 600`), not encrypted. This is a
deliberate convenience tradeoff intended for a personal, single-user
machine. If that doesn't describe your setup, either don't use this feature
(re-enter the password each session instead) or delete/edit
`config.json` (next to the server script) directly.

## Watchdog

Ground stations left running unattended can occasionally stop decoding
telemetry silently - no crash, no error, the board just stops hearing
passes - and need a power cycle to recover. The **🐕 Watchdog** panel
automates that recovery instead of requiring someone to notice and
manually reset the board.

**Two independent triggers, either one fires a reset:**

1. **No telemetry frame decoded for longer than your configured silence
   timeout.** This is the main, slower-acting check. There's no universally
   correct default - it depends entirely on how often satellites actually
   pass over your station - so set it comfortably past your normal gap
   between passes. A too-short timeout will reset a perfectly healthy,
   just-quiet receiver.
2. **The WiFi Console IP (if you've set one up - see above) stops
   responding for several checks in a row.** This is a faster, stronger
   signal that the board itself has actually hung (its whole network/task
   stack, not just the radio), independent of whether a satellite happens
   to be overhead at that moment. This check requests the same lightweight
   `/cs` endpoint the WiFi Console poller itself uses - an earlier version
   requested the full config dashboard page instead, which is heavy enough
   to generate on the ESP32 (hundreds of inline SVG elements, several
   live-updating tables) that it could reliably exceed the check's timeout
   on a perfectly healthy board. If you ever see resets recurring at a
   suspiciously exact, clockwork interval (as opposed to varying with
   actual conditions), that mismatched-endpoint bug is the first thing to
   suspect - update to the latest version if so.

   **Safeguard against a wrong IP or password:** this check only counts
   toward a reset once the board's web panel has answered successfully at
   the current IP/password at least once since polling started. A panel that
   has *never* answered is almost certainly a stale IP (the board got a new
   DHCP address, or you switched boards) or a wrong password, and resetting
   the board can't fix that - it only interrupts reception. In that case the
   watchdog logs one warning (`...never answered since polling started...`)
   and skips this trigger; fix the IP/password in the WiFi Console dialog
   and it arms itself as soon as the panel responds. The silence-timeout
   trigger above is unaffected.

**How the reset works:** a brief RTS pulse over the already-open serial
connection, with DTR held low throughout - the same technique `esptool`
itself uses for a "hard reset," as opposed to a bootloader/download-mode
entry. This requires an external USB-serial bridge chip (CP2102, CH340,
FT232, etc.) wired to the ESP32's `EN`/`IO0` pins via the standard
auto-reset circuit found on most dev boards; it does **not** work over a
chip's native USB (e.g. some ESP32-S3/C3 boards), since those don't expose
real hardware DTR/RTS control lines to the ESP32's reset circuit the same
way. (Note: this is about what the *reset mechanism* needs electrically,
not about which chips Auto-detect will find automatically - see
"Auto-detect" above. An FT232-based board can still use this reset
feature; you'd just need to select its port manually first.)

**After a reset, the dashboard automatically reconnects** once the board
comes back on USB - even if it re-enumerates under a different
`/dev/ttyUSB*`/`/dev/ttyACM*` path than it had before, since a reboot can
occasionally cause that on a host with other USB-serial devices attached.
It watches for up to 30 seconds; if the board hasn't reappeared by then,
it logs a clear warning rather than silently retrying forever, since at
that point something beyond ordinary USB re-enumeration delay (bad cable,
powered-off hub port, or a reset that didn't actually take) is the more
likely explanation.

**Manual reset:** the same **Reset Board Now** button in the panel works
regardless of whether the automatic watchdog is enabled - useful for
testing that a reset actually works on your specific hardware before
trusting the unattended version, or just as a quick manual power-cycle
button you don't need physical access to the board for.

**Settings persist across restarts**, saved to the same
`config.json` used by WiFi Console (see above) - a
restart or `git pull` + upgrade won't reset your configured timeout back
to default or silently re-disable it if you had it on.

**Off by default.** Turning it on with an untuned timeout risks resetting
a healthy receiver during a normal quiet stretch between passes - enable
it and set the silence timeout from the panel once you know your own
station's typical pass cadence.

## Version Display

The page header shows a small tag with the currently-running server code's
git commit hash (e.g. `a1b2c3d`, or `a1b2c3d-dirty` if there are uncommitted
local changes). Also printed in the server's startup console banner. Use
this to confirm a `git pull` + restart actually picked up your latest
changes - "unknown" means the code isn't running from a git checkout (e.g.
you're running from an extracted zip rather than a clone).

## Known/Accepted Behavior

**The board resets when you click Connect.** On this hardware, opening the
serial port triggers a brief ESP32 reset (`ESP-ROM:esp32s3-...`, `rst:0x1
(POWERON)` boot spam) even with DTR/RTS explicitly held low before opening.
This is a known ESP32 dev-board auto-reset-circuit behavior and doesn't
appear to be fixable purely from the Python/pyserial side - it would need
either a hardware change (some boards have a jumper/resistor to disconnect
EN from the USB-serial chip's control lines) or firmware changes. If it
doesn't bother your workflow, no action needed; this has been left as-is by
design rather than continuing to chase a fix with diminishing returns.

**Long hex-dump lines sometimes show `...` or are missing entirely, and a
"⚠ preview truncated" badge appears next to them.** This is confirmed,
directly from the TinyGS firmware source, to be the ESP32 itself gracefully
truncating its own serial console output when a burst of data (a full
packet dump) doesn't fit in its fixed-size internal Serial buffer at the
current baud rate - see `Log::AddLog()` in the firmware's `Logger.cpp`. It
is **not** a bug in this dashboard, and it is **not** fixable from this
codebase - none of DTR/RTS handling, serial port settings, or read-loop
speed can influence it, since it's governed purely by the ESP32's own
internal buffer state, not by anything the receiving side does.

**Most importantly: no actual satellite data is lost.** The truncation only
affects the human-readable console preview. The full, untruncated packet
bytes are captured and uploaded to the TinyGS network via MQTT completely
independently of this console-printing code path - your station's data on
tinygs.com is complete regardless of what the local serial console shows.

## Troubleshooting

**"No serial ports found"**
- Make sure ESP32 is plugged in
- Check: `ls /dev/ttyUSB* /dev/ttyACM*`
- Run: `sudo usermod -a -G dialout $USER` then log out/in

**"Permission denied" on port**
- Same fix: add to `dialout` group, log out/in

**venv missing / "No such file or directory: venv/bin/activate"**
- You're almost certainly not in `~/tinyGS-Dashboard`. See "Where things live" above.

**"address already in use" on port 5000**
- Something's already listening. Find it: `sudo lsof -i :5000`
- If it's a leftover process: `kill <pid>` (or `kill -9 <pid>` if it won't die)
- If it's the systemd service auto-restarting what you just killed: `sudo systemctl stop tinygs-dashboard`

**"device disconnected or multiple access on port" / connects then immediately errors**
- Something else has the port open. Check: `sudo fuser -v /dev/ttyUSB2` (use your actual port)
- Common culprits found during development on Linux Mint:
  - **ModemManager** auto-probes new USB-serial devices thinking they might be
    cellular modems. Check `systemctl status ModemManager`; if active, add a
    udev rule to make it ignore your board's specific USB vendor/product ID
    (`lsusb` to find it) rather than disabling ModemManager system-wide:
    ```
    # /etc/udev/rules.d/99-mm-ignore-esp32.rules
    ATTRS{idVendor}=="10c4", ATTRS{idProduct}=="ea60", ENV{ID_MM_DEVICE_IGNORE}="1"
    ```
    (the vendor/product shown is for the Silicon Labs CP210x chip - substitute
    your board's actual IDs from `lsusb`), then:
    ```
    sudo udevadm control --reload-rules && sudo udevadm trigger
    ```
    and unplug/replug the board.
  - **brltty** (Braille display support, enabled by default on Mint/Ubuntu)
    similarly auto-probes USB-serial devices. Check `systemctl status brltty`;
    if active and you don't use a Braille display: `sudo systemctl disable brltty`
    (or mask `brltty-udev.service` if it keeps re-triggering via udev).
  - **A leftover terminal program** (`picocom`, `minicom`, Arduino IDE's Serial
    Monitor, PlatformIO's monitor) left open on the same port. `fuser -v` will
    show you the PID; close that program before connecting from the dashboard.
  - **The systemd service AND a manual instance both running** - see the
    "Auto-Start on Boot" section above.

**Auto-detect connects to the wrong device, or fails when it used to work**
- See "Auto-detect" above for how device matching actually works. If you
  have other USB-serial gear connected (rotor controllers, CAT interfaces,
  Arduino boards), check what Auto-detect sees:
  ```
  python3 -c "
  import serial.tools.list_ports
  for p in serial.tools.list_ports.comports():
      print(p.device, p.description, hex(p.vid) if p.vid else None, hex(p.pid) if p.pid else None)
  "
  ```
- If nothing shows a recognized ESP32 vendor/product ID (see "Auto-detect"
  above), select your board's exact port from the dropdown instead.

**Port keeps disconnecting (unrelated to the above)**
- Check USB cable (some cables are power-only, no data lines)
- Try a different USB port (avoid low-power hubs/front-panel headers)

**Data looks truncated / incomplete in the log**
- See "Known/Accepted Behavior" above - this is expected ESP32 firmware
  behavior, not data loss. The `raw_*.bin` capture (see "Log Files" above)
  will show the same truncation, since it's present in the bytes the
  firmware actually sent, not introduced by this dashboard.

**Service won't start**
- Check: `sudo journalctl -u tinygs-dashboard -f`
- Make sure venv exists: `ls ~/tinyGS-Dashboard/venv/bin/python`

## Requirements

- Linux Mint (or any Debian/Ubuntu-based distro)
- Python 3.8+
- ESP32 with TinyGS firmware
- USB cable (data-capable, not power-only)

## License

MIT — see [LICENSE](LICENSE). Hack away.
