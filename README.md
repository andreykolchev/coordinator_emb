# ESP32 Coordinator

ESP32 process coordinator. The ESP32 runs its own WiFi access point, executes JSON-defined processes, and dispatches tasks over WebSocket to Raspberry Pi Zero workers. A browser dashboard starts/stops processes and shows live status.

![Coordinator system interaction](_doc/system-interaction-diagram.png)

- **Coordinator** (`src/`) — PlatformIO, Arduino framework, `esp32dev`.
- **Worker** (`_doc/worker/worker.py`) — Python worker that registers its capabilities and executes tasks.
- **Dashboard** — join the `ESP32-Process-Network` WiFi and open http://192.168.4.1 (WebSocket on port 81). Settings in `src/config.h`.

## Files on the ESP32

The process definition and the dashboard page live in the `data/` folder and are stored in the ESP32's flash filesystem (LittleFS):

- `data/process.json` — the process the coordinator runs, parsed at boot.
- `data/index.html` — the dashboard page served at `/`.

Changing either file does not require rebuilding the firmware. After editing, upload the filesystem and restart the board.

## Build and flash

```bash
pio run -t uploadfs   # copy data/ to the ESP32's flash filesystem
pio run -t upload    # build and flash the firmware
```

Run `uploadfs` at least once before the first boot;

![Dashboard](_doc/dashboard.png)
