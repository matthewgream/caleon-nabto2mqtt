# caleon-nabto2mqtt

The SOREL CALEON heating controller (a CALEONbox with a CALEON S room panel) to MQTT, over Nabto: the uNabto RPC
interface the controller offers on the LAN, the one SOREL's CALEON app uses. Every 30 s it reads the controller's
System Status page (as on the controller: Service values > System Status) - each output's state (181.A HC Pump,
181.B Zone B, ...), the heating circuit's mode and target flow, the inputs - and publishes it; every 5 minutes each
room's temperature, humidity, mode, season, setpoint and vacation; every hour the controller's message log. And it
takes requests over MQTT: those read now, and a room's setpoint, mode (or every room's) and vacation set.

Its sibling [caleon2mqtt](https://github.com/matthewgream/caleon-canbus) reads the controller's CAN bus, passively.
The CAN bus carries the rooms (temperatures, setpoints, modes) but not the outputs, and has no documented way to
change anything; this is the way to change it. A setpoint changed here is changed in the mode the room is in: the
controller keeps a setpoint per mode (regular, eco, turbo, ...), and so remembers it for that mode, as when set in the app.

One of a small family of single-binary *tomqtt daemons (gqgmctomqtt, rtsptomqtt, p1metertomqtt, evoaira100sg3tomqtt,
...) that share a key=value config, `include/` headers (MQTT, config, requests) and a Makefile.

## What it does

- Opens a Nabto session with a self-signed profile, made at the first start in its home (`/var/lib/caleon-nabto2mqtt`):
  the controller takes it on the LAN, with no account. Now and then the library goes by SOREL's relay instead, which
  refuses a self-signed profile: such a call is tried again (it then goes on the LAN).
- Each interval (30 s, on the clock), System Status's pages (`action_2.json` and `information.json`, the menu's own
  queries), parsed: to `<mqtt-topic>/system`, and each output that changed (or each, at the refresh) to
  `<mqtt-topic>/output/<output>`.
- Each rooms-interval (300 s), `room_list.json` and each room's `room_state.json`, read as the app reads them (no step,
  nothing changed): to `<mqtt-topic>/room/<index>` (0-based, as caleon2mqtt's `caleon/room/<index>`).
- At the start and each refresh, the zones: which rooms each zone valve is for, read from the menu (Expert > Settings >
  Zones > each zone > Room, the rooms highlighted; only entered and read, nothing chosen): to `<mqtt-topic>/zones`.
  Each output (`181.B`..`181.I`) then says its `rooms`, and each room its `zones`. The zone keeps a room by its type
  (the icon chosen for it, and its code: CAN's `room_type`), so it follows the room when rooms move up or down the list.
- Each log-interval (3600 s), `message_log.json`: to `<mqtt-topic>/log` when it changed.
- At the start and each refresh (6 h, 00/06/12/18:00 UTC), `versions.json`: to `<mqtt-topic>/device`, and every output
  said again, changed or not.

All retained, each with a `ts`; `<mqtt-topic>/status` is `online`, and `offline` as its will.

`unabto_queries.xml` is the interface for the queries it uses, as the CALEON app defines them.

## Requests

`<mqtt-topic>/request` -> `<mqtt-topic>/response`, the house's huustool protocol (`{"id","op",...}` ->
`{"id","op","ok","result"|"error","ts"}`):

| op | args | |
|---|---|---|
| `ping`, `describe` | | who and where; the ops |
| `refresh` | | read it all now, and publish it |
| `system` | | System Status now |
| `room` | `room` (0..) | a room's state now |
| `log` | | the message log now |
| `zones` | | the zones read now: each output's rooms |
| `setpoint` | `room`, and `tset` (5..30) or `step` (+/- steps of 0.5) | **writes**: a room's setpoint in its current mode, one step at a time (as the app's + and -), read back |
| `mode` | `room` (0.. or `"all"`), `mode` (`regular`, `eco`, `turbo`, `off`) | **writes**: a room's mode, or every room's; read back. Ends a vacation |
| `vacation` | `room` (0.. or `"all"`), `until` (`"YYYY-MM-DD HH:MM"`, local, ahead) | **writes**: a vacation (the app's holiday) until then; read back |

`requests=read` refuses the writes; `requests=none` takes none.

How the controller takes them (tried on it, 2026-12-17, each checked on the CAN bus):

- A mode is a profile: each mode keeps a setpoint for each room, so setting a mode sets the rooms' setpoints, and a
  setpoint changed is kept for the mode the room is in. Its names: `regular`, `eco`, `turbo` (the app's comfort: CAN's 8,
  caleon2mqtt's "comfort"), `off`; another word is ignored.
- A vacation runs until its end, then the room goes back to its mode; while it runs the room reads `mode` "regular",
  `tset` the holiday's (5.0). Setting a mode ends it (it reads "0000-00-00 00:00", then nothing). No vacation reads `""`.
- A room's name is its place in the list ("Room 1", ...): it can't be changed, and a room added or deleted (in the app)
  moves the others. A room gone has its retained `room/<index>` cleared.

```sh
mosquitto_pub -t caleon/nabto/request -m '{"id":"1","op":"setpoint","room":0,"tset":21.5}'
mosquitto_pub -t caleon/nabto/request -m '{"id":"2","op":"mode","room":"all","mode":"eco"}'
mosquitto_pub -t caleon/nabto/request -m '{"id":"3","op":"vacation","room":"all","until":"2026-12-27 18:00"}'
```

## Build

Linux x86-64. The Nabto 4 client library is Nabto's: `make` fetches it (from Nabto's
[nabto-cli](https://github.com/nabto/nabto-cli) release v1.3.0) and its header (from Nabto's
[nabto4-python-wrapper](https://github.com/nabto/nabto4-python-wrapper), at a fixed commit) into `nabto/`, each checked
against its SHA-256, and never commits them.

    make install-dev        # libmosquitto-dev libcjson-dev curl unzip
    make                    # nabto/ fetched and checked, then built
    make test               # run here: the library from nabto/, a profile of its own in nabto/home, debug on

## Install

    make install            # the library -> /usr/local/lib/caleon-nabto2mqtt (its rpath)
                            # the interface -> /usr/local/share/caleon-nabto2mqtt/unabto_queries.xml
                            # the binary -> /usr/local/bin, the config -> /etc/default/caleon-nabto2mqtt (600)
                            # caleon-nabto2mqtt.service (enabled, started; its home in /var/lib/caleon-nabto2mqtt)

The Makefile installs `caleon-nabto2mqtt.<hostname>.cfg` if it exists, otherwise `caleon-nabto2mqtt.cfg`. A host config
names the controller, which takes anyone on its LAN, so it's in `.gitignore`.

## Configuration

A `key=value` file (`--config <file>`); each key is also a `--key value` flag.

| key | default | |
|---|---|---|
| `mqtt-server` | `mqtt://localhost` | broker URL |
| `mqtt-client` | `caleon-nabto2mqtt` | client id (prefix) |
| `mqtt-topic` | `caleon/nabto` | the topics' prefix |
| `mqtt-username`, `mqtt-password` | | the broker's login, if it has one |
| `requests` | `all` | `all`, `read` (setpoint refused), `none` |
| `nabto-device` | | the controller, `<serial>.sorel-connect.net` (empty: the first Nabto device found on the LAN) |
| `nabto-home` | `/var/lib/caleon-nabto2mqtt` | the library's home: the profile, its log (rotated) |
| `nabto-profile` | `caleon-nabto2mqtt` | the self-signed profile's name |
| `nabto-password` | | its private key's password (a key kept here, for a profile made here) |
| `nabto-interface` | `/usr/local/share/caleon-nabto2mqtt/unabto_queries.xml` | the RPC interface |
| `interval` | `30` | seconds between System Status reads (on the clock; min 10) |
| `rooms-interval` | `300` | seconds between the rooms' reads |
| `log-interval` | `3600` | seconds between the message log's reads |
| `refresh` | `21600` | seconds between every output and the device said again |
| `debug` | `false` | log each call |

## Output (MQTT)

| topic | |
|---|---|
| `caleon/nabto/system` | `{ts, time, outdoor, circuits: [{name, mode, target_flow, flow}], inputs: [{input, value, unit, text}], outputs: {"181.A": {label, state, on}, ...}, devices: [{name, subscriber, version}]}` |
| `caleon/nabto/output/<output>` | `{output, label, state, on, rooms: [{room, type}], ts}` - when it changes, and each refresh; `rooms` on a zone's |
| `caleon/nabto/room/<index>` | `{room, name, type, temperature, humidity, mode, season, tset, vacation, zones: ["181.B"], ts}` |
| `caleon/nabto/zones` | `{zones: {"181.B": {zone, rooms: [{room, type, code}]}, ...}, ts}` - at the start, each refresh, and when the rooms move |
| `caleon/nabto/log` | `{entries: [{time, text}], ts}` - when it changes |
| `caleon/nabto/device` | `{device, firmware, nabto, ts}` |
| `caleon/nabto/status` | `online` / `offline` |

## License

CC BY-NC-SA 4.0 (see LICENSE). The Nabto client library and its header are Nabto's, under their terms.
