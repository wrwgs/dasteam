# Fan control

`dasteam-fand` is an optional service that watches and controls the fans of one Linux machine: quiet, without sudden boosts, and at full speed whenever something is wrong. It runs as root, by itself: one Python file, standard library only, that shares no code with the rest of DasTeam and runs from its own installed copy, so a change of the checkout cannot stop it. Nothing listens on the network. Without the service nothing else in DasTeam changes.

It needs a sensor chip whose `pwmN` files under `/sys/class/hwmon` accept writes. Where none does, the same service only monitors: it reports temperature, speeds and alerts, and refuses control requests. macOS and containers have no such files.

## Commands

On the machine itself, as root or a member of the group in the service's config:

```bash
dasteam fans status                          # temperature, duty and speed of each fan, profile, alerts
dasteam fans profile balanced                # quiet, balanced, cool, your own, or firmware
dasteam fans curve quiet 45:35 65:40 80:55 84:78 87:100
dasteam fans hold fan1 60 5m                 # a fixed duty for a time, then the curve again; 0 ends it
```

`firmware` hands the fans back to the board. A profile or curve set this way lasts until the service restarts; to keep it, write it in the config. `dasteam --json fans status` prints the whole state.

## Install

The machine's owner does this, at a time when the noise of a fan test is acceptable.

1. `dasteam install fans` prints the `sudo` command that installs the program (`/usr/local/sbin/dasteam-fand`) and its systemd unit. Run that command. It needs `/usr/bin/python3` 3.11 or newer. It does not start the service.
   **If another service controls the fans now, name its unit:** `dasteam install fans --replaces UNIT` (more than once for several). The install then stops and disables it, because two programs that write one fan disturb each other. From then until step 4 the fans stay at the duty that unit left, so check that it is a safe one.
2. `dasteam fans probe` lists the sensor chips and finds which fan belongs to which pwm. **It is audible:** it sets one fan at a time to half speed and then to full speed, 6 seconds each, and puts it back. It starts only on a cool CPU (under 65 °C) and ends if the CPU gets to 80 °C. It writes `/etc/dasteam/fans.toml`; if that file exists it only prints what it found. Graphics cards are never touched.
3. Read the config, above all each fan's `floor`.
4. `sudo systemctl enable --now dasteam-fand`, then `dasteam fans status`. The log is `journalctl -u dasteam-fand`.

After an upgrade of DasTeam, install again and run `sudo systemctl restart dasteam-fand`. To remove it: `sudo systemctl disable --now dasteam-fand`, then delete the program, the unit and `/etc/dasteam/fans.toml`.

## Config

`/etc/dasteam/fans.toml` must belong to root and be writable by root alone; the service refuses any other file, an unknown key, and a value out of range, and says which.

```toml
profile = "quiet"        # at start

[socket]
path = "/run/dasteam-fand.sock"
group = "staff"          # who may use it; without this only root

[temperature]
chip = "k10temp"         # the driver's name; hwmonN numbers change from boot to boot
label = "Tctl"           # or input = N, for tempN_input

[limits]
hot_c = 88               # full speed from here on
hold_max_s = 600         # the longest hold

[[channels]]
name = "cpu"
chip = "nct6798"
# device = "nct6775.656" # only when two chips have the same name
pwm = 1                  # pwm1
fan = 1                  # fan1_input, its tachometer
floor = 35               # percent; never slower
firmware_mode = 5        # pwm1_enable under the board's control; default: as found at start

[[channels]]
name = "chipset"         # no pwm: watched only
chip = "asusec"
fan = 1

[profiles]               # [CPU temperature in °C, duty in percent]
quiet = [[45, 35], [65, 40], [80, 55], [84, 78], [87, 100]]
```

- **`floor`** is the lowest duty at which the fan surely turns. No profile, curve or hold goes below it.
- **`firmware_mode`** matters when the fan is already in manual mode (`pwmN_enable` is 1) when the service first starts: the board's mode cannot be read then. Without it such a fan stays at full speed when the service ends, and the `firmware` profile is refused.

## How the duty is chosen

Every 2 seconds:

1. **Smoothing.** The curve is read at the mean CPU temperature of the last 30 s, so a spike of a few seconds moves nothing.
2. **Curve.** Linear between the profile's points, constant outside them.
3. **Hysteresis.** The duty follows a rise at once, and a fall only after the smoothed temperature has been 4 °C under the one that raised it for 30 s.
4. **Slew limit.** At most 2 % per second up and 1 % per second down: a ramp, never a jump.

### Profiles

`quiet`, `balanced` and `cool` are built in; the config can change them and add others. `quiet` rests on how a desktop CPU behaves: under load it raises its clock until it sits at 70 to 80 °C at almost any fan speed, so more air in that range buys noise and few degrees. The points: up to 45 °C (idle) the floor; to 65 °C hardly more, since a machine only passes through that range; to 80 °C the working range, at about half duty; from there steeply up, to full speed at 87 °C, just before `hot_c`, so that the hot rule is seldom needed. Tune it on your machine with `dasteam fans curve` while watching the dashboard's temperature and fan curves.

## Safety rules

They override every profile and hold, `firmware` included, without smoothing or ramp:

| Rule | When | What |
|---|---|---|
| Hot | the CPU temperature (not smoothed) reaches `hot_c` | full speed until 60 s after the last such reading |
| Blind | the temperature cannot be read, or is not between 1 and 120 °C | full speed |
| Stall | a fan reads 0 rpm for 10 s while its duty is above its floor | full speed on that fan, until it has turned for 60 s |
| Floor | always | no duty below the channel's floor |
| Exit | the service ends in any way | full speed, then the board's own mode |

`hot_c`, the floors and `hold_max_s` are in the root-owned config only. A request on the socket is clamped to them and cannot change them.

A write that fails (a driver error, a file that became read-only) is an alert for that fan; the other fans are controlled as before, and the write is tried again at every step. If another program changes a fan that the service controls, the service sets it again and raises an alert. A fan already in manual mode at the first start, set by something unknown, is logged.

**The exit rule.** Full speed in manual mode comes first, then the board's mode, because a board does not always resume control when its mode is written; if the mode does not read back, the fan stays at full speed. The service does this when it stops or fails. If it cannot (it was killed, or its loop hung for 10 s and systemd's watchdog ended it), systemd runs `dasteam-fand release`, which does the same from the modes saved at start. A config that is refused also ends this way: with nothing saved and no usable config, every writable pwm in manual mode goes to full speed. So a loud machine after a change means: read `journalctl -u dasteam-fand`.

## The socket

One JSON object per line on `/run/dasteam-fand.sock`, one line back, with `"ok": true` or `"ok": false` and `error`.

| Request | Effect |
|---|---|
| `{"cmd": "status"}` | per channel duty, pwm, rpm, mode and floor; temperature raw and smoothed; profile; alerts; the last safety event |
| `{"cmd": "profile", "name": "quiet"}` | switch the profile |
| `{"cmd": "curve", "profile": "quiet", "points": [[45, 35], [87, 100]]}` | replace a profile's points; answers with the clamped ones |
| `{"cmd": "hold", "channel": "cpu", "duty": 60, "seconds": 300}` | a fixed duty for a time; 0 seconds ends it |

## Not verified

The tests run on a tree of ordinary files, never on a real chip. Still to be seen on hardware:

- whether a board resumes control when its saved mode is written (hence full speed first);
- which temperature a board's own curve follows, so `firmware` may behave differently from before;
- the systemd unit's watchdog and `ExecStopPost=` on a machine, and the probe with real fans;
- a sensor that is stuck at a plausible value is not detected.
