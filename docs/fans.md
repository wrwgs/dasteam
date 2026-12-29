# Fan control

`dasteam-fand` is an optional service that watches and controls the fans of one Linux machine: quiet, without sudden boosts, and at full speed whenever something is wrong. It runs as root, by itself: one Python file, standard library only, that shares no code with the rest of DasTeam and runs from its own installed copy, so a change of the checkout cannot stop it. Nothing listens on the network. Without the service nothing else in DasTeam changes.

It needs a sensor chip whose `pwmN` files under `/sys/class/hwmon` accept writes. Where none does, the same service only monitors: it reports temperature, speeds and alerts, and refuses control requests. macOS and containers have no such files.

## Commands

On the machine itself, as root or a member of the group in the service's config:

```bash
dasteam fans status                          # temperature, duty and speed of each fan, profile, when the hot rule acts, alerts
dasteam fans profile balanced                # quiet, balanced, cool, your own, or firmware
dasteam fans curve quiet 45:35 65:40 80:55 84:78 87:100
dasteam fans hold fan1 60 5m                 # a fixed duty for a time, then the curve again; 0 ends it
```

`firmware` hands the fans back to the board. A profile or curve set this way lasts until the service restarts; to keep it, write it in the config, or set it [from another machine](#from-other-machines). `dasteam --json fans status` prints the whole state. When the service does not run, each command says so and how to start it: `sudo systemctl enable --now dasteam-fand`.

If the service's config names another socket, set `DASTEAM_FAN_SOCKET` to it for the worker and the command.

## From other machines

A machine that runs a queue worker shows its fans to the team and takes a setting from it. The service itself is still reached only through its socket: the worker, an ordinary user in the socket's group, reads and writes there.

```bash
dasteam fans --host box status                 # as box's worker last reported it
dasteam fans --host box profile quiet          # for good: also after a restart of the service
dasteam fans --host box curve quiet 45:35 65:40 80:55 84:78 87:100
dasteam fans --host box clear                  # withdraw the team's setting; without --host: this machine's
```

- **The setting** is one value per machine in the store: a profile, and points for any of its profiles. The store refuses a machine without the service or one that only monitors, a profile the machine does not have, and points that are no curve. The machine's own limits stay with its service, which clamps to them.
- **The worker applies it** on its next heartbeat, when it differs from what the service reports, and again after the service restarted. It reads the setting from the store at most every 10 seconds (the heartbeat is about 2), so a change, or a clear, takes up to 10 seconds to take effect; a service that restarts in between gets the setting read last. So once the team has set a profile, `dasteam fans profile` on the machine itself changes it for a few seconds only. What the service refuses is in the status as "not in effect", with the reason.
- **`clear`** withdraws the team's setting of the machine (of this one, without `--host`; the store refuses a machine nobody knows, and clearing where there is no setting does nothing). Its worker then applies nothing and does not apply the last profile again: what the config says and what is run on the machine with `dasteam fans` hold again, and the worker no longer undoes them. It does not reset the service: the service keeps the profile it has until someone changes it or it restarts, when it returns to the config's profile. `status` then says "no team setting". A renamed machine's setting moves with it, so a clear names the new name.
- **`hold` and `probe`** work on the machine itself only.
- **The state** the worker publishes with its own (`fans`): the service's status with the names of the profiles, `wanted` (the set profile), `curves` (the points in effect of the curves set) and `refused`. A machine whose config exists but whose service does not run has `{"running": false}`; one without the service has none, and nothing else there changes.

### Dashboard

The [machine's details](dashboard.md#the-machines-card) draw the duty of each fan under its speed, on the same time axis. Below are the profiles, with the set one marked; with `[web] as` set, a click on another sets it, and a line says so until the service has it. Alerts in effect are in red; when none is, the last safety event is shown with its age.

### Alerts

The monitor raises two [alerts](monitor.md#alerts), once each until the condition is over: `fan_safety` for a [safety rule](#safety-rules) in effect (hot, blind, stall, a duty that cannot be set) and `fan_service_down` when the config is there and the service has not run for a minute. A machine whose worker does not report keeps its open alerts as they are.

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
hot_c = 88               # full speed when the CPU stays here or above ...
hot_after_s = 10         # ... this long; 0 to 60, 0: at the first reading, without a ramp
critical_over_c = 5      # full speed at once this far above hot_c; 1 to 15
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
- **`firmware_mode`** matters when the fan is already in manual mode (`pwmN_enable` is 1) when the service first starts: the board's mode cannot be read then. Without it such a fan stays at full speed when the service ends, and the `firmware` profile is refused. To find the value, look at the same chip's other outputs: the `pwmN_enable` of one that is still under the board's control shows the board's mode.

## How the duty is chosen

Every 2 seconds:

1. **Smoothing.** The curve is read at the mean CPU temperature of the last 30 s, so a spike of a few seconds moves nothing.
2. **Curve.** Linear between the profile's points, constant outside them.
3. **Hysteresis.** The duty follows a rise at once, and a fall only after the smoothed temperature has been 4 °C under the one that raised it for 30 s.
4. **Slew limit.** At most 2 % per second up and 1 % per second down: a ramp, never a jump.

### Profiles

`quiet`, `balanced` and `cool` are built in; the config can change them and add others. `quiet` rests on how a desktop CPU behaves: under load it raises its clock until it sits at 70 to 80 °C at almost any fan speed, so more air in that range buys noise and few degrees. The points: up to 45 °C (idle) the floor; to 65 °C hardly more, since a machine only passes through that range; to 80 °C the working range, at about half duty; from there steeply up, to full speed at 87 °C, just before `hot_c`, so that the hot rule is seldom needed. Tune it on your machine with `dasteam fans curve` while watching the dashboard's temperature and fan curves.

## Safety rules

They override every profile and hold, `firmware` included. They use the temperature as read, not the smoothed one, and all but `Hot` set full speed at once, without a ramp:

| Rule | When | What |
|---|---|---|
| Hot | every reading for `hot_after_s` (10 s) is at `hot_c` or above; one reading below it starts the count again | up to full speed at 5 % per second, there until 60 s after the last hot reading, then down by the ordinary slew limit |
| Critical | one reading is `critical_over_c` (5 °C) or more above `hot_c` | full speed at once, until 60 s after the last critical or hot reading |
| Blind | the temperature cannot be read, or is not between 1 and 120 °C | full speed |
| Stall | a fan reads 0 rpm for 10 s while its duty is above its floor | full speed on that fan, until it has turned for 60 s |
| Floor | always | no duty below the channel's floor |
| Exit | the service ends in any way | full speed, then the board's own mode |

The hot rule is a backstop: a CPU lowers its own clock at its own maximum, and a build brings single readings near `hot_c` that say nothing about the cooling. So a short peak changes nothing, and a CPU that stays hot gets a ramp instead of a burst. A short peak does not extend the 60 s either: only a reading that ends `hot_after_s` at `hot_c` or above does, or a critical one. With `hot_after_s = 0` the first reading at `hot_c` sets full speed at once. Both rules raise the alert `hot`.

`hot_c`, `hot_after_s`, `critical_over_c`, the floors and `hold_max_s` are in the root-owned config only. A request on the socket is clamped to them and cannot change them.

A write that fails (a driver error, a file that became read-only) is an alert for that fan; the other fans are controlled as before, and the write is tried again at every step. If another program changes a fan that the service controls, the service sets it again and raises an alert, whose detail has the values it saw (`mode`, `pwm_read` and `accepted`: the mode register, the duty read back, and the duty read back right after the service's last write), so that a false positive can be told from a real writer in the journal. `mode=0` with the duty at 255 is not another program when the service itself set 255: the kernel's `nct6775` driver shows manual mode at the highest duty that way. A fan already in manual mode at the first start, set by something unknown, is logged.

**The exit rule.** Full speed in manual mode comes first, then the board's mode, because a board does not always resume control when its mode is written; if the mode does not read back, the fan stays at full speed. The service does this when it stops or fails. If it cannot (it was killed, or its loop hung for 10 s and systemd's watchdog ended it), systemd runs `dasteam-fand release`, which does the same from the modes saved at start. A config that is refused also ends this way: with nothing saved and no usable config, every writable pwm in manual mode goes to full speed. So a loud machine after a change means: read `journalctl -u dasteam-fand`.

## The socket

One JSON object per line on `/run/dasteam-fand.sock`, one line back, with `"ok": true` or `"ok": false` and `error`.

| Request | Effect |
|---|---|
| `{"cmd": "status"}` | per channel duty, pwm, rpm, mode and floor; temperature raw and smoothed; the limits (`hot_c`, `hot_after_s`, `critical_over_c`, `hold_max_s`); profile; alerts; the last safety event |
| `{"cmd": "profile", "name": "quiet"}` | switch the profile |
| `{"cmd": "curve", "profile": "quiet", "points": [[45, 35], [87, 100]]}` | replace a profile's points; answers with the clamped ones |
| `{"cmd": "hold", "channel": "cpu", "duty": 60, "seconds": 300}` | a fixed duty for a time; 0 seconds ends it |

## Not verified

The tests run on a tree of ordinary files, never on a real chip. Still to be seen on hardware:

- whether a board resumes control when its saved mode is written (hence full speed first);
- which temperature a board's own curve follows, so `firmware` may behave differently from before;
- the systemd unit's watchdog and `ExecStopPost=` on a machine, and the probe with real fans;
- a sensor that is stuck at a plausible value is not detected.
