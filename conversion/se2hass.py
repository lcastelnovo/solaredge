#!/usr/bin/env python3
# Publish semonitor output to Home Assistant through MQTT, with MQTT discovery.
#
# Follows the JSON file written by semonitor.py (one message per line), and
# publishes the inverter and optimizer values as retained JSON states, plus a
# device based discovery configuration for each of them.

import argparse
import collections
import json
import math
import os
import re
import sys
import threading
import time

Message = collections.namedtuple("Message", "topic payload retain")

# (key, field, name, device_class, unit, state_class)
INVERTER_SENSORS = [
    ("power", "Pac", "Potenza", "power", "W", "measurement"),
    ("energy_today", "Eday", "Energia oggi", "energy", "Wh", "total_increasing"),
    ("ac_voltage", "Vac", "Tensione AC", "voltage", "V", "measurement"),
    ("ac_current", "Iac", "Corrente AC", "current", "A", "measurement"),
    ("frequency", "Freq", "Frequenza", "frequency", "Hz", "measurement"),
    ("dc_voltage", "Vdc", "Tensione DC", "voltage", "V", "measurement"),
    ("temperature", "Temp", "Temperatura", "temperature", "°C", "measurement"),
]
OPTIMIZER_SENSORS = [
    ("power", "Pmod", "Potenza", "power", "W", "measurement"),
    ("energy_today", "Eday", "Energia oggi", "energy", "Wh", "total_increasing"),
    ("module_voltage", "Vmod", "Tensione pannello", "voltage", "V", "measurement"),
    ("module_current", "Imod", "Corrente pannello", "current", "A", "measurement"),
    ("output_voltage", "Vopt", "Tensione uscita", "voltage", "V", "measurement"),
    ("temperature", "Temp", "Temperatura", "temperature", "°C", "measurement"),
]

DATE = re.compile(r"\d{4}-\d\d-\d\d$")
TIME = re.compile(r"\d\d:\d\d:\d\d$")

PREFIX = "solaredge"
DISCOVERY_PREFIX = "homeassistant"


def log(*args):
    print(*args, file=sys.stderr, flush=True)


def parse_line(line):
    """Return the semonitor message of a line, or None if it is not one."""
    try:
        msg = json.loads(line)
    except ValueError as ex:
        log("skipping line that is not JSON:", ex)
        return None
    if not isinstance(msg, dict) or not isinstance(msg.get("inverters"), dict) \
            or not isinstance(msg.get("optimizers"), dict):
        log("skipping line without inverters and optimizers")
        return None
    return msg


def clean(values):
    """Drop the fields that are NaN (not sent by the inverter)."""
    return {k: v for k, v in values.items() if not (isinstance(v, float) and math.isnan(v))}


def _discovery(dev_id, device, kind, sensors, prefix, discovery_prefix):
    uid = "solaredge_%s" % dev_id
    components = {}
    for key, field, name, dev_cla, unit, stat_cla in sensors:
        components[key] = {
            "p": "sensor",
            "name": name,
            "dev_cla": dev_cla,
            "unit_of_meas": unit,
            "stat_cla": stat_cla,
            "val_tpl": "{{ value_json.%s }}" % field,
            "uniq_id": "%s_%s" % (uid, key),
            "def_ent_id": "sensor.%s_%s" % (uid.lower(), key),
        }
    device = dict(device, ids=[uid], mf="SolarEdge")
    payload = {
        "dev": device,
        "o": {"name": "se2hass"},
        "cmps": components,
        "stat_t": "%s/%s/%s" % (prefix, kind, dev_id),
        "avty_t": "%s/status" % prefix,
    }
    return Message("%s/device/%s/config" % (discovery_prefix, uid),
                   json.dumps(payload, ensure_ascii=False), True)


def inverter_discovery(inv_id, prefix=PREFIX, discovery_prefix=DISCOVERY_PREFIX):
    device = {"name": "Inverter SolarEdge %s" % inv_id, "mdl": "Inverter"}
    return _discovery(inv_id, device, "inverter", INVERTER_SENSORS, prefix, discovery_prefix)


def optimizer_discovery(opt_id, inv_id, prefix=PREFIX, discovery_prefix=DISCOVERY_PREFIX):
    device = {"name": "Ottimizzatore %s" % opt_id, "mdl": "Ottimizzatore",
              "via_device": "solaredge_%s" % inv_id}
    return _discovery(opt_id, device, "optimizer", OPTIMIZER_SENSORS, prefix, discovery_prefix)


class Publisher(object):
    """Turns semonitor messages into MQTT messages.

    Keeps the last state of each device, drops records that are not newer
    than the last one of the same device, and after night_after seconds
    without inverter records publishes the power as 0 (once).
    """

    def __init__(self, night_after=900, prefix=PREFIX, discovery_prefix=DISCOVERY_PREFIX):
        self.night_after = night_after
        self.prefix = prefix
        self.discovery_prefix = discovery_prefix
        self.discovered = set()
        self.last = {}          # dev_id -> (Date, Time)
        self.states = {}        # topic -> state dict
        self.power_keys = {}    # topic -> power field
        self.last_inverter = None
        self.zeroed = True

    def _state(self, topic, values, power_key):
        self.states[topic] = values
        self.power_keys[topic] = power_key
        return Message(topic, json.dumps(values), True)

    def _newer(self, dev_id, values):
        stamp = (str(values.get("Date", "")), str(values.get("Time", "")))
        if not (DATE.match(stamp[0]) and TIME.match(stamp[1])):
            log("skipping record of %s with timestamp %s %s" % ((dev_id,) + stamp))
            return False
        if dev_id in self.last and stamp <= self.last[dev_id]:
            return False
        self.last[dev_id] = stamp
        return True

    def handle(self, msg, now):
        discovery, states = [], []
        for inv_id, values in sorted(msg["inverters"].items()):
            if not self._newer(inv_id, values):
                continue
            if inv_id not in self.discovered:
                self.discovered.add(inv_id)
                discovery.append(inverter_discovery(inv_id, self.prefix, self.discovery_prefix))
            topic = "%s/inverter/%s" % (self.prefix, inv_id)
            states.append(self._state(topic, clean(values), "Pac"))
            self.last_inverter = now
            self.zeroed = False
        for opt_id, values in sorted(msg["optimizers"].items()):
            if not self._newer(opt_id, values):
                continue
            values = clean(values)
            if opt_id not in self.discovered:
                self.discovered.add(opt_id)
                discovery.append(optimizer_discovery(opt_id, str(values.get("Inverter", "")),
                                                     self.prefix, self.discovery_prefix))
            if "Vmod" in values and "Imod" in values:
                values["Pmod"] = values["Vmod"] * values["Imod"]
            topic = "%s/optimizer/%s" % (self.prefix, opt_id)
            states.append(self._state(topic, values, "Pmod"))
        return discovery + states

    def tick(self, now):
        if self.zeroed or self.last_inverter is None or now - self.last_inverter <= self.night_after:
            return []
        self.zeroed = True
        out = []
        for topic in sorted(self.states):
            values = dict(self.states[topic])
            values[self.power_keys[topic]] = 0
            out.append(self._state(topic, values, self.power_keys[topic]))
        return out


def follow(path, start_tail=262144, poll=2.0, stop=None):
    """Yield the complete lines appended to path, like tail -F.

    Starts start_tail bytes before the end (skipping the first, partial
    line), yields None whenever there is nothing new, and reopens the file
    from the beginning when it shrinks or is replaced.
    """
    f = None
    inode = None
    buf = b""
    first = True
    while not (stop and stop()):
        if f is None:
            try:
                f = open(path, "rb")
            except OSError:
                yield None
                time.sleep(poll)
                continue
            st = os.fstat(f.fileno())
            inode = st.st_ino
            buf = b""
            if first and st.st_size > start_tail:
                f.seek(st.st_size - start_tail)
                f.readline()    # partial line
            first = False
        chunk = f.read()
        if chunk:
            buf += chunk
            lines = buf.split(b"\n")
            buf = lines.pop()
            for line in lines:
                if line.strip():
                    yield line.decode("utf-8", "replace")
            continue
        try:
            st = os.stat(path)
            replaced = st.st_ino != inode or st.st_size < f.tell()
        except OSError:
            replaced = False    # being replaced: keep the old one for now
        if replaced:
            log("file replaced or truncated, reading it from the beginning")
            f.close()
            f = None
            continue
        yield None
        time.sleep(poll)
    if f is not None:
        f.close()


def initial_state(lines, publisher, now):
    """The last message of each topic after handling lines."""
    last = collections.OrderedDict()
    for line in lines:
        msg = parse_line(line)
        if msg is not None:
            for m in publisher.handle(msg, now):
                last[m.topic] = m
    return list(last.values())


def main(argv):
    parser = argparse.ArgumentParser(
        description="Publish semonitor output to Home Assistant through MQTT")
    parser.add_argument("--file", required=True, help="JSON file written by semonitor")
    parser.add_argument("--host", default="localhost", help="MQTT broker (default localhost)")
    parser.add_argument("--port", type=int, default=1883, help="MQTT port (default 1883)")
    parser.add_argument("--user", help="MQTT user")
    parser.add_argument("--password",
                        help="MQTT password (default: the MQTT_PASSWORD environment variable)")
    parser.add_argument("--prefix", default=PREFIX, help="state topic prefix (default solaredge)")
    parser.add_argument("--discovery-prefix", default=DISCOVERY_PREFIX,
                        help="Home Assistant discovery prefix (default homeassistant)")
    args = parser.parse_args(argv)
    password = args.password or os.environ.get("MQTT_PASSWORD")

    import paho.mqtt.client as mqtt

    status = "%s/status" % args.prefix
    retained = collections.OrderedDict()    # topic -> last Message, for reconnections
    lock = threading.Lock()

    def on_connect(client, userdata, flags, reason_code, properties):
        if reason_code.is_failure:
            log("connection to %s:%d refused: %s" % (args.host, args.port, reason_code))
            return
        log("connected to %s:%d" % (args.host, args.port))
        client.publish(status, "online", qos=1, retain=True)
        with lock:
            messages = list(retained.values())
        for m in messages:
            client.publish(m.topic, m.payload, qos=1, retain=m.retain)

    def on_disconnect(client, userdata, flags, reason_code, properties):
        log("disconnected: %s" % reason_code)

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="se2hass")
    if args.user:
        client.username_pw_set(args.user, password)
    client.will_set(status, "offline", qos=1, retain=True)
    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.reconnect_delay_set(1, 60)

    def publish(messages):
        with lock:
            for m in messages:
                retained[m.topic] = m
        if client.is_connected():
            for m in messages:
                client.publish(m.topic, m.payload, qos=1, retain=m.retain)

    publisher = Publisher(prefix=args.prefix, discovery_prefix=args.discovery_prefix)
    lines = follow(args.file)
    tail = []
    for line in lines:
        if line is None:
            break
        tail.append(line)
    publish(initial_state(tail, publisher, time.time()))
    log("initial state from %d lines: %d devices" % (len(tail), len(publisher.discovered)))

    client.connect_async(args.host, args.port)
    client.loop_start()
    try:
        for line in lines:
            if line is None:
                publish(publisher.tick(time.time()))
                continue
            msg = parse_line(line)
            if msg is not None:
                publish(publisher.handle(msg, time.time()))
    except KeyboardInterrupt:
        pass
    finally:
        client.publish(status, "offline", qos=1, retain=True).wait_for_publish(5)
        client.disconnect()
        client.loop_stop()
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
