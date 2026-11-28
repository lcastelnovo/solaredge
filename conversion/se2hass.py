#!/usr/bin/env python3
# Publish semonitor output to Home Assistant through MQTT, with MQTT discovery.
#
# Follows the JSON file written by semonitor.py (one message per line), and
# publishes the inverter and optimizer values as retained JSON states, plus a
# device based discovery configuration for each of them.

import argparse
import collections
import datetime
import json
import logging
import math
import numbers
import os
import re
import signal
import sys
import threading
import time
import zoneinfo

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


LOG = logging.getLogger("se2hass")


def log(*args):
    LOG.warning(" ".join(str(a) for a in args))


def info(*args):
    LOG.info(" ".join(str(a) for a in args))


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
    device = {"name": "Ottimizzatore %s" % opt_id, "mdl": "Ottimizzatore"}
    if inv_id:
        device["via_device"] = "solaredge_%s" % inv_id
    return _discovery(opt_id, device, "optimizer", OPTIMIZER_SENSORS, prefix, discovery_prefix)


def _number(value):
    return isinstance(value, numbers.Real) and not isinstance(value, bool)


class Publisher(object):
    """Turns semonitor messages into MQTT messages.

    Keeps the last state of each device, drops records that are not newer
    than the last one of the same device, and after night_after seconds
    without inverter records publishes the power as 0 (once).
    """

    def __init__(self, night_after=900, prefix=PREFIX, discovery_prefix=DISCOVERY_PREFIX,
                 tz=None):
        self.night_after = night_after
        self.tz = tz            # time zone of the record timestamps (None: local)
        self.last_inverter_stamp = None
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

    def record_time(self, values):
        """The Unix time of a record's Date and Time, in the publisher's time zone."""
        when = datetime.datetime.strptime("%s %s" % (values["Date"], values["Time"]),
                                          "%Y-%m-%d %H:%M:%S")
        if self.tz is not None:
            when = when.replace(tzinfo=self.tz)
        return int(when.timestamp())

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
            if not isinstance(values, dict):
                log("skipping inverter record of %s that is not an object" % inv_id)
                continue
            if not self._newer(inv_id, values):
                continue
            if inv_id not in self.discovered:
                self.discovered.add(inv_id)
                discovery.append(inverter_discovery(inv_id, self.prefix, self.discovery_prefix))
            topic = "%s/inverter/%s" % (self.prefix, inv_id)
            states.append(self._state(topic, clean(values), "Pac"))
            self.last_inverter = now
            self.last_inverter_stamp = self.last[inv_id]
            self.zeroed = False
        for opt_id, values in sorted(msg["optimizers"].items()):
            if not isinstance(values, dict):
                log("skipping optimizer record of %s that is not an object" % opt_id)
                continue
            if not self._newer(opt_id, values):
                continue
            values = clean(values)
            if opt_id not in self.discovered:
                self.discovered.add(opt_id)
                discovery.append(optimizer_discovery(opt_id, str(values.get("Inverter", "")),
                                                     self.prefix, self.discovery_prefix))
            if _number(values.get("Vmod")) and _number(values.get("Imod")):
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
    guard = b""     # the last bytes read: if they change, the file was rewritten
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
            guard = b""
            if first and st.st_size > start_tail:
                f.seek(st.st_size - start_tail)
                f.readline()    # partial line
            first = False
        if guard and os.pread(f.fileno(), len(guard), f.tell() - len(guard)) != guard:
            # Truncated and grown again between two polls (same inode, size
            # not smaller): what follows the old offset is not the old file.
            log("file rewritten, reading it from the beginning")
            f.close()
            f = None
            continue
        chunk = f.read()
        if chunk:
            guard = (guard + chunk)[-64:]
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


def process_line(publisher, line, now):
    """The MQTT messages for a line; a record that breaks handle() is skipped."""
    msg = parse_line(line)
    if msg is None:
        return []
    try:
        return publisher.handle(msg, now)
    except Exception as ex:     # a bad record must not restart the program forever
        log("skipping record that could not be handled: %r" % ex)
        return []


def initial_state(lines, publisher, now):
    """The last message of each topic after handling lines.

    The last inverter record counts from its own timestamp rather than from
    now: after a restart in the evening the power of the last record of the
    day is published as 0 straight away, not 15 minutes later.
    """
    last = collections.OrderedDict()
    for line in lines:
        for m in process_line(publisher, line, now):
            last[m.topic] = m
    if publisher.last_inverter_stamp is not None:
        date, time_ = publisher.last_inverter_stamp
        try:
            publisher.last_inverter = min(now, publisher.record_time({"Date": date, "Time": time_}))
        except ValueError as ex:
            log("timestamp of the last inverter record not understood: %s" % ex)
        for m in publisher.tick(now):
            last[m.topic] = m
    return list(last.values())


class Link(object):
    """The MQTT side: keeps the last message of each topic and publishes it.

    States and discovery go out with QoS 0. With QoS 1, paho sends again the
    messages not yet acknowledged when the connection dropped, and it does it
    after on_connect: an old value would arrive after the new one republished
    there and stay until the next record. Nothing is lost with QoS 0, because
    every (re)connection publishes all the kept messages again. The lock keeps
    a new message from going out before an old one republished by on_connect.
    """

    def __init__(self, client, status):
        self.client = client
        self.status = status
        self.retained = collections.OrderedDict()   # topic -> last Message
        self.lock = threading.Lock()

    def on_connect(self, client, userdata, flags, reason_code, properties):
        if reason_code.is_failure:
            log("connection refused: %s" % reason_code)
            return
        info("connected")
        with self.lock:
            client.publish(self.status, "online", qos=1, retain=True)
            for m in self.retained.values():
                client.publish(m.topic, m.payload, qos=0, retain=m.retain)

    def publish(self, messages):
        with self.lock:
            for m in messages:
                self.retained[m.topic] = m
            if self.client.is_connected():
                for m in messages:
                    self.client.publish(m.topic, m.payload, qos=0, retain=m.retain)

    def close(self, timeout=5):
        """Publish the offline status, if the broker is there."""
        if not self.client.is_connected():
            return
        try:
            with self.lock:
                msg = self.client.publish(self.status, "offline", qos=1, retain=True)
            msg.wait_for_publish(timeout)
        except (RuntimeError, ValueError) as ex:
            log("offline status not published: %s" % ex)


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
    parser.add_argument("--timezone", default=os.environ.get("TZ"),
                        help="time zone of the inverter clock, e.g. Europe/Rome "
                             "(default: the TZ environment variable, else local time)")
    args = parser.parse_args(argv)
    password = args.password or os.environ.get("MQTT_PASSWORD")
    tz = zoneinfo.ZoneInfo(args.timezone) if args.timezone else None

    # Timestamped lines on stdout; paho's own warnings and errors (for example
    # an exception in a callback, which paho otherwise swallows) included.
    logging.basicConfig(stream=sys.stdout, level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    import paho.mqtt.client as mqtt

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="se2hass")
    paho_log = logging.getLogger("paho")
    paho_log.setLevel(logging.WARNING)
    client.enable_logger(paho_log)
    if args.user:
        client.username_pw_set(args.user, password)
    status = "%s/status" % args.prefix
    link = Link(client, status)
    client.will_set(status, "offline", qos=1, retain=True)
    client.on_connect = link.on_connect
    client.on_disconnect = lambda c, u, f, rc, p: log("disconnected: %s" % rc)
    client.reconnect_delay_set(1, 60)

    publisher = Publisher(prefix=args.prefix, discovery_prefix=args.discovery_prefix, tz=tz)
    lines = follow(args.file)
    tail = []
    for line in lines:
        if line is None:
            break
        tail.append(line)
    link.publish(initial_state(tail, publisher, time.time()))
    info("initial state from %d lines: %d devices" % (len(tail), len(publisher.discovered)))

    # docker stop sends SIGTERM: leave through the finally below, so that the
    # offline status is published by us and not only by the MQTT will.
    signal.signal(signal.SIGTERM, lambda signum, frame: sys.exit(0))

    client.connect_async(args.host, args.port)
    client.loop_start()
    try:
        for line in lines:
            if line is None:
                link.publish(publisher.tick(time.time()))
            else:
                link.publish(process_line(publisher, line, time.time()))
    except KeyboardInterrupt:
        pass
    finally:
        link.close()
        client.disconnect()
        client.loop_stop()
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
