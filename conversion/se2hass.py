#!/usr/bin/env python3
# Publish semonitor output to Home Assistant through MQTT, with MQTT discovery.
#
# Follows the JSON file written by semonitor.py (one message per line), and
# publishes the inverter and optimizer values as retained JSON states, plus a
# device based discovery configuration for each of them.

import collections
import json
import math
import sys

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
