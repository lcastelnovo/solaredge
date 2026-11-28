# Tests for conversion/se2hass.py (semonitor output to Home Assistant via MQTT).
# Run from the repository root: python3 -m unittest discover -s test/unit

import json
import os
import sys
import tempfile
import unittest
import zoneinfo

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "conversion"))
import se2hass  # noqa: E402

INV = "7F00682F"
OPT = "FFEE8"

REAL_LINE = (
    '{"events": {}, "inverters": {"7F00682F": {"Date": "2026-11-28", "Eac": 112.57373046875, '
    '"Eday": 1404.4490966796875, "Etot": NaN, "Freq": 50.0, "ID": "7F00682F", "Iac": 5.5, '
    '"Interval": 300, "Pac": 1350.884765625, "Pmax": NaN, "Temp": 16.4, "Time": "10:40:48", '
    '"Uptime": 315, "Vac": 233.8, "Vdc": 331.6}}, "optimizers": {}}')


def inverter(date, time, eday=1000.0, pac=500.0):
    return {"Date": date, "Time": time, "ID": INV, "Eday": eday, "Pac": pac, "Vac": 233.0,
            "Iac": 2.0, "Freq": 50.0, "Vdc": 330.0, "Temp": 20.0, "Etot": float("nan")}


def optimizer(date, time, vmod=30.0, imod=2.0, eday=50.0):
    return {"Date": date, "Time": time, "ID": OPT, "Inverter": INV, "Vmod": vmod, "Imod": imod,
            "Vopt": 31.0, "Temp": 18.0, "Eday": eday}


def record(inv=None, opt=None):
    return {"events": {}, "inverters": {INV: inv} if inv else {},
            "optimizers": {OPT: opt} if opt else {}}


def states(messages, topic):
    return [json.loads(m.payload) for m in messages if m.topic == topic]


class ParseTest(unittest.TestCase):
    def test_parse_line_nan(self):
        msg = se2hass.parse_line(REAL_LINE)
        self.assertIsInstance(msg, dict)
        values = se2hass.clean(msg["inverters"][INV])
        self.assertNotIn("Etot", values)
        self.assertNotIn("Pmax", values)
        self.assertEqual(values["Pac"], 1350.884765625)

    def test_parse_line_bad(self):
        for line in ["{", "[]", '{"events": {}}']:
            self.assertIsNone(se2hass.parse_line(line), line)


class DiscoveryTest(unittest.TestCase):
    def check_component(self, cmps, key, dev_id, field, unit, dev_cla=None, stat_cla="measurement"):
        c = cmps[key]
        self.assertEqual(c["p"], "sensor")
        self.assertEqual(c["unit_of_meas"], unit)
        self.assertEqual(c["stat_cla"], stat_cla)
        self.assertEqual(c["val_tpl"], "{{ value_json.%s }}" % field)
        self.assertEqual(c["uniq_id"], "solaredge_%s_%s" % (dev_id, key))
        self.assertEqual(c["def_ent_id"], "sensor.solaredge_%s_%s" % (dev_id.lower(), key))
        if dev_cla:
            self.assertEqual(c["dev_cla"], dev_cla)

    def test_inverter_discovery(self):
        m = se2hass.inverter_discovery(INV)
        self.assertEqual(m.topic, "homeassistant/device/solaredge_7F00682F/config")
        self.assertTrue(m.retain)
        p = json.loads(m.payload)
        self.assertEqual(p["dev"]["ids"], ["solaredge_7F00682F"])
        self.assertEqual(p["dev"]["mf"], "SolarEdge")
        self.assertEqual(p["dev"]["name"], "Inverter SolarEdge 7F00682F")
        self.assertEqual(p["o"]["name"], "se2hass")
        self.assertEqual(p["stat_t"], "solaredge/inverter/7F00682F")
        self.assertEqual(p["avty_t"], "solaredge/status")
        c = p["cmps"]
        self.check_component(c, "power", INV, "Pac", "W", "power")
        self.check_component(c, "energy_today", INV, "Eday", "Wh", "energy", "total_increasing")
        self.check_component(c, "ac_voltage", INV, "Vac", "V", "voltage")
        self.check_component(c, "ac_current", INV, "Iac", "A", "current")
        self.check_component(c, "frequency", INV, "Freq", "Hz", "frequency")
        self.check_component(c, "dc_voltage", INV, "Vdc", "V", "voltage")
        self.check_component(c, "temperature", INV, "Temp", "°C", "temperature")
        self.assertEqual(c["power"]["name"], "Potenza")
        self.assertEqual(c["energy_today"]["name"], "Energia oggi")

    def test_optimizer_discovery(self):
        m = se2hass.optimizer_discovery(OPT, INV)
        self.assertEqual(m.topic, "homeassistant/device/solaredge_FFEE8/config")
        self.assertTrue(m.retain)
        p = json.loads(m.payload)
        self.assertEqual(p["dev"]["ids"], ["solaredge_FFEE8"])
        self.assertEqual(p["dev"]["via_device"], "solaredge_7F00682F")
        self.assertEqual(p["dev"]["name"], "Ottimizzatore FFEE8")
        self.assertEqual(p["stat_t"], "solaredge/optimizer/FFEE8")
        c = p["cmps"]
        self.check_component(c, "power", OPT, "Pmod", "W", "power")
        self.check_component(c, "energy_today", OPT, "Eday", "Wh", "energy", "total_increasing")
        self.check_component(c, "module_voltage", OPT, "Vmod", "V", "voltage")
        self.check_component(c, "module_current", OPT, "Imod", "A", "current")
        self.check_component(c, "output_voltage", OPT, "Vopt", "V", "voltage")
        self.check_component(c, "temperature", OPT, "Temp", "°C", "temperature")
        self.assertEqual(c["module_voltage"]["name"], "Tensione pannello")


    def test_optimizer_discovery_without_inverter(self):
        p = json.loads(se2hass.optimizer_discovery(OPT, "").payload)
        self.assertNotIn("via_device", p["dev"])


class PublisherTest(unittest.TestCase):
    def test_first_message_publishes_discovery_then_state(self):
        pub = se2hass.Publisher()
        out = pub.handle(record(inverter("2026-11-28", "10:40:48"),
                                optimizer("2026-11-28", "10:40:30")), now=1000)
        topics = [m.topic for m in out]
        self.assertEqual(topics[:2], ["homeassistant/device/solaredge_7F00682F/config",
                                      "homeassistant/device/solaredge_FFEE8/config"])
        self.assertEqual(sorted(topics[2:]), ["solaredge/inverter/7F00682F",
                                              "solaredge/optimizer/FFEE8"])
        self.assertTrue(all(m.retain for m in out))
        inv = states(out, "solaredge/inverter/7F00682F")[0]
        self.assertNotIn("Etot", inv)
        self.assertEqual(states(out, "solaredge/optimizer/FFEE8")[0]["Pmod"], 60.0)
        out = pub.handle(record(inverter("2026-11-28", "10:45:48")), now=1300)
        self.assertEqual([m.topic for m in out], ["solaredge/inverter/7F00682F"])

    def test_out_of_order_dropped(self):
        pub = se2hass.Publisher()
        pub.handle(record(inverter("2026-11-28", "10:40:48")), now=1000)
        out = pub.handle(record(inverter("2026-11-28", "10:35:48")), now=1010)
        self.assertEqual(out, [])
        out = pub.handle(record(inverter("2026-11-28", "10:40:48")), now=1020)
        self.assertEqual(out, [])

    def test_invalid_timestamp_skipped(self):
        pub = se2hass.Publisher()
        pub.handle(record(inverter("2026-11-28", "10:40:48")), now=1000)
        self.assertEqual(pub.handle(record(inverter("invalid", "invalid")), now=1010), [])
        out = pub.handle(record(inverter("2026-11-28", "10:45:48", eday=1100)), now=1300)
        self.assertEqual(states(out, "solaredge/inverter/7F00682F")[0]["Eday"], 1100)

    def test_new_day_accepted(self):
        pub = se2hass.Publisher()
        pub.handle(record(inverter("2026-11-27", "16:47:14", eday=2287)), now=1000)
        out = pub.handle(record(inverter("2026-11-28", "07:35:48", eday=0.5)), now=2000)
        self.assertEqual(states(out, "solaredge/inverter/7F00682F")[0]["Eday"], 0.5)

    def test_tick_zeroes_power_once(self):
        pub = se2hass.Publisher(night_after=900)
        pub.handle(record(inverter("2026-11-28", "16:40:47", eday=10647, pac=2.1),
                          optimizer("2026-11-28", "16:40:30")), now=1000)
        self.assertEqual(pub.tick(1899), [])
        out = pub.tick(1901)
        inv = states(out, "solaredge/inverter/7F00682F")
        self.assertEqual(len(inv), 1)
        self.assertEqual(inv[0]["Pac"], 0)
        self.assertEqual(inv[0]["Eday"], 10647)
        self.assertEqual(states(out, "solaredge/optimizer/FFEE8")[0]["Pmod"], 0)
        self.assertEqual(states(out, "solaredge/optimizer/FFEE8")[0]["Eday"], 50.0)
        self.assertEqual(pub.tick(2000), [])
        pub.handle(record(inverter("2026-11-28", "16:47:51", eday=0.0, pac=0.5)), now=2100)
        self.assertEqual(pub.tick(2999), [])
        self.assertEqual(len(states(pub.tick(3001), "solaredge/inverter/7F00682F")), 1)

    def test_malformed_records_skipped(self):
        pub = se2hass.Publisher()
        bad = {"events": {}, "inverters": {INV: "stringa", "X": None},
               "optimizers": {OPT: [1, 2], "FFDE0": {"Date": "2026-11-28", "Time": "10:40:30",
                                                     "Vmod": "nove", "Imod": 3.1}}}
        out = pub.handle(bad, now=1000)
        opt = states(out, "solaredge/optimizer/FFDE0")
        self.assertEqual(len(opt), 1)
        self.assertNotIn("Pmod", opt[0])
        self.assertEqual(states(out, "solaredge/inverter/7F00682F"), [])

    def test_process_line_survives_errors(self):
        pub = se2hass.Publisher()

        def boom(msg, now):
            raise KeyError("Date")
        pub.handle = boom
        self.assertEqual(se2hass.process_line(pub, json.dumps(record(inverter("2026-11-28", "10:40:48"))), 1000), [])
        self.assertEqual(se2hass.process_line(pub, "{", 1000), [])


def next_line(gen, tries=5):
    """The next line from follow(), skipping up to `tries` empty polls."""
    for _ in range(tries):
        line = next(gen)
        if line is not None:
            return line
    return None


class FollowTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.dir.name, "dati.json")

    def tearDown(self):
        self.dir.cleanup()

    def write(self, text, mode="a"):
        with open(self.path, mode) as f:
            f.write(text)

    def test_follow_reads_appended_lines(self):
        self.write("uno\ndue\n", "w")
        gen = se2hass.follow(self.path, poll=0)
        self.assertEqual(next_line(gen), "uno")
        self.assertEqual(next_line(gen), "due")
        self.assertIsNone(next(gen))
        self.write("tre\n")
        self.assertEqual(next_line(gen), "tre")

    def test_follow_partial_line(self):
        self.write('{"a": 1', "w")
        gen = se2hass.follow(self.path, poll=0)
        self.assertIsNone(next(gen))
        self.assertIsNone(next(gen))
        self.write("}\n")
        self.assertEqual(next_line(gen), '{"a": 1}')

    def test_follow_replaced_file(self):
        self.write("vecchia\n", "w")
        gen = se2hass.follow(self.path, poll=0)
        self.assertEqual(next_line(gen), "vecchia")
        os.rename(self.path, self.path + ".20261128-120000")
        self.write("nuova\n", "w")
        self.assertEqual(next_line(gen), "nuova")

    def test_follow_shrunk_file(self):
        self.write("una riga lunga\n", "w")
        gen = se2hass.follow(self.path, poll=0)
        self.assertEqual(next_line(gen), "una riga lunga")
        self.write("corta\n", "w")
        self.assertEqual(next_line(gen), "corta")

    def test_follow_shrunk_and_regrown_file(self):
        self.write("prima riga del file vecchio\n", "w")
        gen = se2hass.follow(self.path, poll=0)
        self.assertEqual(next_line(gen), "prima riga del file vecchio")
        self.write("nuova prima\nnuova seconda riga, più lunga di prima\n", "w")
        self.assertEqual(next_line(gen), "nuova prima")

    def test_follow_starts_from_tail(self):
        self.write("".join(json.dumps({"n": i}) + "\n" for i in range(1000)), "w")
        gen = se2hass.follow(self.path, start_tail=100, poll=0)
        first = json.loads(next_line(gen))
        self.assertGreater(first["n"], 990)

    def test_follow_stop(self):
        self.write("uno\n", "w")
        gen = se2hass.follow(self.path, poll=0, stop=lambda: True)
        self.assertEqual(list(gen), [])


class InitialStateTest(unittest.TestCase):
    def test_initial_state_keeps_last_per_topic(self):
        lines = [json.dumps(record(inverter("2026-11-28", t, eday=e)))
                 for t, e in [("10:30:48", 1), ("10:35:48", 2), ("10:40:48", 3)]]
        lines.append("{")
        out = se2hass.initial_state(lines, se2hass.Publisher(), now=1000)
        topics = [m.topic for m in out]
        self.assertEqual(topics, ["homeassistant/device/solaredge_7F00682F/config",
                                  "solaredge/inverter/7F00682F"])
        self.assertEqual(json.loads(out[1].payload)["Eday"], 3)

    def test_initial_state_zeroes_old_power(self):
        tz = zoneinfo.ZoneInfo("Europe/Rome")
        rec = record(inverter("2026-11-28", "16:52:51", pac=500.0), optimizer("2026-11-28", "16:52:30"))
        when = se2hass.Publisher(tz=tz).record_time(rec["inverters"][INV])
        self.assertEqual(when, 1795881171)  # 2026-11-28 15:52:51 UTC
        out = se2hass.initial_state([json.dumps(rec)], se2hass.Publisher(tz=tz), now=when + 3600)
        self.assertEqual([json.loads(m.payload)["Pac"] for m in out
                          if m.topic == "solaredge/inverter/7F00682F"], [0])
        self.assertEqual(states(out, "solaredge/optimizer/FFEE8")[0]["Pmod"], 0)
        self.assertEqual(len(out), 4)

    def test_initial_state_recent_power_kept_until_night_after(self):
        tz = zoneinfo.ZoneInfo("Europe/Rome")
        rec = record(inverter("2026-11-28", "12:00:00", pac=500.0))
        pub = se2hass.Publisher(tz=tz)
        when = pub.record_time(rec["inverters"][INV])
        out = se2hass.initial_state([json.dumps(rec)], pub, now=when + 60)
        self.assertEqual(states(out, "solaredge/inverter/7F00682F")[0]["Pac"], 500.0)
        self.assertEqual(pub.tick(when + 899), [])
        self.assertEqual(states(pub.tick(when + 901), "solaredge/inverter/7F00682F")[0]["Pac"], 0)


class FakeInfo(object):
    def __init__(self, error=None):
        self.error = error

    def wait_for_publish(self, timeout=None):
        if self.error:
            raise self.error


class FakeClient(object):
    def __init__(self, connected=False, error=None):
        self.connected = connected
        self.error = error
        self.sent = []
        self.link = None

    def is_connected(self):
        return self.connected

    def publish(self, topic, payload, qos=0, retain=False):
        if self.link is not None:
            assert self.link.lock.locked(), "publish outside the lock"
        self.sent.append((topic, payload, qos, retain))
        return FakeInfo(self.error)


class FakeReason(object):
    is_failure = False


class LinkTest(unittest.TestCase):
    def make(self, **kw):
        client = FakeClient(**kw)
        link = se2hass.Link(client, "solaredge/status")
        client.link = link
        return client, link

    def test_publish_when_connected_qos0(self):
        client, link = self.make(connected=True)
        link.publish([se2hass.Message("solaredge/inverter/X", "1", True)])
        self.assertEqual(client.sent, [("solaredge/inverter/X", "1", 0, True)])

    def test_reconnect_republishes_only_latest(self):
        client, link = self.make(connected=False)
        link.publish([se2hass.Message("t", "vecchio", True)])
        link.publish([se2hass.Message("t", "nuovo", True)])
        self.assertEqual(client.sent, [])
        client.connected = True
        link.on_connect(client, None, None, FakeReason(), None)
        self.assertEqual(client.sent, [("solaredge/status", "online", 1, True), ("t", "nuovo", 0, True)])

    def test_close_without_broker(self):
        client, link = self.make(connected=False)
        link.close()
        self.assertEqual(client.sent, [])

    def test_close_when_publish_fails(self):
        client, link = self.make(connected=True, error=RuntimeError("not connected"))
        link.close()
        self.assertEqual(client.sent, [("solaredge/status", "offline", 1, True)])


if __name__ == "__main__":
    unittest.main()
