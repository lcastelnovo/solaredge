# Tests for inverters with old firmware (CPU 2.x) that send a 52 byte record.
# Run from the repository root: python3 -m unittest discover -s test/unit

import math
import struct
import unittest

import se.data

NAN = 0x7fc00000  # float NaN as the inverter sends it in integer fields


def shortInverterRecord(timeStamp=1795627570, eac=243.4, interval=300):
    # the first 13 fields of the 104 byte record: timestamp, uptime, interval,
    # temp, Eday, Eac, Vac, Iac, Freq, ?, ?, Vdc, ?
    return struct.pack("<LLLffffffLLfL", timeStamp, 1234, interval, 21.5,
                       9941.0, eac, 236.2, 4.46, 49.96, NAN, NAN, 343.8, NAN)


def deviceData(seType, seId, devData):
    return struct.pack("<HLH", seType, seId, len(devData)) + devData


class ShortInverterRecordTest(unittest.TestCase):

    def test_52_byte_record_is_parsed(self):
        record = shortInverterRecord()
        self.assertEqual(len(record), 52)
        inv = se.data.parseInvData("7F104920", se.data.invItems, record)
        self.assertAlmostEqual(inv["Eday"], 9941.0, places=2)
        self.assertAlmostEqual(inv["Eac"], 243.4, places=2)
        self.assertAlmostEqual(inv["Vdc"], 343.8, places=2)
        self.assertEqual(inv["Interval"], 300)
        self.assertTrue(math.isnan(inv["Etot"]))
        self.assertTrue(math.isnan(inv["Pmax"]))

    def test_52_byte_record_in_device_data(self):
        data = deviceData(0x0010, 0x7f104920, shortInverterRecord())
        devs = se.data.parseDeviceData(data)
        self.assertIn("7F104920", devs["inverters"])

    def test_missing_pac_is_average_power_of_the_interval(self):
        data = deviceData(0x0010, 0x7f104920, shortInverterRecord(eac=250.0, interval=300))
        inv = se.data.parseDeviceData(data)["inverters"]["7F104920"]
        self.assertAlmostEqual(inv["Pac"], 3000.0, places=1)


if __name__ == "__main__":
    unittest.main()
