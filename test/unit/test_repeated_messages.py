# Tests for inverters that send each performance data message twice.
# Run from the repository root: python3 -m unittest discover -s test/unit

import io
import json
import types
import unittest

import se.commands
import se.msg
import semonitor
from test_short_inverter import deviceData, shortInverterRecord

INVERTER = 0x7f104920
SERVER = 0xfffffffe


def postData(seq, timeStamp):
    data = deviceData(0x0010, INVERTER, shortInverterRecord(timeStamp=timeStamp))
    return bytes(se.msg.formatMsg(seq, INVERTER, SERVER,
                                  se.commands.PROT_CMD_SERVER_POST_DATA, data))


class RepeatedMessagesTest(unittest.TestCase):

    def process(self, msgs):
        semonitor.recentDataMsgs.clear()
        outFile = io.BytesIO()
        mode = types.SimpleNamespace(networkDevice=False, masterMode=False)
        for msg in msgs:
            semonitor.processMsg(msg, None, mode, {}, None, None, outFile, [])
        return [json.loads(l) for l in outFile.getvalue().splitlines()]

    def test_repeated_message_is_written_once(self):
        msg = postData(100, 1795627570)
        self.assertEqual(len(self.process([msg, msg])), 1)

    def test_different_messages_are_all_written(self):
        msgs = [postData(100, 1795627570), postData(101, 1795627870)]
        self.assertEqual(len(self.process(msgs)), 2)

    def test_same_data_with_new_sequence_number_is_written_once(self):
        msgs = [postData(100, 1795627570), postData(101, 1795627570)]
        self.assertEqual(len(self.process(msgs)), 1)


if __name__ == "__main__":
    unittest.main()
