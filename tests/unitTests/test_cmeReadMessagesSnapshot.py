#!/usr/bin/python3.11
"""
Tests for cmeReadMessagesSnapshot.py.

Covers the pure-logic pieces: `getConnections()`'s channel/feed/type-code filtering (including the
single-connection-dict shape xmltodict returns when a channel has only one <connection>),
`readMessages()`'s MDP3 packet framing (fixed 12-byte header, then repeated 2-byte-size-prefixed
SBE messages, stopping at a zero-size "end of packet" marker), and `handleMessage()`'s templateId /
SecurityID filtering before a message reaches `writeMessage()`.
"""
import json
import struct
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, call, patch

import CMEMarketData.cmeReadMessages as cme
import xml.etree.ElementTree as ET
import pytest

XDIST_GROUP = "TestCmeReadMessagesSnapshot"


def _configXml(channels: str) -> str:
    return f'<?xml version="1.0"?><configuration>{channels}</configuration>'


def _connection(connId: str, feedType: str, ip: str, port: str, feed: str) -> str:
    return (
        f'<connection id="{connId}">'
        f'<type feed-type="{feedType}">x</type>'
        f'<ip>{ip}</ip><port>{port}</port><feed>{feed}</feed>'
        f'</connection>'
    )


def test_filters_by_channel_feed_and_type_code(tmp_path):
    """getConnections() keys on channel id, then feed side, then feed-type code."""
    channelOne = (
        '<channel id="310">'
        '<connections>'
        + _connection("310IA", "I", "224.0.31.1", "14310", "A")
        + _connection("310IB", "I", "224.0.32.1", "15310", "B")
        + _connection("310SA", "S", "224.0.31.22", "14310", "A")
        + '</connections></channel>'
    )
    channelTwo = '<channel id="999"><connections>' + _connection("999IA", "I", "224.0.40.1", "14999", "A") + "</connections></channel>"
    configPath = tmp_path / "config.xml"
    configPath.write_text(_configXml(channelOne + channelTwo))

    connections = cme.getConnections("310", str(configPath), "A")

    assert [c["@id"] for c in connections["Incremental"]] == ["310IA"]
    assert [c["@id"] for c in connections["Snapshot"]] == ["310SA"]
    assert connections["Replay"] == []
    assert connections["Snapshot-MBO"] == []


def test_single_connection_is_not_a_list_in_xmltodict(tmp_path):
    """xmltodict collapses a channel with exactly one <connection> into a dict, not a list."""
    channel = '<channel id="500"><connections>' + _connection("500IA", "I", "224.0.50.1", "14500", "A") + "</connections></channel>"
    configPath = tmp_path / "config.xml"
    configPath.write_text(_configXml(channel))

    connections = cme.getConnections("500", str(configPath), "A")

    assert len(connections["Incremental"]) == 1
    assert connections["Incremental"][0]["@id"] == "500IA"


def test_no_channel_match_returns_empty_connections(tmp_path):
    channel = '<channel id="310"><connections>' + _connection("310IA", "I", "224.0.31.1", "14310", "A") + "</connections></channel>"
    configPath = tmp_path / "config.xml"
    configPath.write_text(_configXml(channel))

    connections = cme.getConnections("310", str(configPath), "B")

    assert connections["Incremental"] == []


class TestHandleMessage(unittest.TestCase):
    """handleMessage() gates on templateId, then (if given) SecurityID, before writing."""

    def test_wrong_template_id_is_dropped(self):
        message = SimpleNamespace(header={"templateId": 53}, value={"SecurityID": 1})
        with patch.object(cme, "writeMessage") as writeMessage:
            cme.handleMessage(message, msgId=52, securityId=None)
        writeMessage.assert_not_called()

    def test_matching_template_id_with_no_security_filter_is_written(self):
        message = SimpleNamespace(header={"templateId": 53}, value={"SecurityID": 1})
        with patch.object(cme, "writeMessage") as writeMessage:
            cme.handleMessage(message, msgId=53, securityId=None)
        writeMessage.assert_called_once_with(53, message.value)

    def test_matching_template_wrong_security_id_is_dropped(self):
        message = SimpleNamespace(header={"templateId": 53}, value={"SecurityID": 1})
        with patch.object(cme, "writeMessage") as writeMessage:
            cme.handleMessage(message, msgId=53, securityId=999)
        writeMessage.assert_not_called()

    def test_matching_template_and_security_id_is_written(self):
        message = SimpleNamespace(header={"templateId": 53}, value={"SecurityID": 999})
        with patch.object(cme, "writeMessage") as writeMessage:
            cme.handleMessage(message, msgId=53, securityId=999)
        writeMessage.assert_called_once_with(53, message.value)

    def test_snapshot_52_matches_top_level_security_id(self):
        message = SimpleNamespace(header={"templateId": 52}, value={"SecurityID": 999})
        with patch.object(cme, "writeMessage") as writeMessage:
            cme.handleMessage(message, msgId=52, securityId=999)
        writeMessage.assert_called_once_with(52, {"SecurityID": 999})

    def test_incremental_46_filters_entries_and_related_order_ids(self):
        message = SimpleNamespace(
            header={"templateId": 46},
            value={
                "NoMDEntries": [
                    {"SecurityID": 959, "MDEntryType": "Bid"},
                    {"SecurityID": 960, "MDEntryType": "Ask"},
                ],
                "NoOrderIDEntries": [
                    {"ReferenceID": 1, "OrderID": 1001},
                    {"ReferenceID": 2, "OrderID": 1002},
                ],
            },
        )
        expected = {
            "NoMDEntries": [{"SecurityID": 960, "MDEntryType": "Ask"}],
            "NoOrderIDEntries": [{"ReferenceID": 2, "OrderID": 1002}],
        }

        with patch.object(cme, "writeMessage") as writeMessage:
            cme.handleMessage(message, msgId=46, securityId=960)

        writeMessage.assert_called_once_with(46, expected)

    def test_incremental_46_drops_message_without_matching_security_id(self):
        message = SimpleNamespace(
            header={"templateId": 46},
            value={"NoMDEntries": [{"SecurityID": 959}]},
        )
        with patch.object(cme, "writeMessage") as writeMessage:
            cme.handleMessage(message, msgId=46, securityId=960)
        writeMessage.assert_not_called()


def test_load_template_returns_definition_with_matching_id(tmp_path):
    schemaPath = tmp_path / "schema.xml"
    schemaPath.write_text(
        '<schema xmlns="urn:test">'
        '<message name="First" id="46"/>'
        '<message name="Second" id="53"/>'
        '</schema>'
    )

    template = cme.loadTemplate(53, str(schemaPath))

    assert template.get("name") == "Second"
    assert template.get("id") == "53"


def test_load_template_raises_for_unknown_id(tmp_path):
    schemaPath = tmp_path / "schema.xml"
    schemaPath.write_text('<schema><message name="First" id="46"/></schema>')

    with pytest.raises(ValueError, match="No template with id 53"):
        cme.loadTemplate(53, str(schemaPath))


def test_parse_data_uses_template_fields_and_groups(tmp_path):
    schemaPath = tmp_path / "schema.xml"
    schemaPath.write_text(
        '<schema><message id="46">'
        '<field name="TransactTime"/>'
        '<group name="NoMDEntries">'
        '<field name="SecurityID"/>'
        '<field name="MDEntryPx"/>'
        '</group>'
        '</message></schema>'
    )
    template = cme.loadTemplate(46, str(schemaPath))
    data = {
        "TransactTime": 123,
        "NotInTemplate": "ignored",
        "NoMDEntries": [
            {"SecurityID": 959, "MDEntryPx": {"mantissa": 59970000000000}, "extra": True},
            {"SecurityID": 960, "MDEntryPx": {"mantissa": 59980000000000}},
        ],
    }

    parsed = cme.parseData(data, template)

    assert parsed == {
        "TransactTime": 123,
        "NoMDEntries": [
            {"SecurityID": 959, "MDEntryPx": {"mantissa": 59970000000000}},
            {"SecurityID": 960, "MDEntryPx": {"mantissa": 59980000000000}},
        ],
    }


def test_parse_data_supports_snapshot_full_refresh_52():
    template = cme.loadTemplate(52)
    data = {
        "SecurityID": 959,
        "TradeDate": 20600,
        "HighLimitPrice": {"mantissa": 60000000000000},
        "NoMDEntries": [
            {"MDEntryPx": {"mantissa": 59970000000000}, "MDEntryType": "Bid", "extra": True},
        ],
    }

    parsed = cme.parseData(data, template)

    assert parsed == {
        "SecurityID": 959,
        "TradeDate": 20600,
        "HighLimitPrice": {"mantissa": 60000000000000},
        "NoMDEntries": [
            {"MDEntryPx": {"mantissa": 59970000000000}, "MDEntryType": "Bid"},
        ],
    }


def test_filter_by_security_id_matches_snapshot_52_fixture():
    fixturePath = Path(cme.__file__).parent / "cmeConfigs" / "SnapshotFullRefresh52.json"
    data = json.loads(fixturePath.read_text())
    template = cme.loadTemplate(52)

    assert cme.filterBySecurityId(data["SecurityID"], data, template) == data
    assert cme.filterBySecurityId(data["SecurityID"] + 1, data, template) is None


def test_filter_by_security_id_matches_incremental_46_fixture():
    fixturePath = Path(cme.__file__).parent / "cmeConfigs" / "MDIncrementalRefreshBook46.json"
    data = json.loads(fixturePath.read_text())
    template = cme.loadTemplate(46)

    assert cme.filterBySecurityId(959, data, template) == data
    assert cme.filterBySecurityId(960, data, template) is None


def test_handle_message_parses_incremental_refresh_book_46():
    message = SimpleNamespace(
        header={"templateId": 46},
        value={
            "TransactTime": 123,
            "MatchEventIndicator": ["LastQuoteMsg"],
            "NoMDEntries": [
                {"SecurityID": 959, "TradeableSize": 5, "MDEntryType": "Bid", "extra": True},
            ],
            "NoOrderIDEntries": [
                {"OrderID": 1001, "ReferenceID": 1, "OrderUpdateAction": "Update", "extra": True},
            ],
        },
    )
    expected = {
        "TransactTime": 123,
        "MatchEventIndicator": ["LastQuoteMsg"],
        "NoMDEntries": [
            {"SecurityID": 959, "TradeableSize": 5, "MDEntryType": "Bid"},
        ],
        "NoOrderIDEntries": [
            {"OrderID": 1001, "ReferenceID": 1, "OrderUpdateAction": "Update"},
        ],
    }

    with patch.object(cme, "writeMessage") as writeMessage:
        cme.handleMessage(message, msgId=46, securityId=None)

    writeMessage.assert_called_once_with(46, expected)


def test_write_message_appends_rather_than_truncates(tmp_path, monkeypatch):
    logFile = tmp_path / "messages_snapshot.log"
    monkeypatch.setattr(cme, "LOG_FILE", str(logFile))

    cme.writeMessage(53, {"SecurityID": 1})
    cme.writeMessage(53, {"SecurityID": 2})

    lines = logFile.read_text().splitlines()
    assert len(lines) == 2
    assert "SecurityID" in lines[0]


def _packet(messages: list[bytes]) -> bytes:
    """Build one MDP3 packet: 12-byte header + size-prefixed messages + zero-size end marker."""
    header = struct.pack("<IQ", 1, 0)  # seqNum (uint32) + sendingTime (uint64)
    body = b"".join(struct.pack("<H", len(m) + 2) + m for m in messages)
    return header + body + struct.pack("<H", 0)


class TestReadMessages(unittest.TestCase):
    """readMessages() frames each packet into size-prefixed SBE messages and applies templateIds."""

    def test_decodes_each_message_and_dispatches_matching_template_ids(self):
        packet = _packet([b"AAAA", b"BB"])
        sock = MagicMock()
        sock.recvfrom.side_effect = [(packet, None), SystemExit]

        decodedMessages = [
            SimpleNamespace(header={"templateId": 53}, value={}),
            SimpleNamespace(header={"templateId": 46}, value={}),
        ]
        schema = MagicMock()
        schema.decode.side_effect = decodedMessages

        with patch.object(cme, "handleMessage") as handleMessage:
            with self.assertRaises(SystemExit):
                cme.readMessages(sock, schema, templateIds={53}, msgId=53, securityId=None)

        handleMessage.assert_called_once_with(decodedMessages[0], 53, None, None)

    def test_no_template_filter_dispatches_every_message(self):
        packet = _packet([b"AAAA", b"BB"])
        sock = MagicMock()
        sock.recvfrom.side_effect = [(packet, None), SystemExit]

        decodedMessages = [
            SimpleNamespace(header={"templateId": 53}, value={}),
            SimpleNamespace(header={"templateId": 46}, value={}),
        ]
        schema = MagicMock()
        schema.decode.side_effect = decodedMessages

        with patch.object(cme, "handleMessage") as handleMessage:
            with self.assertRaises(SystemExit):
                cme.readMessages(sock, schema, templateIds=None, msgId=53, securityId=None)

        handleMessage.assert_has_calls([
            call(decodedMessages[0], 53, None, None),
            call(decodedMessages[1], 53, None, None),
        ])
        
    
    def test_filterBySecurityId(self):
        """
        Test that filterBySecurityId correctly filters messages by SecurityID.
        """
        template = ET.Element("message")
        ET.SubElement(template, "field", name="SecurityID")

        data = {"SecurityID": 123}
        filtered = cme.filterBySecurityId(123, data, template)
        assert filtered == data

        filtered = cme.filterBySecurityId(456, data, template)
        assert filtered is None
