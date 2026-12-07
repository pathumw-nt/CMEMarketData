#!/usr/bin/python3.11
"""
cmeReadMessagesSnapshot.py joins a CME MDP3 multicast feed and prints/logs decoded SBE messages.

It has no database / ntccore / process-monitor dependencies; extend handleMessage() to do real work.

Example:
    python3 cmeReadMessagesSnapshot.py -e STAGE -v -c 310 -l 10.0.0.5 -n config.xml -b templates_FixBinary.xml -s Snapshot-MBO -f A
"""

import argparse
import os
import signal
import socket
import struct
import sys
import xmltodict
import sbe
from datetime import datetime, timezone


BUFF_SIZE           = 8192
HEADER_OFFSET       = 12  # MDP3 packet header: MsgSeqNum (uint32) + SendingTime (uint64)
MESSAGE_SIZE_OFFSET = 2   # each message is prefixed with a uint16 size that includes these 2 bytes
LOG_FILE            = "messages_snapshot.log"

SOURCE_TYPES = {"Incremental": "I", "Snapshot": "S", "Replay": "N", "Snapshot-MBO": "SMBO"}


def terminate(*args):
    raise SystemExit


def getConnections(channelId: str, channelsConfigFile: str, feed: str) -> dict:
    """Return {"Incremental": [...], "Snapshot": [...], "Replay": [...]} for the channel and feed side (A or B)."""
    connections = {name: [] for name in SOURCE_TYPES}
    with open(channelsConfigFile, "r") as file:
        channels = xmltodict.parse(file.read())["configuration"]["channel"]
    for channel in channels:
        if channel["@id"] != channelId:
            continue
        conns = channel["connections"]["connection"]
        if isinstance(conns, dict):
            conns = [conns]
        for connection in conns:
            if connection.get("feed") != feed:
                continue
            for name, code in SOURCE_TYPES.items():
                if connection["type"]["@feed-type"] == code:
                    connections[name].append(connection)
        break
    return connections


def createSocket(connection: dict, localInterface: str, verbose: bool = False) -> socket.socket:
    """Create a UDP socket and join the multicast group on the given local interface."""
    host = connection["ip"]
    port = int(connection["port"])
    if verbose:
        print(f"Joining {host}:{port} on interface {localInterface}", file=sys.stderr)

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind((host, port))

    mreq = struct.pack("4s4s", socket.inet_aton(host), socket.inet_aton(localInterface))
    sock.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, mreq)
    return sock


def handleMessage(message, msgId, securityId) -> None:
    """Hook for message processing. message.header has templateId etc; message.value is the decoded body."""
    templateId = message.header["templateId"]
    # SnapshotFullRefreshOrderBook53, MDIncrementalRefreshBook46, MDIncrementalRefreshTradeSummary48
    if templateId != msgId:
        return
    """
    {'LastMsgSeqNumProcessed': 20781783, 'TotNumReports': 15, 'SecurityID': 10252,
    """
    if securityId is None:
        writeMessage(templateId, message.value)
    else:
        if message.value.get("SecurityID") != securityId:
            return
        writeMessage(templateId, message.value)


def writeMessage(templateId, entry) -> None:
    # "a" (append): "w" truncated the file on every message, so only the last one survived.
    with open(LOG_FILE, "a") as f:
        f.write(f"templateId: {templateId} | timestamp : {datetime.now(timezone.utc)} | Message: {entry}\n")


def readMessages(sock: socket.socket, schema: sbe.Schema, templateIds: set | None, verbose: bool = False, securityId: int = None, msgId: int = None) -> None:
    # No packet-sequence dedupe here: the snapshot feed loops continuously, and its packet
    # sequence numbers can repeat each cycle, so skipping "seen" numbers would drop every
    # cycle after the first. (A/B arbitration is only needed when reading both sides.)
    while True:
        data, _ = sock.recvfrom(BUFF_SIZE)
        seqNum   = int.from_bytes(data[:4], byteorder="little", signed=False)
        sendTime = int.from_bytes(data[4:HEADER_OFFSET], byteorder="little", signed=False)

        if verbose:
            print(f"packet seq={seqNum} sent={datetime.fromtimestamp(sendTime / 10**9, timezone.utc)} bytes={len(data)}")

        offset = HEADER_OFFSET
        msgCount = 0
        while len(data) > offset:
            messageSize = int.from_bytes(data[offset:offset + MESSAGE_SIZE_OFFSET], byteorder="little", signed=False)
            if messageSize == 0:
                break
            message = schema.decode(data[offset + MESSAGE_SIZE_OFFSET:offset + messageSize])
            offset += messageSize

            if templateIds and message.header["templateId"] not in templateIds:
                continue
            handleMessage(message, msgId, securityId)
            msgCount += 1
        print(f"processed {msgCount} messages in packet seq={seqNum}")


def main():
    parser = argparse.ArgumentParser(description="Connect to a CME MDP3 multicast channel and print SBE messages.")
    # -e/-v are accepted for CLI parity with cmeSettlements.py (same deploy/launch wrapper invokes
    # both); this skeleton has no ntccore/process-monitor dependency, so -e is informational only
    # (printed, not resolved against GV.FCMEnvironment) and -v simply toggles extra logging.
    parser.add_argument("-e", "--environment",    help="environment label, e.g. STAGE (informational only; not resolved against ntccore)")
    parser.add_argument("-v", "--verbose",        action="store_true", help="enable extra logging (packet-level info, connection details)")
    parser.add_argument("-c", "--channel",        required=True, help="CME channel ID, e.g. 310")
    parser.add_argument("-l", "--localInterface", required=True, help="local interface IP used to join multicast")
    parser.add_argument("-n", "--channelsConfig", required=True, help="CME channels config XML (config.xml)")
    parser.add_argument("-b", "--sbeSchema",      required=True, help="SBE schema XML (templates_FixBinary.xml)")
    parser.add_argument("-s", "--source",         default="Incremental", choices=list(SOURCE_TYPES), help="feed type (default Incremental)")
    parser.add_argument("-f", "--feed",           default="A", type=str.upper, choices=["A", "B"], help="feed side (default A)")
    parser.add_argument("-t", "--templateIds",    type=int, nargs="*", help="only handle these template IDs (default all)")
    parser.add_argument("--logfileName",    help="log file name (default messages_snapshot_mbp_all.log)")
    parser.add_argument("-i", "--securityId",    type=int, help="only handle messages with this SecurityID")
    parser.add_argument("-j", "--msgId",    type=int, required=True, help="only handle messages with this msgId")
    args = parser.parse_args()

    signal.signal(signal.SIGTERM, terminate)
    signal.signal(signal.SIGINT, terminate)

    if args.verbose:
        print(f"Environment: {args.environment}, channel: {args.channel}, source: {args.source}, feed: {args.feed}", file=sys.stderr)

    connections = getConnections(args.channel, args.channelsConfig, args.feed)
    if not connections[args.source]:
        raise ValueError(f"No CME {args.source} connections for channel {args.channel} feed {args.feed}")

    with open(args.sbeSchema, "r") as f:
        schema = sbe.Schema.parse(f)

    if args.logfileName:
        global LOG_FILE
        LOG_FILE = args.logfileName

    # Start each run with a clean file: "a" (append) in writeMessage only adds to it, so a
    # stale file from a previous run would otherwise make old and new records indistinguishable.
    if os.path.exists(LOG_FILE):
        os.remove(LOG_FILE)

    sock = createSocket(connections[args.source][0], args.localInterface, verbose=args.verbose)
    try:
        readMessages(sock, schema, set(args.templateIds) if args.templateIds else None, verbose=args.verbose, securityId=args.securityId, msgId=args.msgId)
    except SystemExit:
        print("Stopping...", file=sys.stderr)
    finally:
        sock.close()


if __name__ == "__main__":
    main()