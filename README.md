# CMEMarketData

CMEMarketData contains tools for consuming CME MDP3 multicast market data and decoding FIX SBE
messages. The repository also contains the channel configuration and SBE templates used by the
test scripts.

## Script

`cmeReadMessagesSnapshot.py` joins a CME multicast channel and writes matching decoded messages to
a log file.

The script supports:

- Incremental, Snapshot, Snapshot-MBO, and Replay sources.
- CME feed A and feed B.
- Filtering by SBE template ID.
- Optional filtering by `SecurityID`.
- Verbose packet-level logging.

See [CME Exchange Gateway Environment](cme_environment_setup.md) for gateway hosts and
configuration file locations.

## Prerequisites

- SSH access to an exchange gateway.
- Python 3.11.
- Read access to `/home/ntcstaging/configs/config.xml`.
- Read access to `/home/ntcstaging/configs/templates_FixBinary.xml`.
- Network connectivity to the selected CME multicast address.

## Setup

Clone the repository on the gateway:

```bash
git clone https://github.com/pathumw-nt/CMEMarketData
cd CMEMarketData
```

Create a virtual environment and install the dependencies:

```bash
python3.11 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

The script requires:

- `sbe`: decodes FIX SBE messages.
- `xmltodict`: reads channel connection details from `config.xml`.

## Repository Layout

```text
cmeReadMessagesSnapshot.py
cmeConfigs/
  config.xml
  templates_FixBinary.xml
cme_environment_setup.md
requirements.txt
pyproject.toml
pyrightconfig.json
tests/
```

## Select the Local Interface

List IPv4 interfaces:

```bash
ip -4 -br addr show
```

Select the interface that has connectivity to the CME multicast network. For example:

```text
172.22.10.177
```

Pass this address to `-l/--localInterface`. It is the IP address of the local gateway interface
used to join the multicast group, not the CME multicast address.

## Identify the Channel and Feed

Find the required channel, source, feed side, multicast address, and port in `config.xml`.

For example, channel `316` has this Snapshot feed on feed A:

```xml
<connection id="316SA">
  <type feed-type="S">Snapshot</type>
  <protocol>UDP/IP</protocol>
  <ip>224.0.31.28</ip>
  <host-ip>205.209.222.88</host-ip>
  <host-ip>205.209.222.78</host-ip>
  <port>14316</port>
  <feed>A</feed>
</connection>
```

The script reads this record using:

| Argument | Example | Purpose |
| --- | --- | --- |
| `-c/--channel` | `316` | CME channel ID |
| `-s/--source` | `Snapshot` | Feed type |
| `-f/--feed` | `A` | Feed A or feed B |
| `-l/--localInterface` | `172.22.10.177` | Local interface used to join the multicast group |

Supported source values are `Incremental`, `Snapshot`, `Snapshot-MBO`, and `Replay`.

## Run the Script

This example starts a Snapshot consumer for channel `316`, feed A:

```bash
source /home/ntcstaging/.bashrc

nohup /home/ntcstaging/RiskSystemMDTest/cmeReadMessagesSnapshot.py \
  -e STAGE \
  -v \
  -c 316 \
  -l 172.22.10.177 \
  -n ~/configs/config.xml \
  -b ~/configs/templates_FixBinary.xml \
  -s Snapshot \
  -f A \
  --msgId 52 \
  --logfileName cme_messages_snapshot_mbp_316_CME_Globex_Commodity_Futures.log \
  > cmeReadMessagesSnapshotMBP_316.log 2>&1 &
```

Before running the command, confirm that `/home/ntcstaging/RiskSystemMDTest` contains the script
and that `~/configs/config.xml` resolves to `/home/ntcstaging/configs/config.xml`.

The command connects to:

- Channel: `316`
- Source: `Snapshot`
- Feed: `A`
- Multicast address: `224.0.31.28`
- Port: `14316`
- Template/message ID: `52`

### Filtering Messages

`-j/--msgId` is required. It is the SBE template ID that `handleMessage()` compares against the
decoded message template ID.

Common template IDs include:

| Template ID | SBE template |
| --- | --- |
| `46` | `MDIncrementalRefreshBook46` |
| `48` | `MDIncrementalRefreshTradeSummary48` |
| `52` | `SnapshotFullRefresh52` |
| `53` | `SnapshotFullRefreshOrderBook53` |

Use `-t/--templateIds` to admit multiple template IDs before dispatch:

```bash
-t 52 53
```

Use `-i/--securityId` to retain only messages with a matching `SecurityID`:

```bash
-j 53 -t 53 -i 10252
```

For snapshots, the top-level `SecurityID` is matched. For incremental book messages, only matching
`NoMDEntries` and their referenced `NoOrderIDEntries` are retained.

## Output

The script removes an existing output file at startup and appends matching messages to the file
selected by `--logfileName`.

Each line includes:

- the template ID;
- the UTC timestamp;
- the decoded message dictionary.

Example:

```text
templateId: 52 | timestamp : 2026-12-06 10:15:30+00:00 | Message: {...}
```

Standard output and standard error are written to the `nohup` log, for example:

```text
cmeReadMessagesSnapshotMBP_316.log
```

With `-v/--verbose`, the consumer log includes packet sequence numbers, sending times, packet byte
counts, and multicast join details.

## Monitoring

Confirm that the process is running:

```bash
ps -ef | grep cmeReadMessagesSnapshot.py
```

Follow the consumer log:

```bash
tail -f cmeReadMessagesSnapshotMBP_316.log
```

Follow the decoded message log:

```bash
tail -f cme_messages_snapshot_mbp_316_CME_Globex_Commodity_Futures.log
```

If verbose logging remains empty, verify the interface address, multicast route, channel, source,
and feed side.

## Stopping the Script

Find the process ID:

```bash
ps -ef | grep cmeReadMessagesSnapshot.py
```

Stop it with `SIGINT` or `SIGTERM`:

```bash
kill -INT <process-id>
# or
kill -TERM <process-id>
```

The script closes the UDP socket and prints `Stopping...` on shutdown. Do not use `kill -9`; it
prevents the normal shutdown path.

## Troubleshooting

### `No CME <source> connections for channel <channel> feed <feed>`

The `-c`, `-s`, and `-f` values do not match an entry in `config.xml`. Check:

- the `<channel id="...">` value;
- the `<type feed-type="...">` value;
- the `<feed>...</feed>` value.

### The script starts but no messages are logged

Check:

- `-j/--msgId` matches the decoded message template;
- `-t/--templateIds` does not exclude the template;
- `-i/--securityId` does not filter out the instrument;
- the channel, source, and feed are active;
- the gateway has a multicast route;
- the local interface IP is correct.

### Configuration files cannot be opened

Verify the paths passed to `-n/--channelsConfig` and `-b/--sbeSchema`. Both files must exist and
the process user must have read permission.

## Development

Run checks from the repository root:

```bash
ruff check .
basedpyright
pytest tests/unitTests/ -svv
```
