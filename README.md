# CMEMarketData

This repository holds Risk system market data related scripts.

## cmeReadMessagesSnapshot.py

Joins a CME MDP3 multicast feed (Incremental, Snapshot, Snapshot-MBO, or Replay) and decodes SBE
messages with the [`sbe`](https://github.com/kizzx2/sbe-python) library, logging the ones that
match a template ID (and, optionally, a `SecurityID`) to a file. It has no database / `ntccore` /
process-monitor dependencies — extend `handleMessage()` in the script to do real work.

### Repository layout

- `cmeReadMessagesSnapshot.py`: the script.
- `cmeConfigs/`: CME channel/connection config (`config.xml`) and SBE template schema
  (`templates_FixBinary.xml`) the script reads at runtime.
- `tests/unitTests/`: unit tests, mirroring the production layout (flat, at repo root).
- `pyproject.toml`: `ruff` and `pytest` configuration.
- `pyrightconfig.json`: `pyright`/`basedpyright` configuration.
- `requirements.txt`: runtime dependencies.

## Setup

Prerequisites: Python 3.11, and `ruff`, `pyright` (or `basedpyright`), and `pytest`.

```bash
python3.11 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
pip install ruff basedpyright pytest
```

Setup is complete when `python3.11 -c "import sbe, xmltodict"` exits zero.

## Commands

Run these commands from the repository root.

| Outcome | Command | Done when |
| --- | --- | --- |
| Lint | `ruff check .` | The command exits zero. |
| Type-check | `basedpyright` | The command reports no errors in the files you changed. It uses `pyrightconfig.json`. |
| Run the tests | `pytest tests/unitTests/ -svv` | The suite exits zero. |
| Run the script | `python3.11 cmeReadMessagesSnapshot.py -e STAGE -v -c 310 -l 10.0.0.5 -n cmeConfigs/config.xml -b cmeConfigs/templates_FixBinary.xml -s Snapshot-MBO -f A -j 53` | The script joins the multicast group and logs matching messages to `messages_snapshot.log` (or `--logfileName`). |

### CLI flags

| Flag | Meaning |
| --- | --- |
| `-e/--environment` | environment label, e.g. `STAGE` (informational only; not resolved against any config) |
| `-v/--verbose` | enable extra logging (packet-level info, connection details) |
| `-c/--channel` | CME channel ID, e.g. `310` (required) |
| `-l/--localInterface` | local interface IP used to join multicast (required) |
| `-n/--channelsConfig` | CME channels config XML, e.g. `cmeConfigs/config.xml` (required) |
| `-b/--sbeSchema` | SBE schema XML, e.g. `cmeConfigs/templates_FixBinary.xml` (required) |
| `-s/--source` | feed type: `Incremental` (default), `Snapshot`, `Snapshot-MBO`, or `Replay` |
| `-f/--feed` | feed side: `A` (default) or `B` |
| `-t/--templateIds` | only handle these template IDs (default: all) |
| `-i/--securityId` | only handle messages with this `SecurityID` |
| `-j/--msgId` | only handle messages with this template/message ID (required) |
| `--logfileName` | log file name (default `messages_snapshot.log`) |

## Architecture

The script is a single flat module:

1. `getConnections()` parses the channels config XML and returns the Incremental/Snapshot/Replay
   connections for the requested channel and feed side.
2. `createSocket()` opens a UDP socket and joins the multicast group on the given local interface.
3. `readMessages()` reads MDP3 packets, strips the packet header, and decodes each SBE message in
   the packet with the schema loaded from the SBE template XML.
4. `handleMessage()` / `writeMessage()` filter by template ID and `SecurityID` and append matches to
   the log file.

The snapshot feed loops continuously and its packet sequence numbers can repeat each cycle, so
`readMessages()` intentionally does not dedupe by packet sequence number (that would drop every
cycle after the first).

## Change rules

- Keep changes within the requested outcome. Make minimal, targeted edits that follow the existing
  patterns.
- Preserve CLI flag names and meanings. A breaking change needs an explicit request.
- Add or update tests under `tests/unitTests/` for changed behavior.
- Do not add a database, `ntccore`, or process-monitor dependency to this script — that is the
  point of keeping it in its own repository.
