# CME Exchange Gateway Environment

## Gateway Hosts

Use one of the following hosts for SSH access:

| Environment | Gateway hostname |
| --- | --- |
| STAGE | `ntc-dc-stage-exch-gw-mkdt` |
| PROD | `ntc-dc-prod-exch-gw-mkdt` |

Connect to the STAGE gateway for testing and validation:

```bash
ssh ntc-dc-stage-exch-gw-mkdt
```

Connect to the PROD gateway only when the market data consumer must run in the PROD environment:

```bash
ssh ntc-dc-prod-exch-gw-mkdt
```

Find the applicable SSH private key in 1Password before connecting.

## CME Configuration Files

The gateway configuration files are stored under:

```text
/home/ntcstaging/configs
```

The directory contains:

- `config.xml`: channel connection details, including channel IDs, feed types, feed sides,
  multicast addresses, and ports.
- `templates_FixBinary.xml`: FIX SBE schemas used to decode CME market data messages.

For example:

```bash
ls -l /home/ntcstaging/configs/config.xml
ls -l /home/ntcstaging/configs/templates_FixBinary.xml
```

The process user must have read permission for both files.

## STAGE and PROD Market Data Sources

Both the STAGE and PROD gateways currently use the same `config.xml` file. As a result, they
currently connect to the same CME market data source.

The gateway hostname identifies the environment where the consumer process runs, but it does not
currently point to a separate STAGE or PROD market data feed configuration. Confirm the
deployment and environment settings before starting a consumer in PROD.
