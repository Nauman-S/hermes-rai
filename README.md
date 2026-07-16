# Hermes Cloud Relay

A [Hermes Agent](https://github.com/nousresearch/hermes-agent) **platform plugin** that bridges a
Hermes instance to a remote **Cloud Relay** server over HTTP long-poll. The agent **dials out**
to the relay (NAT/firewall friendly — no inbound ports), receives browser chat requests, and
streams replies back.

## How it works

```
 Browser UI ──▶ Relay server ──(long-poll /api/poll)──▶  Hermes
            ◀── (/api/respond | /api/push) ◀───────────  CloudRelayAdapter
```

- **Inbound**: `_poll_loop` long-polls `GET /api/poll` with a bearer token. `204` = re-poll,
  `401` = bad token (stops), a JSON body = a base64-encoded OpenAI request frame that is decoded
  and handed to the agent. Reconnects with exponential backoff `[1,2,4,8,16,30]`s.
- **Outbound**: replies to the active request go to `POST /api/respond` (`type:"end"`);
  out-of-band messages (e.g. cron) go to `POST /api/push`.

## Install

```bash
hermes plugins install Nauman-S/hermes-rai
```

This clones the plugin into `~/.hermes/plugins/` and interactively prompts for the two required
values (saved to your `.env`):

| Variable | Description |
|---|---|
| `CLOUD_RELAY_URL` | HTTPS relay server base URL, e.g. `https://relay.example.com` (`http://` is accepted only for loopback development) |
| `CLOUD_RELAY_TOKEN` | Bearer token issued by the relay web UI (kept secret) |

### Enable it

User-installed platform plugins are **trust-gated** — disabled until you allow them. In
`~/.hermes/config.yaml`:

```yaml
plugins:
  enabled: ["cloud-relay-platform"]   # allow this untrusted plugin
platforms:
  cloud-relay:
    enabled: true
    extra:
      relay_url: https://relay.example.com
      token: <token>                  # or rely on CLOUD_RELAY_TOKEN from .env
```

Then verify and run:

```bash
hermes plugins list      # cloud-relay should be listed
hermes gateway           # starts polling the relay
```

## Requirements

- Hermes Agent with the gateway/messaging extra (`aiohttp`).

## Layout

| File | Purpose |
|---|---|
| `plugin.yaml` | Manifest — `kind: platform`, declares `requires_env` |
| `__init__.py` | `register(ctx)` → `ctx.register_platform("cloud-relay", ...)` |
| `adapter.py` | `CloudRelayAdapter(BasePlatformAdapter)` — the long-poll bridge |

## License

MIT
