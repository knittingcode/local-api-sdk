# Local API SDK

This repository owns the language-independent plugin interface and the future reference SDK.

- [Protocol draft](docs/protocol.md)
- [Contract profile and SDK design](docs/contracts.md)
- [Manifest schema](schemas/manifest.schema.json) and [example bundle metadata](examples/plugin.json)

## Python worker SDK 0.1.0

The worker SDK implements the protocol 1.0 worker handshake, request dispatch,
cancellation, ping/pong and event publication. It uses only the Python standard
library at runtime. The session runner accepts a channel interface, and the Linux
binding uses the supervised descriptor 3. The engine is responsible for launch
approval, validation against the installed contract, HTTP authorization and SSE.

Build the example from this checkout with Python 3.11 or later:

```sh
python3 examples/example/build.py /tmp/local-api-example
```

The generated bundle contains `plugin.json`, `openapi.json` and an executable
`bin/example` zip application. The executable needs `/usr/bin/python3` on the
target system and a supervisor that passes a connected Unix stream on descriptor
3. The worker declares `/hello`, `/status` and `/echo/{value}`, and emits
`example/greeting.sent.v1` when `hello` runs.

Run the suite from the SDK checkout:

```sh
python3 -m venv .venv
.venv/bin/python -m pip install 'jsonschema==4.23.0'
.venv/bin/python -m unittest discover -s tests -v
```

Tests launch the built executable with a real inherited socket pair and a test
supervisor. They exercise the protocol and the example independently of HTTP.
