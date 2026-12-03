# Local API SDK

This repository owns the language-independent plugin interface and the Python reference SDK.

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


## Install and develop

Use Python 3.11 or later on Linux and install into a virtual environment with
`.venv/bin/python -m pip install .`. The library runs inside the supervised
worker process and needs no service configuration or bearer credentials. The
example [plugin manifest](examples/example/plugin.json) lists the capabilities
the host must approve. Uninstall with `.venv/bin/python -m pip uninstall
local-api-sdk`. Independently bundled workers have their own SDK copy.

The [Local API engine](https://github.com/knittingcode/local-api) supervises
workers. The [Thunderbird plugin](https://github.com/knittingcode/local-api-plugin-thunderbird)
vendors the SDK into its worker bundle. SDK 0.1.0 implements wire 1.0 for engine
0.1.0. Update the checked-in dependency pins after validating compatibility.

CI installs the library, compiles Python sources, validates schemas and wire
behavior, and builds and exercises the example worker. Before a manual SDK
release, run the suite, update the version and changelog, and run integration
against the engine. A worker launched directly lacks the supervised socket.
For admission problems, check the plugin diagnostics and the declared wire
version, permissions and contract digest. See [Contributing](CONTRIBUTING.md)
and [Security](SECURITY.md).
