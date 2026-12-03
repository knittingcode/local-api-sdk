"""Generic example plugin entry point."""

import hashlib

from local_api_sdk import DescriptorChannel, Response, run_worker


def hello(request, publish):
    publish("greeting.sent.v1", {"message": "Hello from Local API"})
    return Response(200, {"message": "Hello from Local API"})


def status(request, publish):
    return Response(200, {"status": "ready"})


def echo(request, publish):
    return Response(200, {"value": request.path["value"]})


def main():
    from importlib.resources import files

    contract = files("example_contract").joinpath("openapi.json").read_bytes()
    run_worker(
        DescriptorChannel(),
        plugin_id="example",
        release="0.1.0",
        contract_sha256=hashlib.sha256(contract).hexdigest(),
        handlers={"hello": hello, "status": status, "echo": echo},
        topics=("greeting.sent.v1",),
    )
