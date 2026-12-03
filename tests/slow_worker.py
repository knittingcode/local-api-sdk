"""A cooperative slow handler for protocol deadline and cancellation tests."""

from local_api_sdk import DescriptorChannel, Response, run_worker


def slow(request, publish):
    request.cancelled.wait(timeout=2)
    return Response(200, {"finished": True})


run_worker(
    DescriptorChannel(), plugin_id="protocol-test", release="0.1.0",
    contract_sha256="0" * 64, handlers={"slow": slow},
)
