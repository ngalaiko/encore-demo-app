"""The public API gateway."""

import asyncio

import encore
from encore import gateway


class DemoGateway(gateway.Middleware):
    async def on_request(self, req: gateway.Request) -> None:
        req.set_attributes({"demo.gateway": "api"})


async def main() -> None:
    await encore.start()
    await gateway.serve(DemoGateway())


if __name__ == "__main__":
    asyncio.run(main())
