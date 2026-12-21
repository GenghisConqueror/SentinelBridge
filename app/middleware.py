import os

from dotenv import load_dotenv
from starlette.responses import JSONResponse

load_dotenv()

MAX_REQUEST_BYTES = int(
    os.getenv("MAX_REQUEST_BYTES", "262144")
)


class RequestSizeMiddleware:

    def __init__(self, app):
        self.app = app

    async def __call__(
        self, scope, receive, send
    ):

        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        if scope["method"] != "POST":
            await self.app(scope, receive, send)
            return

        body = bytearray()

        while True:

            message = await receive()

            if message["type"] == "http.disconnect":
                return

            chunk = message.get("body", b"")

            if len(body) + len(chunk) > MAX_REQUEST_BYTES:

                response = JSONResponse(
                    status_code=413,
                    content={
                        "detail": "Request body too large"
                    }
                )

                await response(scope, receive, send)
                return

            body.extend(chunk)

            if not message.get("more_body", False):
                break

        delivered = False

        async def replay_receive():

            nonlocal delivered

            if not delivered:

                delivered = True

                return {
                    "type": "http.request",
                    "body": bytes(body),
                    "more_body": False
                }

            return await receive()

        await self.app(
            scope,
            replay_receive,
            send
        )