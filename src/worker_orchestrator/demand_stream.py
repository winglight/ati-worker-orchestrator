"""Ensure on-demand subscription generators release their waiters on disconnect."""
import anyio
from fastapi.responses import StreamingResponse


class DemandStreamingResponse(StreamingResponse):
    async def __call__(self, scope, receive, send):
        try:
            await super().__call__(scope, receive, send)
        finally:
            with anyio.CancelScope(shield=True):
                with anyio.move_on_after(10):
                    close = getattr(self.body_iterator, "aclose", None)
                    if close:
                        await close()
