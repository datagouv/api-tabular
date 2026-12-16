from aiohttp import ClientSession, web
from aiohttp.web import StreamResponse
from aiohttp.web_request import Request

from tabular_api import config
from tabular_api.core.error import QueryException, handle_exception
from tabular_api.core.utils import process_total


async def stream_data(
    session: ClientSession,
    request: Request,
    url: str,
    accept_format: str,
    response_headers: dict,
) -> StreamResponse:
    res = await session.head(f"{url}&limit=1&", headers={"Prefer": "count=exact"})
    if not res.ok:
        handle_exception(res.status, "Database error", await res.json(), None)
    total = process_total(res)
    if total > config.BATCH_SIZE:
        raise QueryException(
            403,
            None,
            "Output is too long",
            f"The output has more than {config.BATCH_SIZE} rows, please consider downloading the source file directly",
        )
    response = web.StreamResponse(headers=response_headers)
    await response.prepare(request)

    async with session.get(
        url=f"{url}&limit={config.BATCH_SIZE}", headers={"Accept": accept_format}
    ) as res:
        if not res.ok:
            handle_exception(res.status, "Database error", await res.json(), None)
        async for chunk in res.content.iter_chunked(1024):
            await response.write(chunk)
        await response.write(b"\n")

    await response.write_eof()
    return response
