"""Forwards TCP connections to a server and saves what the client sends, one file for each connection."""

import asyncio
import sys

target, prefix = sys.argv[1:]
count = 0


async def copy(reader, writer, file=None):
    while data := await reader.read(65536):
        if file:
            file.write(data)
            file.flush()
        writer.write(data)
        await writer.drain()
    writer.close()


async def forward(client_reader, client_writer):
    global count
    count += 1
    with open(f"{prefix}-{count}.bin", "wb") as file:
        server_reader, server_writer = await asyncio.open_connection(target, 5672)
        await asyncio.gather(
            copy(client_reader, server_writer, file), copy(server_reader, client_writer), return_exceptions=True)


async def main():
    server = await asyncio.start_server(forward, "0.0.0.0", 5672)
    print("listening", flush=True)
    await server.serve_forever()


asyncio.run(main())
