#!/usr/bin/env python3
"""Per-connection rate-limiting TCP proxy - used ONLY to emulate a link where a single TCP connection is limited
(window/RTT/shaping) so the effect of parallel connections can be studied on one machine.
   python3 throttle_proxy.py --listen 10000 --target 9000 --rate-mbps 10 --delay-ms 5
Every client connection gets its own server connection; server->client data is paced to --rate-mbps per connection
and every new connection waits --delay-ms before it is forwarded (emulated connection-setup round trip)."""
import argparse, asyncio, time

async def pump(reader, writer, rate):
    try:
        due = time.monotonic()
        while True:
            data = await reader.read(16384)
            if not data: break
            writer.write(data); await writer.drain()
            if rate:
                due += len(data) / rate
                now = time.monotonic()
                if due > now: await asyncio.sleep(due - now)
                else: due = now                     # no credit is accumulated while idle
    except (ConnectionError, asyncio.CancelledError):
        pass
    finally:
        try: writer.close()
        except Exception: pass

async def handle(cr, cw, target, rate, delay):
    await asyncio.sleep(delay)
    try: sr, sw = await asyncio.open_connection("127.0.0.1", target)
    except OSError: cw.close(); return
    await asyncio.gather(pump(cr, sw, 0), pump(sr, cw, rate))

async def main(a):
    srv = await asyncio.start_server(lambda r, w: handle(r, w, a.target, a.rate_mbps * 1048576.0, a.delay_ms / 1000.0),
                                     "127.0.0.1", a.listen, backlog=256)
    async with srv: await srv.serve_forever()

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--listen", type=int, required=True); ap.add_argument("--target", type=int, required=True)
    ap.add_argument("--rate-mbps", type=float, default=10.0); ap.add_argument("--delay-ms", type=float, default=5.0)
    asyncio.run(main(ap.parse_args()))
