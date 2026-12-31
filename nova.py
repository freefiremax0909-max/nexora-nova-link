"""Nexora Nova Link. In-memory pairing for two players. No ROM or save uploads."""
import asyncio, json, os, secrets, time
from aiohttp import web, WSMsgType

rooms = {}
clients = set()

async def health(request):
    return web.json_response({"service":"Nexora Nova Link","protocol":1,"status":"ok"})

async def link(request):
    if len(clients) >= 160:
        raise web.HTTPServiceUnavailable()
    ws = web.WebSocketResponse(max_msg_size=16384, heartbeat=25, compress=False)
    await ws.prepare(request)
    clients.add(ws)
    room = None
    key = None
    try:
        hello = await asyncio.wait_for(ws.receive_json(), 12)
        if not isinstance(hello,dict):
            return ws
        if hello.get("op") == "host":
            while True:
                key = "".join(secrets.choice("ABCDEFGHJKLMNPQRSTUVWXYZ23456789") for _ in range(8))
                if key not in rooms:
                    break
            room = rooms[key] = [ws]
            await ws.send_json({"op":"code","code":key})
        elif hello.get("op") == "join":
            key = str(hello.get("code","")).upper()
            if key not in rooms or len(rooms[key]) != 1:
                await ws.send_json({"op":"missing"})
                return ws
            room = rooms[key]
            room.append(ws)
            await ws.send_json({"op":"ready"})
            await room[0].send_json({"op":"ready"})
        else:
            return ws
        start = time.monotonic()
        count = 0
        while time.monotonic()-start < 300 and count < 96:
            msg = await asyncio.wait_for(ws.receive(), 180)
            if msg.type != WSMsgType.TEXT:
                break
            count += 1
            obj = json.loads(msg.data)
            if not isinstance(obj,dict) or len(room)!=2:
                break
            op = obj.get("op")
            if op == "done":
                break
            if op not in ("offer","answer","ice") or (op=="offer" and ws!=room[0]) or (op=="answer" and ws!=room[1]):
                break
            await room[1 if room[0]==ws else 0].send_str(msg.data)
    except (ConnectionError, asyncio.TimeoutError, ValueError, TypeError, RuntimeError):
        pass
    finally:
        clients.discard(ws)
        if room and rooms.get(key) is room:
            rooms.pop(key,None)
            for other in room:
                if other!=ws and not other.closed:
                    await other.close()
        await ws.close()
    return ws

app = web.Application(client_max_size=16384)
app.router.add_get("/", health)
app.router.add_get("/health", health)
app.router.add_get("/link", link)
if __name__ == "__main__":
    web.run_app(app,port=int(os.getenv("PORT","8091")),access_log=None)

