"""Personal relay: VLESS-over-WebSocket entry -> URnetwork SDK device (SG) exit.
Env: UR_CLIENT_JWT, UR_INSTANCE_ID, VLESS_UUID, UR_LOCATION_ID, PORT
"""
import asyncio, ctypes as C, json, os, threading, uuid
from contextlib import ExitStack
from urnetwork import Device, Handle, raw
import websockets
from websockets.http11 import Response
from websockets.datastructures import Headers

PORT = int(os.environ.get("PORT", "10000"))
VLESS_UUID = uuid.UUID(os.environ["VLESS_UUID"])
LOCATION_ID = os.environ.get("UR_LOCATION_ID", "018bab1d-72ce-3373-16b8-99bb0c4a4fea")
WS_PATH = os.environ.get("WS_PATH", "/ws-sg")

def take_string(p):
    if not p: return None
    try: return C.string_at(p).decode()
    finally: raw.urnet_free_string(p)

class UrDevice:
    def __init__(self):
        self.stack = ExitStack()
        jwt = os.environ["UR_CLIENT_JWT"]
        instance = os.environ["UR_INSTANCE_ID"]
        manager = self.stack.enter_context(Handle(raw.urnet_new_network_space_manager_no_storage()))
        self.stack.callback(raw.urnet_network_space_manager_close, manager.handle)
        space = self.stack.enter_context(Handle(
            raw.urnet_network_space_manager_update_network_space_values(
                manager.handle, b'{"host_name":"ur.network","env_name":"main"}',
                b'{"migration_host_name":"bringyour.com"}')))
        api = self.stack.enter_context(Handle(raw.urnet_network_space_get_api(space.handle)))
        raw.urnet_api_set_by_jwt(api.handle, jwt.encode())
        error = C.c_void_p()
        handle = raw.urnet_new_device_local_with_defaults(
            space.handle, jwt.encode(), b"duan-home-line-relay", b"linux",
            b"1", instance.encode(), False, C.byref(error))
        msg = take_string(error.value)
        if msg: raise OSError(msg)
        self.device = self.stack.enter_context(Device(handle))
        provider = os.environ.get("UR_PROVIDER_CLIENT_ID", "").strip()
        loc = ({"connect_location_id": {"client_id": provider}} if provider
               else {"connect_location_id": {"location_id": LOCATION_ID}})
        raw.urnet_device_set_connect_location(self.device.handle, json.dumps(loc).encode())

    def dial(self, host, port):
        return self.device.dial("tcp", f"{host}:{port}", timeout_millis=30000)

    def exit_info(self, host="api.bringyour.com", path="/my-ip-info"):
        conn = self.device.dial_tls("tcp", f"{host}:443",
                                      timeout_millis=30000, server_name=host)
        try:
            conn.write(f"GET {path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n".encode())
            chunks = []
            while True:
                r = conn.read(65535)
                data = r.data if hasattr(r, "data") else r
                if not data: break
                chunks.append(data)
            head, _, body = b"".join(chunks).partition(b"\r\n\r\n")
            if b"chunked" in head.lower():
                out, rest = b"", body
                while True:
                    line, _, rest = rest.partition(b"\r\n")
                    n = int(line.strip() or b"0", 16)
                    if n == 0: break
                    out += rest[:n]; rest = rest[n+2:]
                body = out
            return json.loads(body)
        finally:
            conn.close()

UR = None

def parse_vless(data: bytes):
    """Return (host, port, payload_offset) or raise ValueError."""
    if len(data) < 22 or data[0] != 0:
        raise ValueError("bad version")
    if uuid.UUID(bytes=data[1:17]) != VLESS_UUID:
        raise ValueError("bad uuid")
    opt_len = data[17]
    i = 18 + opt_len
    cmd = data[i]; i += 1
    if cmd != 1:
        raise ValueError("only tcp")
    port = int.from_bytes(data[i:i+2], "big"); i += 2
    atyp = data[i]; i += 1
    if atyp == 1:
        host = ".".join(str(b) for b in data[i:i+4]); i += 4
    elif atyp == 2:
        ln = data[i]; i += 1
        host = data[i:i+ln].decode(); i += ln
    elif atyp == 3:
        import ipaddress
        host = str(ipaddress.IPv6Address(data[i:i+16])); i += 16
    else:
        raise ValueError("bad atyp")
    return host, port, i

async def handle_ws(ws):
    if ws.request.path.split("?")[0] != WS_PATH:
        await ws.close(); return
    try:
        first = await asyncio.wait_for(ws.recv(), 15)
        if isinstance(first, str): first = first.encode()
        host, port, off = parse_vless(first)
        payload = first[off:]
    except Exception:
        await ws.close(); return
    loop = asyncio.get_running_loop()
    try:
        conn = await loop.run_in_executor(None, UR.dial, host, port)
    except Exception:
        await ws.close(); return
    await ws.send(b"\x00\x00")
    if payload:
        await loop.run_in_executor(None, conn.write, payload)
    closed = threading.Event()
    def pump_up():
        try:
            while not closed.is_set():
                r = conn.read(65535)
                data = r.data if hasattr(r, "data") else r
                if not data: break
                fut = asyncio.run_coroutine_threadsafe(ws.send(data), loop)
                fut.result(30)
        except Exception:
            pass
        finally:
            closed.set()
            asyncio.run_coroutine_threadsafe(ws.close(), loop)
    t = threading.Thread(target=pump_up, daemon=True); t.start()
    try:
        async for msg in ws:
            if isinstance(msg, str): msg = msg.encode()
            await loop.run_in_executor(None, conn.write, msg)
    except Exception:
        pass
    finally:
        closed.set()
        try: conn.close()
        except Exception: pass

_usage_cache = {"at": 0, "used": 0}
def render_usage_bytes():
    import time, urllib.request, datetime
    if time.time() - _usage_cache["at"] < 600:
        return _usage_cache["used"]
    key = os.environ.get("RENDER_API_KEY", ""); sid = os.environ.get("RENDER_SERVICE_ID", "")
    used = _usage_cache["used"]
    if key and sid:
        now = datetime.datetime.now(datetime.timezone.utc)
        start = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
        url = (f"https://api.render.com/v1/metrics/bandwidth?resource={sid}"
               f"&startTime={start.strftime('%Y-%m-%dT%H:%M:%SZ')}"
               f"&endTime={now.strftime('%Y-%m-%dT%H:%M:%SZ')}")
        req = urllib.request.Request(url, headers={"Authorization": f"Bearer {key}"})
        with urllib.request.urlopen(req, timeout=20) as r:
            data = json.load(r)
        used = int(sum(v["value"] for s in data for v in s["values"]) * 1000 * 1000)
    _usage_cache.update(at=time.time(), used=used)
    return used

async def process_request(connection, request):
    path = request.path.split("?")[0]
    if path == WS_PATH:
        return None
    if path == "/sub-" + str(VLESS_UUID):
        import base64, datetime
        loop = asyncio.get_running_loop()
        try:
            used = await loop.run_in_executor(None, render_usage_bytes)
        except Exception:
            used = 0
        host = "duan-home-line.onrender.com"
        link = (f"vless://{VLESS_UUID}@{host}:443?encryption=none&security=tls"
                f"&sni={host}&type=ws&host={host}&path=%2Fws-sg#{os.environ.get('NODE_NAME','home-line')}")
        now = datetime.datetime.now(datetime.timezone.utc)
        nxt = (now.replace(day=28) + datetime.timedelta(days=4)).replace(day=1)
        info = (f"upload=0; download={used}; total={5*1024**3}; "
                f"expire={int(nxt.timestamp())}")
        return Response(200, "OK", Headers([
            ("Content-Type", "text/plain; charset=utf-8"),
            ("Subscription-Userinfo", info),
            ("Profile-Title", "home-line"),
            ("Profile-Update-Interval", "6"),
        ]), base64.b64encode(link.encode()))
    if path in ("/exit", "/ippure"):
        loop = asyncio.get_running_loop()
        try:
            args = () if path == "/exit" else ("my.ippure.com", "/v1/info")
            info = await asyncio.wait_for(
                loop.run_in_executor(None, lambda: UR.exit_info(*args)), 40)
            body = json.dumps(info).encode()
            return Response(200, "OK", Headers([("Content-Type", "application/json")]), body)
        except Exception as e:
            return Response(502, "Bad Gateway", Headers(), str(e)[:200].encode())
    return Response(200, "OK", Headers([("Content-Type", "text/html")]),
                    b"<html><body>ok</body></html>")

async def main():
    global UR
    UR = UrDevice()
    print("device ready, listening", PORT, flush=True)
    async with websockets.serve(handle_ws, "0.0.0.0", PORT,
                                process_request=process_request, max_size=None):
        await asyncio.Future()

if __name__ == "__main__":
    asyncio.run(main())
