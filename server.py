"""Demolition Day game server.

Serves the game page and passes messages between players over a WebSocket.
Needs Python 3.8 or newer and nothing else. Run it with:  python server.py
"""
import asyncio, base64, gzip, hashlib, json, os, re, secrets, socket, sys, time, urllib.request
from urllib.parse import parse_qs, urlsplit

PORT = int(os.environ.get("PORT", "8080"))
HERE = os.path.dirname(os.path.abspath(__file__))
PAGE = os.path.join(HERE, "index.html.gz")   # the game, compressed. Without it, index.html is used
if not os.path.exists(PAGE):
    PAGE = os.path.join(HERE, "index.html")
ROOM_MAX = int(os.environ.get("ROOM_MAX", "16"))    # players in one room
TOTAL_MAX = int(os.environ.get("TOTAL_MAX", "80"))  # players on the whole server
LIB = "https://cdn.jsdelivr.net/npm/three@0.160.0/build/three.module.min.js"   # the 3D library the game uses
FLUSH = 0.05          # updates go out this often, in seconds
MSG_MAX = 8192        # biggest message a player may send, in bytes
RATE = 40             # messages a second from one player, on average
SLOW = 64 * 1024      # a player with this much unsent data gets newer data later, merged
IDLE = 600            # leave after this many seconds without playing
KEYS = {"v", "t", "n", "e", "x", "y", "z", "w", "p", "g", "h", "vx", "vz", "l", "s", "i", "b", "k", "d", "f", "c", "a"}

MARK = b"<script>window.GAME_SERVER=1</script>"

rooms = {}   # room name -> {player id: Player}


def page_files():
    """The game can come in several pieces: index.html.gz, index.html.gz.2, index.html.gz.3 and so on."""
    files, n = [PAGE], 2
    while PAGE.endswith(".gz") and os.path.exists(f"{PAGE}.{n}"):
        files.append(f"{PAGE}.{n}")
        n += 1
    return files


def page_bytes():
    out = b""
    for name in page_files():
        with open(name, "rb") as f:
            out += f.read()
    return out


class Page:
    """The game page, compressed once and read again only if the file changes."""
    stamp = None

    def get(self):
        stamp = [os.stat(f).st_mtime_ns for f in page_files()]
        if stamp != self.stamp:
            raw = page_bytes()
            small = None
            if PAGE.endswith(".gz"):
                small, raw = raw, gzip.decompress(raw)
            if MARK not in raw[:4000]:   # tells the page it came from this server
                small, raw = None, raw.replace(b"<head>", b"<head>" + MARK, 1)
            self.raw, self.gz = raw, small or gzip.compress(raw, 9)
            self.tag = '"' + hashlib.sha256(raw).hexdigest()[:20] + '"'
            self.stamp = stamp
        return self


page = Page()


class Lib:
    """The 3D library, fetched once and handed on, so players only ever need this one address."""
    gz = None
    lock = None

    async def get(self):
        self.lock = self.lock or asyncio.Lock()
        async with self.lock:
            if self.gz is None:
                self.gz = await asyncio.get_running_loop().run_in_executor(None, self.fetch)
        return self.gz

    @staticmethod
    def fetch():
        with urllib.request.urlopen(LIB, timeout=20) as r:
            return gzip.compress(r.read(), 9)


lib = Lib()


class Player:
    def __init__(self, room, writer):
        self.id = secrets.token_hex(5)
        self.room, self.writer = room, writer
        self.state = {}       # everything this player has told us
        self.pend = {}        # changes from other players not sent to this one yet
        self.gone = []        # players that left
        self.heard = self.played = self.moved = time.monotonic()
        self.allow = RATE * 10

    def send(self, data, op=1):
        n = len(data)
        head = bytes([0x80 | op])
        head += bytes([n]) if n < 126 else b"\x7e" + n.to_bytes(2, "big") if n < 65536 else b"\x7f" + n.to_bytes(8, "big")
        self.writer.write(head + data)

    def close(self, code, why=""):
        try:
            self.send(code.to_bytes(2, "big") + why.encode()[:120], 8)
            self.writer.close()
        except Exception:
            pass


def pack(o):
    return json.dumps(o, separators=(",", ":"), ensure_ascii=False).encode()


def take(p, data):
    """One update from a player: remember it and queue it for everybody else in the room."""
    now = time.monotonic()
    p.allow = min(RATE * 10, p.allow + (now - p.played) * RATE)
    p.played = now
    p.allow -= 1
    if p.allow < 0:   # flooding, not playing
        return p.writer.transport.abort()
    try:
        o = json.loads(data)
    except (ValueError, RecursionError):
        return
    if not isinstance(o, dict):
        return
    o = {k: v for k, v in o.items() if k in KEYS}
    if not o:
        return
    p.moved = now
    for k, v in o.items():
        if v is None:
            p.state.pop(k, None)
        else:
            p.state[k] = v
    for q in rooms.get(p.room, {}).values():
        if q is not p:
            q.pend.setdefault(p.id, {}).update(o)


async def flush():
    """Send what is waiting. Someone on slow wifi gets fewer, merged updates and never a growing queue."""
    beat = 0
    while True:
        await asyncio.sleep(FLUSH)
        now = time.monotonic()
        beat += 1
        for room in list(rooms.values()):
            for p in list(room.values()):
                try:
                    if now - p.heard > 60:
                        p.writer.transport.abort()
                        continue
                    if now - p.moved > IDLE:
                        p.close(4002, "idle")
                        continue
                    if beat % 400 == 0:
                        p.send(b"", 9)
                    if (p.pend or p.gone) and p.writer.transport.get_write_buffer_size() < SLOW:
                        o = {}
                        if p.pend:
                            o["u"] = list(p.pend.items())
                        if p.gone:
                            o["l"] = p.gone
                        p.pend, p.gone = {}, []
                        p.send(pack(o))
                except Exception:
                    p.writer.close()


async def frames(reader):
    """Whole messages from a WebSocket, as (kind, bytes)."""
    kind, buf = 0, b""
    while True:
        a, b = await reader.readexactly(2)
        op, n = a & 15, b & 127
        if a & 0x70 or not b & 128:
            return
        if n == 126:
            n = int.from_bytes(await reader.readexactly(2), "big")
        elif n == 127:
            n = int.from_bytes(await reader.readexactly(8), "big")
        if n + len(buf) > MSG_MAX or op > 7 and n > 125:
            return
        mask = await reader.readexactly(4)
        body = await reader.readexactly(n)
        if n:
            m = (mask * (n // 4 + 1))[:n]
            body = (int.from_bytes(body, "big") ^ int.from_bytes(m, "big")).to_bytes(n, "big")
        if op > 7:
            yield op, body
            continue
        if op:
            kind, buf = op, b""
        buf += body
        if a & 128:
            yield kind, buf
            kind, buf = 0, b""


async def play(reader, writer, key, name):
    accept = base64.b64encode(hashlib.sha1((key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode()).digest()).decode()
    writer.write(("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " + accept + "\r\n\r\n").encode())
    p = Player(name, writer)
    room = rooms.get(name, {})
    if len(room) >= ROOM_MAX or sum(map(len, rooms.values())) >= TOTAL_MAX:
        return p.close(4001, "full")
    p.send(pack({"you": p.id, "all": [[q.id, q.state] for q in room.values()]}))
    rooms.setdefault(name, room)[p.id] = p
    print(f"+ player in '{name}', {len(room)} there now", flush=True)
    try:
        async for op, body in frames(reader):
            p.heard = time.monotonic()
            if op == 8:
                break
            if op == 9:
                p.send(body, 10)
            elif op == 1:
                take(p, body)
    finally:
        room.pop(p.id, None)
        for q in room.values():
            q.pend.pop(p.id, None)
            q.gone.append(p.id)
        if not room:
            rooms.pop(name, None)
        p.close(1000)
        print(f"- player left '{name}', {len(room)} there now", flush=True)


def reply(writer, status, body=b"", kind="text/plain; charset=utf-8", extra="", head=False):
    writer.write((f"HTTP/1.1 {status}\r\nContent-Type: {kind}\r\nContent-Length: {len(body)}\r\nX-Content-Type-Options: nosniff\r\n{extra}Connection: close\r\n\r\n").encode() + (b"" if head else body))


async def serve(reader, writer):
    try:
        raw = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 20)
        first, *lines = raw.decode("latin-1").split("\r\n")
        method, target, _ = first.split(" ", 2)
        h = {k.strip().lower(): v.strip() for k, _, v in (l.partition(":") for l in lines if ":" in l)}
        url = urlsplit(target)
        head = method == "HEAD"
        if method not in ("GET", "HEAD"):
            reply(writer, "405 Method Not Allowed")
        elif url.path == "/play":
            if h.get("upgrade", "").lower() == "websocket" and h.get("sec-websocket-key"):
                want = parse_qs(url.query).get("room", [""])[0].lower()
                await play(reader, writer, h["sec-websocket-key"], re.sub(r"[^a-z0-9-]", "", want)[:24] or "main")
                return
            reply(writer, "426 Upgrade Required")
        elif url.path == "/health":
            reply(writer, "200 OK", b"ok", head=head)
        elif url.path == "/three.js":
            try:
                body = await lib.get()
            except Exception:
                reply(writer, "502 Bad Gateway", b"library not reachable", head=head)
            else:
                reply(writer, "200 OK", body, "text/javascript; charset=utf-8", "Cache-Control: public, max-age=604800\r\nContent-Encoding: gzip\r\n", head)
        elif url.path in ("/", "/index.html"):
            q = page.get()
            extra = f"ETag: {q.tag}\r\nCache-Control: no-cache\r\nVary: Accept-Encoding\r\n"
            if h.get("if-none-match", "").replace("W/", "") == q.tag:
                reply(writer, "304 Not Modified", extra=extra, head=True)
            elif "gzip" in h.get("accept-encoding", ""):
                reply(writer, "200 OK", q.gz, "text/html; charset=utf-8", extra + "Content-Encoding: gzip\r\n", head)
            else:
                reply(writer, "200 OK", q.raw, "text/html; charset=utf-8", extra, head)
        else:
            reply(writer, "404 Not Found", b"Not here", head=head)
        await asyncio.wait_for(writer.drain(), 120)
    except (asyncio.IncompleteReadError, asyncio.LimitOverrunError, asyncio.TimeoutError, ConnectionError, ValueError, OSError):
        pass
    finally:
        try:
            writer.close()
        except Exception:
            pass


def addresses():
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("192.0.2.1", 9))   # sends nothing, only asks which address this computer uses
        ip = s.getsockname()[0]
        s.close()
        return ip
    except OSError:
        return None


async def warm():
    try:
        await lib.get()
    except Exception:
        print("Could not fetch the 3D library yet. Players will get it from its own site.", flush=True)


async def main():
    if not os.path.exists(PAGE):
        sys.exit("index.html.gz or index.html has to be in the same folder as server.py")
    page.get()
    server = await asyncio.start_server(serve, "0.0.0.0", PORT, limit=32768)
    print("Demolition Day is running. Keep this window open while people play.")
    print(f"  On this computer:          http://localhost:{PORT}")
    ip = addresses()
    if ip and "PORT" not in os.environ:
        print(f"  Others on the same wifi:   http://{ip}:{PORT}")
    print("Press Ctrl+C to stop.", flush=True)
    asyncio.ensure_future(warm())
    sender = asyncio.ensure_future(flush())
    async with server:
        await asyncio.gather(server.serve_forever(), sender)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("Stopped.")
