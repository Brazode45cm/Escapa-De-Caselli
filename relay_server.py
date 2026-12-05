#!/usr/bin/env python3
"""
Escapa de Caselli — Servidor Relay Online (HTTP + WebSocket RFC 6455)
- Cero dependencias externas (100% biblioteca estándar de Python 3).
- Compatible con despliegue gratuito en Render.com, Railway, Fly.io, etc.
- Gestiona múltiples salas independientes identificadas por un código de 4 caracteres.
- Límite estricto de 6 jugadores por sala.
"""

import argparse
import asyncio
import base64
import hashlib
import json
import os
import random
import struct
import time
from urllib.parse import urlparse

MAX_PLAYERS = 6
WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
CODE_ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"  # Sin 0/O/1/I para evitar confusión
NUM_SUIT_COLORS = 6


def encode_ws_frame(payload: bytes, opcode: int = 0x1) -> bytes:
    header = bytearray()
    header.append(0x80 | (opcode & 0x0F))
    length = len(payload)
    if length < 126:
        header.append(length)
    elif length < 65536:
        header.append(126)
        header.extend(struct.pack("!H", length))
    else:
        header.append(127)
        header.extend(struct.pack("!Q", length))
    return bytes(header) + payload


async def read_ws_frame(reader: asyncio.StreamReader):
    try:
        header = await reader.readexactly(2)
    except (asyncio.IncompleteReadError, ConnectionError, OSError):
        return None, None

    b1, b2 = header[0], header[1]
    opcode = b1 & 0x0F
    masked = (b2 & 0x80) != 0
    length = b2 & 0x7F

    try:
        if length == 126:
            length = struct.unpack("!H", await reader.readexactly(2))[0]
        elif length == 127:
            length = struct.unpack("!Q", await reader.readexactly(8))[0]
        if length > 65536:
            return 0x8, b""
        mask_key = await reader.readexactly(4) if masked else b""
        payload = await reader.readexactly(length) if length > 0 else b""
    except (asyncio.IncompleteReadError, ConnectionError, OSError):
        return None, None

    if masked and length > 0:
        payload = bytes(payload[i] ^ mask_key[i & 3] for i in range(length))
    return opcode, payload


class WsPeer:
    def __init__(self, writer: asyncio.StreamWriter):
        self.writer = writer
        self.lock = asyncio.Lock()
        self.closed = False
        self.room_code: str | None = None
        self.player_id: str | None = None

    async def send_json(self, data: dict):
        if self.closed:
            return
        raw = json.dumps(data, separators=(",", ":")).encode("utf-8")
        frame = encode_ws_frame(raw, opcode=0x1)
        async with self.lock:
            if self.closed:
                return
            try:
                self.writer.write(frame)
                await self.writer.drain()
            except (ConnectionError, OSError):
                self.closed = True

    async def send_pong(self, payload: bytes = b""):
        if self.closed:
            return
        frame = encode_ws_frame(payload[:125], opcode=0xA)
        async with self.lock:
            if self.closed:
                return
            try:
                self.writer.write(frame)
                await self.writer.drain()
            except (ConnectionError, OSError):
                self.closed = True

    async def send_ping(self):
        if self.closed:
            return
        frame = encode_ws_frame(b"hb", opcode=0x9)
        async with self.lock:
            if self.closed:
                return
            try:
                self.writer.write(frame)
                await self.writer.drain()
            except (ConnectionError, OSError):
                self.closed = True

    async def close(self):
        if self.closed:
            return
        self.closed = True
        try:
            self.writer.write(encode_ws_frame(b"", opcode=0x8))
            await self.writer.drain()
        except (ConnectionError, OSError):
            pass
        try:
            self.writer.close()
            await self.writer.wait_closed()
        except (ConnectionError, OSError):
            pass


class Room:
    def __init__(self, code: str):
        self.code = code
        self.seed = random.randint(100000, 999999)
        self.match_started = False
        self.host_id: str | None = None
        self.next_num = 1
        self.peers: dict[str, WsPeer] = {}
        self.players: dict[str, dict] = {}
        self.created_at = time.time()

    def _spawn_offset(self, idx: int) -> tuple[float, float]:
        offsets = [(0.0, 0.0), (1.1, 0.0), (-1.1, 0.0), (0.0, 1.1), (0.0, -1.1), (1.1, 1.1)]
        return offsets[idx % len(offsets)]

    async def broadcast(self, msg: dict, exclude_id: str | None = None):
        targets = [p for pid, p in list(self.peers.items()) if pid != exclude_id and not p.closed]
        if targets:
            await asyncio.gather(*(p.send_json(msg) for p in targets), return_exceptions=True)

    async def add_peer(self, peer: WsPeer, name: str, color_idx: int) -> bool:
        if len(self.players) >= MAX_PLAYERS:
            await peer.send_json(
                {"type": "room_full", "message": f"La sala {self.code} está llena ({MAX_PLAYERS}/{MAX_PLAYERS})."}
            )
            return False

        num = self.next_num
        self.next_num += 1
        pid = f"p{num}"
        ox, oz = self._spawn_offset(len(self.players))

        if self.host_id is None or self.host_id not in self.players:
            self.host_id = pid

        clean_name = (name or f"Superviviente {num}").strip()[:18] or f"Superviviente {num}"
        cidx = color_idx if isinstance(color_idx, int) and 0 <= color_idx < NUM_SUIT_COLORS else (num - 1) % NUM_SUIT_COLORS

        pdata = {
            "id": pid,
            "name": clean_name,
            "color_idx": cidx,
            "x": ox,
            "y": 0.0,
            "z": oz,
            "yaw": 0.0,
            "pitch": 0.0,
            "crouch": False,
            "sprint": False,
            "move": False,
            "flash": True,
            "hidden": False,
            "locker_id": None,
        }

        peer.room_code = self.code
        peer.player_id = pid
        self.peers[pid] = peer
        self.players[pid] = pdata

        await peer.send_json(
            {
                "type": "welcome",
                "id": pid,
                "host_id": self.host_id,
                "room_code": self.code,
                "seed": self.seed,
                "max_players": MAX_PLAYERS,
                "lan_addr": f"Sala {self.code}",
                "match_started": self.match_started,
                "players": list(self.players.values()),
            }
        )
        await self.broadcast({"type": "player_joined", "player": pdata}, exclude_id=pid)
        return True

    async def remove_peer(self, pid: str):
        self.peers.pop(pid, None)
        removed = self.players.pop(pid, None)
        if not removed:
            return
        if self.host_id == pid:
            self.host_id = next(iter(self.players), None)
        if not self.players:
            self.match_started = False
        else:
            await self.broadcast({"type": "player_left", "id": pid, "host_id": self.host_id})


class RelayServer:
    def __init__(self, host: str = "0.0.0.0", port: int = 8765):
        self.host = host
        self.port = port
        self.rooms: dict[str, Room] = {}

    def _gen_code(self) -> str:
        for _ in range(100):
            code = "".join(random.choice(CODE_ALPHABET) for _ in range(4))
            if code not in self.rooms:
                return code
        return "".join(random.choice(CODE_ALPHABET) for _ in range(5))

    async def handle_connection(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        try:
            req_line = await asyncio.wait_for(reader.readline(), timeout=10.0)
        except (asyncio.TimeoutError, ConnectionError, OSError):
            writer.close()
            return
        if not req_line:
            writer.close()
            return

        try:
            parts = req_line.decode("iso-8859-1").strip().split(" ")
            method, target = parts[0], parts[1]
        except Exception:
            writer.close()
            return

        headers: dict[str, str] = {}
        while True:
            try:
                line = await asyncio.wait_for(reader.readline(), timeout=5.0)
            except (asyncio.TimeoutError, ConnectionError, OSError):
                writer.close()
                return
            if not line or line in (b"\r\n", b"\n"):
                break
            dec = line.decode("iso-8859-1").strip()
            if ":" in dec:
                k, v = dec.split(":", 1)
                headers[k.strip().lower()] = v.strip()

        path = urlparse(target).path
        if path == "/ws" and headers.get("upgrade", "").lower() == "websocket":
            await self.handle_ws(reader, writer, headers)
            return

        # Respuesta HTTP para healthcheck de Render / Railway / Fly.io
        body = json.dumps(
            {
                "status": "ok",
                "game": "Escapa de Caselli Relay",
                "rooms": len(self.rooms),
                "players": sum(len(r.players) for r in self.rooms.values()),
                "maxPlayersPerRoom": MAX_PLAYERS,
            }
        ).encode("utf-8")
        resp = (
            "HTTP/1.1 200 OK\r\n"
            "Content-Type: application/json; charset=utf-8\r\n"
            f"Content-Length: {len(body)}\r\n"
            "Connection: close\r\n\r\n"
        ).encode("iso-8859-1") + (b"" if method == "HEAD" else body)
        try:
            writer.write(resp)
            await writer.drain()
        except OSError:
            pass
        finally:
            try:
                writer.close()
                await writer.wait_closed()
            except OSError:
                pass

    async def handle_ws(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, headers: dict[str, str]):
        ws_key = headers.get("sec-websocket-key")
        if not ws_key:
            writer.close()
            return
        accept = base64.b64encode(hashlib.sha1((ws_key + WS_GUID).encode("utf-8")).digest()).decode("ascii")
        handshake = (
            "HTTP/1.1 101 Switching Protocols\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            f"Sec-WebSocket-Accept: {accept}\r\n\r\n"
        ).encode("iso-8859-1")
        try:
            writer.write(handshake)
            await writer.drain()
        except OSError:
            writer.close()
            return

        peer = WsPeer(writer)
        hb_task = asyncio.create_task(self._heartbeat(peer))
        try:
            while True:
                opcode, payload = await read_ws_frame(reader)
                if opcode is None or opcode == 0x8:
                    break
                if opcode == 0x9:
                    await peer.send_pong(payload)
                    continue
                if opcode == 0xA:
                    continue
                if opcode != 0x1:
                    continue
                try:
                    msg = json.loads(payload.decode("utf-8"))
                except Exception:
                    continue
                if isinstance(msg, dict):
                    await self._handle_message(peer, msg)
        except Exception as exc:
            print(f"[!] Error peer: {exc}")
        finally:
            hb_task.cancel()
            await self._cleanup_peer(peer)

    async def _heartbeat(self, peer: WsPeer):
        try:
            while not peer.closed:
                await asyncio.sleep(25)
                await peer.send_ping()
        except asyncio.CancelledError:
            pass

    async def _handle_message(self, peer: WsPeer, msg: dict):
        mtype = msg.get("type")

        # Antes de estar en una sala: crear o unirse con código
        if peer.room_code is None:
            name = str(msg.get("name", "")).strip()
            cidx = msg.get("color_idx", 0)

            if mtype == "create_room":
                code = self._gen_code()
                room = Room(code)
                self.rooms[code] = room
                await room.add_peer(peer, name, cidx)
                print(f"[+] Sala {code} creada por {name or 'Superviviente'} (salas activas: {len(self.rooms)})")

            elif mtype == "join_room":
                code = str(msg.get("code", "")).strip().upper()
                room = self.rooms.get(code)
                if room is None:
                    await peer.send_json({"type": "room_error", "message": f"No existe la sala '{code}'."})
                    return
                ok = await room.add_peer(peer, name, cidx)
                if ok:
                    print(f"[+] {name or 'Superviviente'} unido a sala {code} ({len(room.players)}/{MAX_PLAYERS})")
            return

        room = self.rooms.get(peer.room_code)
        pid = peer.player_id
        if not room or not pid or pid not in room.players:
            return
        player = room.players[pid]

        if mtype == "profile":
            name = str(msg.get("name", "")).strip()[:18]
            if name:
                player["name"] = name
            cidx = msg.get("color_idx")
            if isinstance(cidx, int) and 0 <= cidx < NUM_SUIT_COLORS:
                player["color_idx"] = cidx
            await room.broadcast({"type": "player_updated", "player": player})

        elif mtype == "state":
            for k in ("x", "y", "z", "yaw", "pitch"):
                if k in msg:
                    try:
                        player[k] = round(float(msg[k]), 3)
                    except (TypeError, ValueError):
                        pass
            player["crouch"] = bool(msg.get("crouch", False))
            player["sprint"] = bool(msg.get("sprint", False))
            player["move"] = bool(msg.get("move", False))
            player["flash"] = bool(msg.get("flash", True))
            player["hidden"] = bool(msg.get("hidden", False))
            lid = msg.get("locker_id")
            player["locker_id"] = str(lid)[:24] if lid else None

            await room.broadcast(
                {
                    "type": "state",
                    "id": pid,
                    "x": player["x"],
                    "y": player["y"],
                    "z": player["z"],
                    "yaw": player["yaw"],
                    "pitch": player["pitch"],
                    "crouch": player["crouch"],
                    "sprint": player["sprint"],
                    "move": player["move"],
                    "flash": player["flash"],
                    "hidden": player["hidden"],
                    "locker_id": player["locker_id"],
                },
                exclude_id=pid,
            )

        elif mtype == "start_match":
            room.match_started = True
            await room.broadcast({"type": "match_started", "seed": room.seed})

        elif mtype == "new_seed":
            if pid == room.host_id:
                room.seed = random.randint(100000, 999999)
                await room.broadcast({"type": "seed_changed", "seed": room.seed})

    async def _cleanup_peer(self, peer: WsPeer):
        code = peer.room_code
        pid = peer.player_id
        await peer.close()
        if code and pid:
            room = self.rooms.get(code)
            if room:
                await room.remove_peer(pid)
                if not room.players:
                    self.rooms.pop(code, None)
                    print(f"[-] Sala {code} vacía eliminada (salas activas: {len(self.rooms)})")

    async def start(self):
        srv = await asyncio.start_server(self.handle_connection, self.host, self.port)
        print(f"[RELAY] Escapa de Caselli Relay escuchando en {self.host}:{self.port} (WS en /ws)")
        async with srv:
            await srv.serve_forever()


def main():
    parser = argparse.ArgumentParser(description="Servidor Relay Online para Escapa de Caselli")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=int(os.environ.get("PORT", "8765")))
    args = parser.parse_args()
    try:
        asyncio.run(RelayServer(args.host, args.port).start())
    except KeyboardInterrupt:
        print("\nRelay detenido.")


if __name__ == "__main__":
    main()
