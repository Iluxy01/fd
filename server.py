import asyncio
import json
import random
import time
from typing import Optional

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# ── Room storage (in-memory) ──────────────────────────────
rooms: dict[str, "Room"] = {}


def gen_code() -> str:
    chars = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
    for _ in range(500):
        c = "".join(random.choices(chars, k=6))
        if c not in rooms:
            return c
    return "".join(random.choices(chars, k=8))


class Room:
    def __init__(self, code: str, tc: Optional[int]):
        self.code = code
        self.tc = tc                        # seconds per side, None = unlimited
        self.ws: dict[str, WebSocket] = {}  # 'w'/'b' -> socket
        self.times: dict[str, Optional[float]] = {"w": float(tc) if tc else None,
                                                   "b": float(tc) if tc else None}
        self.turn = "w"                     # whose clock is ticking
        self.turn_start: Optional[float] = None
        self.started = False
        self.over = False

    async def send(self, color: str, msg: dict):
        ws = self.ws.get(color)
        if ws:
            try:
                await ws.send_text(json.dumps(msg))
            except Exception:
                pass

    async def broadcast(self, msg: dict):
        for color in list(self.ws):
            await self.send(color, msg)

    def commit_time(self, color: str) -> bool:
        """Deduct elapsed time from color's clock. Returns True if flagged."""
        if self.tc is None or self.turn_start is None:
            self.turn_start = time.time()
            return False
        elapsed = time.time() - self.turn_start
        self.times[color] = max(0.0, (self.times[color] or 0.0) - elapsed)
        self.turn_start = time.time()
        return self.times[color] <= 0

    def live_snapshot(self) -> dict:
        snap = dict(self.times)
        if self.tc is not None and self.turn_start is not None and not self.over:
            col = self.turn
            elapsed = time.time() - self.turn_start
            snap[col] = max(0.0, (snap[col] or 0.0) - elapsed)
        return snap


# ── Background ticker ─────────────────────────────────────
@app.on_event("startup")
async def on_startup():
    asyncio.create_task(_ticker())


async def _ticker():
    while True:
        await asyncio.sleep(0.5)
        for room in list(rooms.values()):
            if not room.started or room.over or room.tc is None:
                continue
            snap = room.live_snapshot()
            await room.broadcast({"type": "tick", "times": snap})
            if snap.get(room.turn, 1) <= 0:
                room.over = True
                winner = "b" if room.turn == "w" else "w"
                await room.broadcast({"type": "timeout", "winner": winner})


# ── Health check ──────────────────────────────────────────
@app.get("/")
@app.get("/health")
async def health():
    return {"status": "ok", "rooms": len(rooms)}


# ── WebSocket ─────────────────────────────────────────────
@app.websocket("/ws")
async def ws_handler(websocket: WebSocket):
    await websocket.accept()
    my_color: Optional[str] = None
    my_room:  Optional[Room] = None

    try:
        while True:
            raw = await websocket.receive_text()
            msg = json.loads(raw)
            t = msg.get("type")

            # CREATE ─────────────────────────────────────
            if t == "create":
                tc = msg.get("tc")   # None or int
                if tc is not None:
                    tc = int(tc)
                code = gen_code()
                room = Room(code, tc)
                room.ws["w"] = websocket
                my_color = "w"
                my_room = room
                rooms[code] = room
                await websocket.send_text(json.dumps({
                    "type": "created", "code": code, "color": "w", "tc": tc
                }))

            # JOIN ───────────────────────────────────────
            elif t == "join":
                code = str(msg.get("code", "")).upper().strip()
                room = rooms.get(code)
                if room is None:
                    await websocket.send_text(json.dumps(
                        {"type": "error", "msg": "Комната не найдена"}))
                elif len(room.ws) >= 2:
                    await websocket.send_text(json.dumps(
                        {"type": "error", "msg": "Комната уже заполнена"}))
                else:
                    room.ws["b"] = websocket
                    my_color = "b"
                    my_room = room
                    room.started = True
                    room.turn_start = time.time()
                    await room.broadcast({
                        "type": "start", "tc": room.tc,
                        "times": {"w": room.times["w"], "b": room.times["b"]}
                    })

            # MOVE ───────────────────────────────────────
            elif t == "move" and my_room and my_color:
                if my_room.over:
                    continue
                timed_out = my_room.commit_time(my_color)
                new_turn = "b" if my_color == "w" else "w"
                my_room.turn = new_turn
                if timed_out:
                    my_room.over = True
                    winner = "b" if my_color == "w" else "w"
                    await my_room.broadcast({"type": "timeout", "winner": winner})
                else:
                    opp = "b" if my_color == "w" else "w"
                    await my_room.send(opp, {
                        "type": "move",
                        "move": msg["move"],
                        "times": {"w": my_room.times["w"], "b": my_room.times["b"]}
                    })

            # GAMEOVER ───────────────────────────────────
            elif t == "gameover" and my_room and my_color:
                if not my_room.over:
                    my_room.over = True
                    opp = "b" if my_color == "w" else "w"
                    await my_room.send(opp, {
                        "type": "gameover", "result": msg.get("result")
                    })

            # RESIGN ─────────────────────────────────────
            elif t == "resign" and my_room and my_color:
                if not my_room.over:
                    my_room.over = True
                    await my_room.broadcast({"type": "resign", "color": my_color})

    except WebSocketDisconnect:
        await _disconnect(my_room, my_color)
    except Exception as e:
        print(f"WS error: {e}")
        await _disconnect(my_room, my_color)


async def _disconnect(room: Optional[Room], color: Optional[str]):
    if room and color:
        opp = "b" if color == "w" else "w"
        await room.send(opp, {"type": "disconnect"})
        room.ws.pop(color, None)
        if not room.ws:
            rooms.pop(room.code, None)