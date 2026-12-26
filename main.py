import asyncio, csv, io, os, random, re, secrets, time
import socketio
from fastapi import FastAPI, Header, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field
from sqlalchemy import create_engine, select, ForeignKey, JSON, UniqueConstraint, String
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, Session

URL = os.getenv("DATABASE_URL", "sqlite:///quiz.db").replace("postgresql://", "postgresql+psycopg://")
ADMIN = os.environ["ADMIN_PASSWORD"]
ORIGINS = os.getenv("ORIGINS", "*")
ORIGINS = "*" if ORIGINS == "*" else ORIGINS.split(",")
db = create_engine(URL, pool_pre_ping=True)

class Base(DeclarativeBase): pass
class Quiz(Base):
    __tablename__ = "quizzes"
    id: Mapped[int] = mapped_column(primary_key=True)
    title: Mapped[str] = mapped_column(String(120))
    csv: Mapped[str]
    questions: Mapped[list] = mapped_column(JSON)
class GameSession(Base):
    __tablename__ = "sessions"
    id: Mapped[int] = mapped_column(primary_key=True)
    quiz_id: Mapped[int] = mapped_column(index=True)
    pin: Mapped[str] = mapped_column(String(6), index=True)
    created: Mapped[float]
class Participant(Base):
    __tablename__ = "participants"
    id: Mapped[str] = mapped_column(primary_key=True)
    session_id: Mapped[int] = mapped_column(ForeignKey("sessions.id"), index=True)
    name: Mapped[str] = mapped_column(String(16))
    score: Mapped[int] = mapped_column(default=0)
class PlayerAnswer(Base):
    __tablename__ = "answers"
    __table_args__ = (UniqueConstraint("participant_id", "question_no"),)
    id: Mapped[int] = mapped_column(primary_key=True)
    participant_id: Mapped[str] = mapped_column(ForeignKey("participants.id"), index=True)
    question_no: Mapped[int]
    correct: Mapped[bool]
    points: Mapped[int]
    seconds: Mapped[float]
Base.metadata.create_all(db)

api = FastAPI()
api.add_middleware(CORSMiddleware, allow_origins=ORIGINS, allow_methods=["*"], allow_headers=["*"])
sio = socketio.AsyncServer(async_mode="asgi", cors_allowed_origins=ORIGINS)
app = socketio.ASGIApp(sio, api)
games = {}

def is_admin(key):
    return secrets.compare_digest(str(key or "").encode(), ADMIN.encode())
async def guard(key):
    if not is_admin(key):
        await asyncio.sleep(1)
        raise HTTPException(401, "Wrong password")

class QuizIn(BaseModel):
    id: int | None = None
    title: str = Field(min_length=1, max_length=120)
    csv: str = Field(min_length=1, max_length=200_000)

def parse(text):
    out = []
    for n, r in enumerate(csv.reader(io.StringIO(text.strip().lstrip("\ufeff"))), 1):
        r = [c.strip() for c in r]
        if not any(r) or r[0].lower() == "question": continue
        try:
            q, answers = r[0], r[1:5]
            secs = int(r[5]) if len(r) > 5 and r[5] else 20
            pts = int(r[6]) if len(r) > 6 and r[6] else 1000
            assert q and len(answers) == 4 and all(answers) and len(set(answers)) == 4
            assert 5 <= secs <= 120 and 100 <= pts <= 1000
        except (ValueError, AssertionError):
            raise HTTPException(422, f"Line {n}: need question, 4 different answers, seconds 5-120, points 100-1000")
        out.append({"q": q, "a": answers, "secs": secs, "pts": pts})
    if not out: raise HTTPException(422, "Add at least one question")
    return out

@api.get("/quizzes")
async def quizzes(x_admin_key: str = Header("")):
    await guard(x_admin_key)
    with Session(db) as s:
        return [{"id": q.id, "title": q.title, "csv": q.csv} for q in s.scalars(select(Quiz))]

@api.post("/quizzes")
async def save_quiz(body: QuizIn, x_admin_key: str = Header("")):
    await guard(x_admin_key)
    qs = parse(body.csv)
    with Session(db) as s:
        quiz = s.get(Quiz, body.id) if body.id else Quiz()
        if not quiz: raise HTTPException(404, "Quiz not found")
        quiz.title, quiz.csv, quiz.questions = body.title, body.csv, qs
        s.add(quiz); s.commit()
        return {"id": quiz.id}

@api.delete("/quizzes/{qid}")
async def delete_quiz(qid: int, x_admin_key: str = Header("")):
    await guard(x_admin_key)
    with Session(db) as s:
        quiz = s.get(Quiz, qid)
        if quiz: s.delete(quiz); s.commit()
    return {}

def board(g):
    ranked = sorted(g["players"].items(), key=lambda kv: -kv[1]["score"])
    return [{"id": i, "name": p["name"], "score": p["score"]} for i, p in ranked]

def state(g):
    # Player ids double as rejoin tokens, so they are only sent as short public ids
    s = {"pin": g["pin"], "title": g["title"], "phase": g["phase"], "count": len(g["players"]),
         "players": [{"id": p["public"], "name": p["name"]} for p in g["players"].values()],
         "number": g["i"] + 1, "total": len(g["qs"]), "answered": len(g["answers"])}
    if g["phase"] in ("question", "paused"):
        q = g["qs"][g["i"]]
        left = g["left"] if g["phase"] == "paused" else max(0, g["end"] - time.monotonic())
        s |= {"q": q["q"], "options": q["a"], "left": left}
    if g["phase"] in ("reveal", "finished"):
        s |= g["result"]
    return s

def public_board(g):
    return [{"id": g["players"][r["id"]]["public"], "name": r["name"], "score": r["score"]} for r in board(g)]

async def push(g, event):
    await sio.emit(event, state(g), room=g["pin"])

def arm(g, secs):
    g["phase"], g["end"] = "question", time.monotonic() + secs
    async def timer():
        await asyncio.sleep(secs)
        g["timer"] = None
        await reveal(g)
    g["timer"] = asyncio.create_task(timer())

def disarm(g):
    if g.get("timer"): g["timer"].cancel()
    g["timer"] = None

async def next_q(g):
    if g["phase"] not in ("lobby", "reveal"): return
    if g["i"] + 1 >= len(g["qs"]): return await finish(g)
    g["i"] += 1
    q = g["qs"][g["i"]]
    q["a"] = random.sample(q["a"], 4)
    g["answers"] = {}
    arm(g, q["secs"])
    await push(g, "question_started")

def store(sid, players, rows):
    with Session(db) as s:
        for pid, p in players:
            s.merge(Participant(id=pid, session_id=sid, name=p["name"], score=p["score"]))
        s.flush()
        s.add_all(PlayerAnswer(**r) for r in rows)
        s.commit()

async def reveal(g):
    if g["phase"] not in ("question", "paused"): return
    disarm(g)
    g["phase"] = "reveal"
    q, rows, fastest = g["qs"][g["i"]], [], None
    for pid, p in g["players"].items():
        p["gain"], p["ok"] = 0, False
        if pid not in g["answers"]: continue
        choice, used = g["answers"][pid]
        p["ok"] = q["a"][choice] == q["right"]
        if p["ok"]:
            p["gain"] = round(q["pts"] * (1 - 0.5 * min(used / q["secs"], 1)))
            p["score"] += p["gain"]
            if not fastest or used < fastest[1]: fastest = (p["name"], used)
        rows.append(dict(participant_id=pid, question_no=g["i"], correct=p["ok"], points=p["gain"], seconds=used))
    right = sum(p["ok"] for p in g["players"].values())
    g["result"] = {"correct": q["right"], "percent": round(100 * right / max(1, len(g["players"]))),
                   "fastest": fastest and f"{fastest[0]} ({fastest[1]:.1f}s)", "board": public_board(g)}
    for event in ("question_ended", "reveal_answer", "leaderboard_updated"):
        await push(g, event)
    for pid, p in list(g["players"].items()):
        if p["sid"]: await sio.emit("your_result", {"ok": p["ok"], "gain": p["gain"], "score": p["score"]}, to=p["sid"])
    try:
        await asyncio.to_thread(store, g["db"], list(g["players"].items()), rows)
    except Exception as e:
        print("Could not save results:", e)
    if g["auto"]:
        i = g["i"]
        async def later():
            await asyncio.sleep(8)
            if g["i"] == i: await next_q(g)
        g["later"] = asyncio.create_task(later())

async def finish(g):
    disarm(g)
    g["phase"], g["result"] = "finished", {"board": public_board(g)}
    await push(g, "game_finished")

@sio.event
async def create_game(sid, d):
    if not is_admin(d.get("key")): return {"error": "Wrong password"}
    for pin, g in list(games.items()):
        if time.time() - g["created"] > 4 * 3600:
            disarm(g); del games[pin]
    with Session(db) as s:
        quiz = s.get(Quiz, d.get("quiz"))
        if not quiz: return {"error": "Quiz not found"}
        pin = str(secrets.randbelow(900000) + 100000)
        while pin in games: pin = str(secrets.randbelow(900000) + 100000)
        row = GameSession(quiz_id=quiz.id, pin=pin, created=time.time())
        s.add(row); s.commit()
        qs = [dict(q, right=q["a"][0]) for q in quiz.questions]
        if d.get("shuffle"): random.shuffle(qs)
        games[pin] = {"pin": pin, "db": row.id, "title": quiz.title, "qs": qs, "i": -1, "phase": "lobby",
                      "players": {}, "answers": {}, "auto": bool(d.get("auto")), "created": time.time()}
    await sio.enter_room(sid, pin)
    return state(games[pin])

@sio.event
async def watch(sid, d):
    g = games.get(str(d.get("pin")))
    if not g: return {"error": "No game with that PIN"}
    await sio.enter_room(sid, g["pin"])
    return state(g)

@sio.event
async def host(sid, d):
    g = games.get(str(d.get("pin")))
    if not is_admin(d.get("key")) or not g: return {"error": "Not allowed"}
    a = d.get("action")
    if g.get("later") and a in ("next", "end"): g["later"].cancel()
    if a == "next" and g["players"]:
        if g["phase"] == "lobby": await push(g, "game_started")
        await sio.emit("next_question", room=g["pin"])
        await next_q(g)
    elif a == "reveal": await reveal(g)
    elif a == "pause" and g["phase"] == "question":
        disarm(g)
        g["phase"], g["left"] = "paused", max(0, g["end"] - time.monotonic())
        await push(g, "question_started")
    elif a == "pause" and g["phase"] == "paused":
        arm(g, g["left"]); await push(g, "question_started")
    elif a == "end": await finish(g)
    elif a == "remove":
        pid = next((k for k, p in g["players"].items() if p["public"] == d.get("id")), None)
        p = g["players"].pop(pid, None)
        g["answers"].pop(pid, None)
        if p and p["sid"]:
            await sio.emit("player_removed", {"you": True}, to=p["sid"])
            await sio.leave_room(p["sid"], g["pin"])
        await push(g, "player_removed")
    return {}

last_try = {}
@sio.event
async def join_game(sid, d):
    if time.monotonic() - last_try.get(sid, 0) < 1: return {"error": "Wait a second and try again"}
    last_try[sid] = time.monotonic()
    g = games.get(str(d.get("pin")))
    if not g: return {"error": "No game with that PIN"}
    pid = d.get("token")
    if pid not in g["players"]:
        name = " ".join(str(d.get("name", "")).split())
        if not re.fullmatch(r"[\w .'-]{2,16}", name): return {"error": "Use 2-16 letters or numbers"}
        if any(p["name"].lower() == name.lower() for p in g["players"].values()): return {"error": "That name is taken"}
        if g["phase"] == "finished" or len(g["players"]) >= 300: return {"error": "This game is closed"}
        pid = secrets.token_urlsafe(16)
        g["players"][pid] = {"name": name, "public": secrets.token_hex(4), "score": 0, "sid": sid, "gain": 0, "ok": False}
    p = g["players"][pid]
    p["sid"] = sid
    await sio.save_session(sid, {"pin": g["pin"], "pid": pid})
    await sio.enter_room(sid, g["pin"])
    await push(g, "player_joined")
    return state(g) | {"token": pid, "public": p["public"], "name": p["name"], "score": p["score"],
                       "gain": p["gain"], "ok": p["ok"], "picked": pid in g["answers"]}

@sio.event
async def submit_answer(sid, d):
    me = await sio.get_session(sid)
    g = games.get(me.get("pin"))
    if not g or me["pid"] not in g["players"]: return {"error": "Not in a game"}
    choice = d.get("choice")
    if g["phase"] != "question" or d.get("number") != g["i"] + 1 or time.monotonic() > g["end"]:
        return {"error": "Too late"}
    if type(choice) is not int or choice not in range(4) or me["pid"] in g["answers"]:
        return {"error": "Answer not accepted"}
    g["answers"][me["pid"]] = (choice, g["qs"][g["i"]]["secs"] - (g["end"] - time.monotonic()))
    await sio.emit("answer_received", {"answered": len(g["answers"])}, room=g["pin"])
    if len(g["answers"]) >= len(g["players"]): await reveal(g)
    return {}

@sio.event
async def disconnect(sid, *_):
    last_try.pop(sid, None)
