from fastapi import FastAPI, WebSocket, WebSocketDisconnect, UploadFile, Form
from fastapi.staticfiles import StaticFiles
import sqlite3, json, os
from datetime import datetime

app = FastAPI()

# ----------------- FOLDERS -----------------
os.makedirs("uploads", exist_ok=True)

# ----------------- DATABASE -----------------
conn = sqlite3.connect("chat.db", check_same_thread=False)
cur = conn.cursor()

cur.execute("""CREATE TABLE IF NOT EXISTS users(
    username TEXT PRIMARY KEY,
    avatar TEXT,
    bio TEXT,
    banned INTEGER DEFAULT 0
)""")

cur.execute("""CREATE TABLE IF NOT EXISTS messages(
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    sender TEXT,
    receiver TEXT,
    message TEXT,
    timestamp TEXT
)""")

cur.execute("""CREATE TABLE IF NOT EXISTS groups(
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT UNIQUE,
    owner TEXT
)""")

cur.execute("""CREATE TABLE IF NOT EXISTS group_members(
    group_name TEXT,
    username TEXT
)""")

conn.commit()

clients = {}  # username -> websocket

# ----------------- WEBSOCKET -----------------
@app.websocket("/ws/{username}")
async def websocket_endpoint(ws: WebSocket, username: str):
    await ws.accept()

    # check if banned
    cur.execute("SELECT banned FROM users WHERE username=?", (username,))
    row = cur.fetchone()
    if row and row[0] == 1:
        await ws.close()
        return

    # insert user if not exists
    cur.execute("INSERT OR IGNORE INTO users(username) VALUES(?)", (username,))
    conn.commit()

    clients[username] = ws
    await broadcast_status()

    try:
        while True:
            data = await ws.receive_text()
            msg = json.loads(data)
            mtype = msg.get("type")

            # -------- CHAT (public/private/group) --------
            if mtype in ["public", "private", "group"]:
                text = msg.get("message")
                to = msg.get("to", "all")

                cur.execute("INSERT INTO messages(sender,receiver,message,timestamp) VALUES(?,?,?,?)",
                            (username, to, text, datetime.now().isoformat()))
                conn.commit()

                await route_message(username, to, text)

            # -------- TYPING INDICATOR --------
            elif mtype == "typing":
                await broadcast_except(username, {"type": "typing", "user": username})

            # -------- FILE MESSAGE --------
            elif mtype == "file":
                await broadcast({"from": username, "msg": f"📎 File: {msg['file']}"})

            # -------- VOICE MESSAGE --------
            elif mtype == "voice":
                await broadcast({"from": username, "voice_url": msg["voice_url"]})

            # -------- WEBRTC SIGNALING --------
            elif mtype in ["call-offer", "call-answer", "ice-candidate"]:
                to = msg["to"]
                if to in clients:
                    await clients[to].send_text(json.dumps(msg | {"from": username}))

    except WebSocketDisconnect:
        if username in clients:
            del clients[username]
            await broadcast_status()

# ----------------- HELPERS -----------------
async def broadcast_status():
    users = list(clients.keys())
    for ws in clients.values():
        await ws.send_text(json.dumps({"status": users}))

async def broadcast(message: dict):
    for ws in clients.values():
        await ws.send_text(json.dumps(message))

async def broadcast_except(user, message: dict):
    for u, ws in clients.items():
        if u != user:
            await ws.send_text(json.dumps(message))

async def route_message(sender, to, text):
    payload = {"from": sender, "msg": text}

    if to == "all":
        await broadcast(payload)
    else:
        # check if group
        cur.execute("SELECT username FROM group_members WHERE group_name=?", (to,))
        members = cur.fetchall()

        if members:
            for (user,) in members:
                if user in clients:
                    await clients[user].send_text(json.dumps({
                        "from": sender,
                        "msg": text,
                        "group": to
                    }))
        else:
            # private message
            if to in clients:
                await clients[to].send_text(json.dumps(payload))
            if sender in clients:
                await clients[sender].send_text(json.dumps(payload))

# ----------------- FILE UPLOAD -----------------
@app.post("/upload")
async def upload(file: UploadFile):
    path = f"uploads/{file.filename}"
    with open(path, "wb") as f:
        f.write(await file.read())
    return {"file": path}

@app.post("/upload_voice")
async def upload_voice(file: UploadFile):
    path = f"uploads/{file.filename}"
    with open(path, "wb") as f:
        f.write(await file.read())
    return {"voice_url": path}

# ----------------- PROFILE -----------------
@app.post("/profile/{username}")
async def update_profile(username: str, file: UploadFile = None, bio: str = Form("")):
    avatar_path = None
    if file:
        avatar_path = f"uploads/{file.filename}"
        with open(avatar_path, "wb") as f:
            f.write(await file.read())

    cur.execute("UPDATE users SET avatar=?, bio=? WHERE username=?",
                (avatar_path, bio, username))
    conn.commit()
    return {"status": "updated", "avatar": avatar_path, "bio": bio}

# ----------------- ADMIN -----------------
@app.get("/admin/users")
def list_users():
    cur.execute("SELECT username,banned FROM users")
    return cur.fetchall()

@app.post("/admin/ban/{username}")
def ban_user(username: str):
    cur.execute("UPDATE users SET banned=1 WHERE username=?", (username,))
    conn.commit()
    return {"status": "banned"}

# ----------------- GROUP MANAGEMENT -----------------
@app.post("/group/create/{group_name}/{owner}")
def create_group(group_name: str, owner: str):
    cur.execute("INSERT OR IGNORE INTO groups(name, owner) VALUES(?,?)",
                (group_name, owner))
    cur.execute("INSERT OR IGNORE INTO group_members(group_name, username) VALUES(?,?)",
                (group_name, owner))
    conn.commit()
    return {"status": "group created", "group": group_name}

@app.post("/group/add/{group_name}/{username}")
def add_to_group(group_name: str, username: str):
    cur.execute("INSERT OR IGNORE INTO group_members(group_name, username) VALUES(?,?)",
                (group_name, username))
    conn.commit()
    return {"status": "user added", "group": group_name, "user": username}

@app.post("/group/remove/{group_name}/{username}")
def remove_from_group(group_name: str, username: str):
    cur.execute("DELETE FROM group_members WHERE group_name=? AND username=?",
                (group_name, username))
    conn.commit()
    return {"status": "user removed"}

@app.get("/group/list")
def list_groups():
    cur.execute("SELECT name, owner FROM groups")
    return cur.fetchall()

@app.get("/group/members/{group_name}")
def list_group_members(group_name: str):
    cur.execute("SELECT username FROM group_members WHERE group_name=?",
                (group_name,))
    return cur.fetchall()

# ----------------- STATIC (FRONTEND) -----------------
app.mount("/", StaticFiles(directory=".", html=True), name="static")

#uvicorn server:app --reload
