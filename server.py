from fastapi import FastAPI, Query
from fastapi.middleware.cors import CORSMiddleware
import os
from livekit import api
from dotenv import load_dotenv

load_dotenv()

app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

current_room_name = "transcription-room"

@app.get("/set-room")
def set_room(room: str = Query(...)):
    global current_room_name
    current_room_name = room
    import subprocess
    import sys
    import os
    main_py = os.path.join(os.path.dirname(__file__), "main.py")
    python_exe = sys.executable
    print(f"[server] Connecting direct agent to room: {room}")
    subprocess.Popen([python_exe, main_py, "connect", room])
    return {"status": "ok"}

@app.get("/latest-room")
def get_latest_room():
    global current_room_name
    return {"room": current_room_name}

@app.get("/token")
def get_token(room: str = Query(...), identity: str = Query("web-client")):
    ws_url = os.getenv("LIVEKIT_URL", "ws://localhost:7880")
    api_key = os.getenv("LIVEKIT_API_KEY", "devkey")
    api_secret = os.getenv("LIVEKIT_API_SECRET", "secret")
    
    token = (
        api.AccessToken(api_key, api_secret)
        .with_identity(identity)
        .with_grants(api.VideoGrants(room_join=True, room=room))
    )
    return {"token": token.to_jwt(), "url": ws_url}

@app.get("/transcript")
def get_transcript():
    transcript_file = os.getenv("TRANSCRIPTION_FILE", "transcript.txt")
    if os.path.exists(transcript_file):
        with open(transcript_file, "r") as f:
            content = f.read()
        return {"transcript": content}
    return {"transcript": ""}

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8001)
