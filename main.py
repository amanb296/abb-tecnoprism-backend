import os
import sys
import asyncio
from datetime import datetime
import aiofiles
import json
from livekit.agents import AutoSubscribe, JobContext, WorkerOptions, cli
from livekit.plugins import deepgram
from livekit.agents.stt import SpeechEventType
from livekit import rtc, api
from dotenv import load_dotenv

load_dotenv()

async def entrypoint(ctx: JobContext):
    await ctx.connect(auto_subscribe=AutoSubscribe.SUBSCRIBE_ALL)

    # transcript_file = os.getenv("TRANSCRIPTION_FILE", "transcript.txt")
    timestamp = datetime.now().isoformat().replace(":", "-")
    transcript_file = f"transcript_{timestamp}.txt"
    print(f"Agent connected to room {ctx.room.name}. Transcribing to {transcript_file}")

    @ctx.room.on("track_subscribed")
    def on_track_subscribed(track: rtc.Track, publication: rtc.RemoteTrackPublication, participant: rtc.RemoteParticipant):
        if track.kind == rtc.TrackKind.KIND_AUDIO:
            print(f"Subscribed to audio track from {participant.identity} in room {ctx.room.name}")
            asyncio.create_task(transcribe_track(ctx.room, track, participant, transcript_file))

    for participant_id, remote_participant in ctx.room.remote_participants.items():
        for track_id, track_pub in remote_participant.track_publications.items():
            if track_pub.track and track_pub.track.kind == rtc.TrackKind.KIND_AUDIO:
                print(f"Worker found existing audio track from {remote_participant.identity} in room {ctx.room.name}")
                asyncio.create_task(transcribe_track(ctx.room, track_pub.track, remote_participant, transcript_file))

    while True:
        await asyncio.sleep(1)

async def transcribe_track(room: rtc.Room, track: rtc.Track, participant: rtc.RemoteParticipant, transcript_file: str):
    import aiohttp
    async with aiohttp.ClientSession() as http_session:
        try:
            stt = deepgram.STT(http_session=http_session)
        except Exception as e:
            print(f"Error initializing Deepgram STT: {e}")
            return

        audio_stream = rtc.AudioStream(track)
        stt_stream = stt.stream()
        
        async def push_audio():
            try:
                async for frame_event in audio_stream:
                    stt_stream.push_frame(frame_event.frame)
            except Exception as e:
                print(f"Error pushing audio frames to STT: {e}")
            finally:
                try:
                    stt_stream.end_input()
                except AttributeError:
                    pass
        
        async def receive_text():
            try:
                async for event in stt_stream:
                    if event.type == SpeechEventType.FINAL_TRANSCRIPT:
                        if event.alternatives and event.alternatives[0].text:
                            text = event.alternatives[0].text
                            line = f"[{participant.identity}] {text}\n"
                            print(line, end="")
                            async with aiofiles.open(transcript_file, "a") as f:
                                await f.write(line)
                            
                            try:
                                payload = json.dumps({
                                    "type": "transcription",
                                    "participant": participant.identity,
                                    "text": text
                                })
                                # Try publishing via both data channels for ultra-reliability
                                try:
                                    await room.local_participant.publish_data(payload.encode("utf-8"), topic="transcription")
                                except Exception as e:
                                    print(f"Failed to publish data: {e}")

                                try:
                                    await room.local_participant.send_text(payload, topic="transcription")
                                except Exception as e:
                                    print(f"Failed to send text: {e}")
                            except Exception as e:
                                print(f"Error handling transcription event: {e}")
            except Exception as e:
                print(f"Error receiving text from STT stream: {e}")

        await asyncio.gather(push_audio(), receive_text())

async def connect_direct(room_name: str):
    room = rtc.Room()
    transcript_file = os.getenv("TRANSCRIPTION_FILE", "transcript.txt")

    ws_url = os.getenv("LIVEKIT_URL", "ws://localhost:7880")
    api_key = os.getenv("LIVEKIT_API_KEY", "devkey")
    api_secret = os.getenv("LIVEKIT_API_SECRET", "secret")
    
    token = (
        api.AccessToken(api_key, api_secret)
        .with_identity("transcription-agent")
        .with_name("Transcription Agent")
        .with_grants(api.VideoGrants(room_join=True, room=room_name))
    )
    jwt = token.to_jwt()
    
    print(f"Connecting to room {room_name} as direct agent...")
    await room.connect(ws_url, jwt)
    print(f"Agent connected to room {room_name}. Transcribing to {transcript_file}")
    
    @room.on("track_subscribed")
    def on_track_subscribed(track: rtc.Track, publication: rtc.RemoteTrackPublication, participant: rtc.RemoteParticipant):
        if track.kind == rtc.TrackKind.KIND_AUDIO:
            print(f"Subscribed to audio track from {participant.identity} in room {room_name}")
            asyncio.create_task(transcribe_track(room, track, participant, transcript_file))

    for participant_id, remote_participant in room.remote_participants.items():
        for track_id, track_pub in remote_participant.track_publications.items():
            if track_pub.track and track_pub.track.kind == rtc.TrackKind.KIND_AUDIO:
                print(f"Direct agent found existing audio track from {remote_participant.identity} in room {room_name}")
                asyncio.create_task(transcribe_track(room, track_pub.track, remote_participant, transcript_file))

    try:
        while True:
            await asyncio.sleep(1)
    except asyncio.CancelledError:
        pass
    finally:
        await room.disconnect()


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "connect":
        if len(sys.argv) > 2:
            room_name = sys.argv[2]
            asyncio.run(connect_direct(room_name))
        else:
            print("Please specify a room name: python main.py connect <room_name>")
    else:
        cli.run_app(WorkerOptions(entrypoint_fnc=entrypoint, port=0, load_threshold=0.95))



