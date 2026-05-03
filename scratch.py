from livekit.agents import stt

with open("scratch_out.txt", "w") as f:
    f.write(str(dir(stt)) + "\n")
    f.write(str(dir(stt.SpeechEventType)) + "\n")