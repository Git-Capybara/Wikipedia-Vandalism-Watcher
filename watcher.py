import json
import os
import time
from collections import deque
import requests
from dotenv import load_dotenv
from requests_sse import EventSource

load_dotenv()  # Loads variables from a local .env file if present

# --- Config ---
STREAM_URL = "https://stream.wikimedia.org/v2/stream/recentchange"
DISCORD_WEBHOOK_URL = os.environ.get("DISCORD_WEBHOOK_URL")
HEADERS = {
    "User-Agent": "VandalismWatcher/1.0 (https://github.com/Git-Capybara/Wikipedia-Vandalism-Watcher)"
}

WINDOW_SECONDS = 120        # 2-minute rolling window
CLUEBOT_THRESHOLD = 4       # ClueBot NG edits in window
REVERT_THRESHOLD = 10       # "reverted" edit summaries in window
COOLDOWN_SECONDS = 900      # 15-minute cooldown between alerts

cluebot_times = deque()
revert_times = deque()
last_alert_time = 0.0


def prune(dq: deque, now: float) -> None:
    while dq and now - dq[0] > WINDOW_SECONDS:
        dq.popleft()


def send_discord_alert(cluebot_count: int, revert_count: int) -> None:
    payload = {
        "content": (
            f"**Vandalism Wave**\n"
            f"Last {WINDOW_SECONDS // 60} min: "
            f"**{cluebot_count}** ClueBot NG edits | "
            f"**{revert_count}** `reverted` edit summaries"
        )
    }
    try:
        resp = requests.post(DISCORD_WEBHOOK_URL, json=payload, timeout=10)
        resp.raise_for_status()
    except requests.RequestException as e:
        print(f"Discord webhook error: {e}")


def listen() -> None:
    global last_alert_time
    with EventSource(STREAM_URL, headers=HEADERS) as stream:
        for event in stream:
            if event.type != "message":
                continue
            try:
                change = json.loads(event.data)
            except ValueError:
                continue

            if change.get("server_name") != "en.wikipedia.org" or change.get("type") != "edit":
                continue

            now = time.time()
            user = change.get("user", "")
            comment = change.get("comment", "").lower()

            if user == "ClueBot NG":
                cluebot_times.append(now)
            elif "reverted" in comment:
                revert_times.append(now)

            prune(cluebot_times, now)
            prune(revert_times, now)

            if len(cluebot_times) >= CLUEBOT_THRESHOLD or len(revert_times) >= REVERT_THRESHOLD:
                if now - last_alert_time >= COOLDOWN_SECONDS:
                    send_discord_alert(len(cluebot_times), len(revert_times))
                    last_alert_time = now


def main() -> None:
    if not DISCORD_WEBHOOK_URL:
        raise RuntimeError("DISCORD_WEBHOOK_URL not set.")

    while True:
        try:
            listen()
        except Exception as e:
            print(f"Stream disconnected ({e}). Reconnecting in 5 seconds...")
            time.sleep(5)


if __name__ == "__main__":
    main()
