import json
import random
import time
from datetime import datetime, timezone
from pathlib import Path

import httpx

URL = "https://stream.wikimedia.org/v2/stream/recentchange"
headers = {
    "User-Agent": "WikiStreamListener/1.0 (tarik.pasalic.1410@gmail.com) httpx/0.28.1",
    "Accept": "text/event-stream",
}

current_hour = None
file_handle = None

output_dir = Path(__file__).resolve().parents[2] / "data/raw"
output_dir.mkdir(parents=True, exist_ok=True)

base_backoff_seconds = 1.0
max_backoff_seconds = 60.0
stable_connection_seconds = 60.0
retry_attempt = 0

timeout_settings = httpx.Timeout(connect=10.0, read=60.0, write=10.0, pool=10.0)

try:
    with httpx.Client(headers=headers) as client:
        while True:
            stream_started_at = None
            try:
                with client.stream("GET", URL, timeout=timeout_settings) as response:
                    response.raise_for_status()
                    stream_started_at = time.monotonic()
                    for line in response.iter_lines():
                        if not line or not line.startswith("data:"):
                            continue
                        try:
                            event = json.loads(line.removeprefix("data:").strip())
                        except json.JSONDecodeError:
                            print("Error in JSON decoding")
                            continue

                        observed_at = datetime.now(timezone.utc)
                        event["_observed_at"] = observed_at.isoformat()
                        event_hour = observed_at.strftime("%Y-%m-%d_%H")

                        if event_hour != current_hour:
                            if file_handle is not None:
                                file_handle.close()
                            current_hour = event_hour
                            file_path = output_dir / f"wiki_changes_{current_hour}.jsonl"
                            file_handle = open(file_path, "a", encoding="utf-8")

                        if file_handle is None:
                            raise RuntimeError("Hourly output file was not opened.")

                        file_handle.write(json.dumps(event, ensure_ascii=False) + "\n")
                        file_handle.flush()
            except httpx.HTTPStatusError as exc:
                status_code = exc.response.status_code
                if status_code not in (408, 429) and status_code < 500:
                    raise
                retry_reason = f"HTTP {status_code}"
            except httpx.RequestError as exc:
                retry_reason = str(exc)
            else:
                retry_reason = "Stream ended"

            if (
                stream_started_at is not None
                and time.monotonic() - stream_started_at >= stable_connection_seconds
            ):
                retry_attempt = 0

            backoff_cap = min(
                max_backoff_seconds,
                base_backoff_seconds * (2 ** retry_attempt),
            )
            retry_delay = random.uniform(0, backoff_cap)
            print(f"{retry_reason}; reconnecting in {retry_delay:.1f}s.")
            time.sleep(retry_delay)
            retry_attempt = min(retry_attempt + 1, 10)

except KeyboardInterrupt:
    print("\nStream stopped by user. File closed safely.")
finally:
    if file_handle is not None:
        file_handle.close()