import json, os
from datetime import datetime, timezone
from dotenv import load_dotenv
from kafka import KafkaProducer
import praw

load_dotenv()

reddit = praw.Reddit(
    client_id=os.getenv("REDDIT_CLIENT_ID"),
    client_secret=os.getenv("REDDIT_CLIENT_SECRET"),
    user_agent=os.getenv("REDDIT_USER_AGENT"),
)

producer = KafkaProducer(
    bootstrap_servers=["localhost:9092"],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    linger_ms=50,
    retries=5,
)

TOPIC = "reddit-comments"

def now_iso():
    return datetime.now(timezone.utc).isoformat()

def publish_comment(c):
    data = {
        "id": c.id,
        "subreddit": str(c.subreddit),
        "author": str(c.author) if c.author else None,
        "created_utc": float(c.created_utc),
        "body_len": len(c.body or ""),
        "ts_ingest": now_iso(),
    }
    producer.send(TOPIC, data)

if __name__ == "__main__":
    print(f"[Producer] Streaming comments to Kafka topic: {TOPIC}")
    try:
        for c in reddit.subreddit("all").stream.comments(skip_existing=True):
            publish_comment(c)
    except KeyboardInterrupt:
        print("Stopping producer…")
    finally:
        producer.flush()
        producer.close()
