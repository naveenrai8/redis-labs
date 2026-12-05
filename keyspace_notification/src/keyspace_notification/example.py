"""
Redis Keyspace Notifications Examples
=====================================
Demonstrates enabling keyspace notifications and subscribing to
key expiry events, SET events, and DEL events.

Requirements: pip install redis
Redis server running on localhost:6379 with password 'redis123'
"""

import redis
import threading
import time

r = redis.Redis(host="localhost", port=6379, password="redis123", decode_responses=True)


# ---------------------------------------------------------------------------
# Helper: listen on a PubSub object for a given duration
# ---------------------------------------------------------------------------
def listen_for_events(pubsub, name, duration=5):
    """Listen for keyspace notification events for `duration` seconds.

    Uses get_message(timeout=...) instead of listen(), because listen() blocks
    until the next event arrives, so a deadline check inside its loop never
    runs once the events stop.
    """
    end_time = time.monotonic() + duration
    while time.monotonic() < end_time:
        # Wait at most 0.2 s for an event, then loop back and re-check the deadline.
        message = pubsub.get_message(ignore_subscribe_messages=True, timeout=0.2)
        if message is None:
            continue
        if message["type"] in ("message", "pmessage"):
            channel = message.get("channel", "")
            data = message["data"]
            pattern = message.get("pattern", "")
            if pattern:
                print(
                    f"  [{name}] Pattern '{pattern}' | Channel: {channel} | Data: {data}"
                )
            else:
                print(f"  [{name}] Channel: {channel} | Data: {data}")
    pubsub.close()


# ===========================================================================
# Example 1: Enable Keyspace Notifications
# ===========================================================================
def example_enable_notifications():
    print("=" * 60)
    print("Example 1: Enable Keyspace Notifications")
    print("=" * 60)

    # Check current setting
    current = r.config_get("notify-keyspace-events")
    print(f"  Current config: {current}")

    # Enable all events (K=keyspace, E=keyevent, A=all types)
    r.config_set("notify-keyspace-events", "KEA")
    updated = r.config_get("notify-keyspace-events")
    print(f"  Updated config: {updated}")
    print("  Keyspace notifications are now enabled for all event types.")
    print()


# ===========================================================================
# Example 2: Subscribe to Key Expiration Events
# ===========================================================================
def example_expiration_events():
    print("=" * 60)
    print("Example 2: Subscribe to Key Expiration Events")
    print("=" * 60)

    # Ensure expired event notifications are on
    r.config_set("notify-keyspace-events", "Ex")

    sub = r.pubsub()
    # Subscribe to expired events on database 0
    sub.subscribe("__keyevent@0__:expired")

    thread = threading.Thread(target=listen_for_events, args=(sub, "ExpirySub", 8))
    thread.start()

    time.sleep(0.3)

    # Create keys with short TTLs
    print("  Setting keys with short TTLs...")
    r.set("session:user:1001", "active", ex=2)
    r.set("session:user:1002", "active", ex=3)
    r.set("task:reminder:abc", "pending", ex=4)

    print("  Keys created:")
    print(f"    session:user:1001 -> TTL: {r.ttl('session:user:1001')}s")
    print(f"    session:user:1002 -> TTL: {r.ttl('session:user:1002')}s")
    print(f"    task:reminder:abc -> TTL: {r.ttl('task:reminder:abc')}s")
    print("  Waiting for expirations (up to 8 seconds)...")
    print()

    thread.join()
    print("  All keys have expired and events were captured.")
    print()


# ===========================================================================
# Example 3: Subscribe to SET Events on Specific Keys
# ===========================================================================
def example_set_events():
    print("=" * 60)
    print("Example 3: Subscribe to SET Events")
    print("=" * 60)

    # Enable string command events
    r.config_set("notify-keyspace-events", "K$")

    sub = r.pubsub()
    # Watch all events on a specific key (keyspace channel)
    sub.subscribe("__keyspace@0__:config:feature_flag")

    thread = threading.Thread(target=listen_for_events, args=(sub, "KeyWatch", 4))
    thread.start()

    time.sleep(0.3)

    # Perform operations on the watched key
    print("  Performing SET on 'config:feature_flag'...")
    r.set("config:feature_flag", "enabled")
    time.sleep(0.5)

    print("  Performing SET again with new value...")
    r.set("config:feature_flag", "disabled")
    time.sleep(0.5)

    print("  Performing APPEND on 'config:feature_flag'...")
    r.append("config:feature_flag", ":v2")
    time.sleep(0.5)

    thread.join()

    # Cleanup
    r.delete("config:feature_flag")
    print()


# ===========================================================================
# Example 4: Pattern Subscribe to Multiple Event Types
# ===========================================================================
def example_pattern_keyevent():
    print("=" * 60)
    print("Example 4: Pattern Subscribe to Multiple Key Events")
    print("=" * 60)

    # Enable all events
    r.config_set("notify-keyspace-events", "KEA")

    sub = r.pubsub()
    # Use pattern to catch all keyevent notifications on db 0
    sub.psubscribe("__keyevent@0__:*")

    thread = threading.Thread(target=listen_for_events, args=(sub, "AllEvents", 4))
    thread.start()

    time.sleep(0.3)

    print("  Performing various operations...")

    # SET
    r.set("demo:key1", "hello")
    time.sleep(0.2)

    # DEL
    r.delete("demo:key1")
    time.sleep(0.2)

    # LPUSH
    r.lpush("demo:list1", "a", "b", "c")
    time.sleep(0.2)

    # SADD
    r.sadd("demo:set1", "x", "y")
    time.sleep(0.2)

    # EXPIRE
    r.expire("demo:set1", 10)
    time.sleep(0.2)

    thread.join()

    # Cleanup
    r.delete("demo:list1", "demo:set1")
    print()


# ===========================================================================
# Example 5: TTL-Based Workflow -- Expiration as a Timer
# ===========================================================================
def example_ttl_workflow():
    print("=" * 60)
    print("Example 5: TTL-Based Workflow (Expiration as Timer)")
    print("=" * 60)

    r.config_set("notify-keyspace-events", "Ex")

    actions_triggered = []

    def expiry_handler(pubsub, duration=6):
        """Run the timer action for each expired `timer:*` key, for `duration` seconds."""
        end_time = time.monotonic() + duration
        while time.monotonic() < end_time:
            # Same reason as listen_for_events: never block past the deadline.
            message = pubsub.get_message(ignore_subscribe_messages=True, timeout=0.2)
            if message is None:
                continue
            if message["type"] == "message":
                key = message["data"]
                if key.startswith("timer:"):
                    task_name = key.replace("timer:", "")
                    actions_triggered.append(task_name)
                    print(
                        f"  [Timer] Key '{key}' expired -> triggering action for '{task_name}'"
                    )
        pubsub.close()

    sub = r.pubsub()
    sub.subscribe("__keyevent@0__:expired")

    thread = threading.Thread(target=expiry_handler, args=(sub, 6))
    thread.start()

    time.sleep(0.3)

    # Set timers as keys with TTL
    print("  Setting timers:")
    r.set("timer:send_reminder", "", ex=1)
    print("    timer:send_reminder -> fires in 1s")
    r.set("timer:close_ticket", "", ex=2)
    print("    timer:close_ticket  -> fires in 2s")
    r.set("timer:cleanup_temp", "", ex=3)
    print("    timer:cleanup_temp  -> fires in 3s")
    print("  Waiting for timers to fire...")
    print()

    thread.join()

    print(f"  Actions triggered: {actions_triggered}")
    print()


# ===========================================================================
# Main
# ===========================================================================
if __name__ == "__main__":
    print("Redis Keyspace Notifications Examples")
    print("=" * 60)
    print()

    # notify-keyspace-events is a server-wide setting, so remember it and put it
    # back at the end, even if an example fails or you press Ctrl+C.
    original = r.config_get("notify-keyspace-events")["notify-keyspace-events"]
    try:
        example_enable_notifications()
        example_expiration_events()
        example_set_events()
        example_pattern_keyevent()
        example_ttl_workflow()
    finally:
        r.config_set("notify-keyspace-events", original)
        print(f"Restored notify-keyspace-events to {original!r}. All examples completed.")
