import sys
import json

for line in sys.stdin:
    msg = json.loads(line)
    # respond with an echo
    print(json.dumps({
        "jsonrpc": "2.0",
        "id": msg.get("id"),
        "result": {"echo": msg}
    }))
    sys.stdout.flush()
