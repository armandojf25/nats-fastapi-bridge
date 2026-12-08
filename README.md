# nats-fastapi-bridge

Request/reply over NATS JetStream from your FastAPI app.

```python
from nats_fastapi_bridge import NatsBridge

bridge = NatsBridge("nats://localhost:4222", stream="ML_REQUESTS")
await bridge.connect()

result = await bridge.request("ml.predict", {"text": "hello"}, timeout=30)
print(result)  # {"label": "positive", "confidence": 0.95}
```

## What it does

Publishes a JSON message to a JetStream subject with an `X-Reply-To` inbox header, then waits for a response on that inbox. This gives you request/reply semantics over JetStream -- the subscriber side (a bridge or consumer) reads the payload, calls your ML service, and replies to the inbox.

The subscriber can be anything that speaks the same protocol. I use [nats-courier](https://github.com/armandojf25/nats-courier) on the other end.

## Install

```bash
pip install nats-fastapi-bridge
```

Or from git:

```bash
pip install git+https://github.com/armandojf25/nats-fastapi-bridge.git
```

## FastAPI integration

```python
from contextlib import asynccontextmanager
from fastapi import FastAPI, Depends
from nats_fastapi_bridge import NatsBridge, BridgeTimeout, init_bridge, get_bridge

bridge = NatsBridge("nats://localhost:4222")

@asynccontextmanager
async def lifespan(app: FastAPI):
    await bridge.connect()
    init_bridge(bridge)
    yield
    await bridge.close()

app = FastAPI(lifespan=lifespan)

@app.post("/predict")
async def predict(bridge: NatsBridge = Depends(get_bridge)):
    try:
        result = await bridge.request("ml.predict", {"text": "hello"}, timeout=10)
        return result
    except BridgeTimeout:
        return {"error": "ML service timed out"}, 504
```

## Standalone usage

Works outside FastAPI too -- anything async:

```python
async with NatsBridge("nats://localhost:4222") as bridge:
    result = await bridge.request("ml.predict", {"text": "test"})
```

## How the protocol works

```
FastAPI app                   NATS JetStream              Subscriber (nats-courier)
     │                              │                              │
     ├─── subscribe(inbox) ────────►│                              │
     ├─── publish(subject, payload  │                              │
     │       + X-Reply-To: inbox) ─►│──── deliver to consumer ────►│
     │                              │                              │
     │                              │◄─── publish(inbox, response)─┤
     │◄── receive on inbox ─────────│                              │
     │                              │                              │
```

## Error handling

| Exception | When | `.status` |
|-----------|------|-----------|
| `BridgeError` | General failure (not connected, downstream error) | 502 |
| `BridgeTimeout` | No reply within the timeout | 504 |

Both carry a `.status` field matching HTTP codes, so you can forward them to your API response.

## License

MIT
