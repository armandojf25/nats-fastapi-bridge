"""FastAPI dependency for NatsBridge."""

from .client import NatsBridge

_instance: NatsBridge | None = None


def init_bridge(bridge: NatsBridge):
    """Call once at startup to register the bridge instance."""
    global _instance
    _instance = bridge


def get_bridge() -> NatsBridge:
    """FastAPI Depends() injection."""
    if _instance is None:
        raise RuntimeError("bridge not initialized -- call init_bridge() in lifespan")
    return _instance
