import pytest

from nats_fastapi_bridge import NatsBridge, BridgeError, BridgeTimeout


def test_bridge_error_has_status():
    err = BridgeError("bad", status=400)
    assert err.status == 400
    assert "bad" in str(err)


def test_bridge_timeout_is_bridge_error():
    err = BridgeTimeout("ml.predict", 30)
    assert isinstance(err, BridgeError)
    assert err.status == 504
    assert "ml.predict" in str(err)


def test_default_error_status_is_502():
    err = BridgeError("oops")
    assert err.status == 502


@pytest.mark.asyncio
async def test_request_before_connect_raises():
    bridge = NatsBridge()
    with pytest.raises(BridgeError, match="not connected"):
        await bridge.request("ml.test", {"x": 1})


@pytest.mark.asyncio
async def test_close_when_not_connected():
    """close() shouldn't blow up if we never connected."""
    bridge = NatsBridge()
    await bridge.close()


@pytest.mark.asyncio
async def test_context_manager_without_server():
    """connect() should fail if NATS isn't running."""
    from nats.errors import NoServersError

    bridge = NatsBridge(url="nats://localhost:19999")
    with pytest.raises(NoServersError):
        async with bridge:
            pass
