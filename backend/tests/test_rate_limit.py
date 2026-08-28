import pytest

from app.rate_limit import _check_local, _local_counters


@pytest.fixture(autouse=True)
def _clear_counters():
    _local_counters.clear()
    yield
    _local_counters.clear()


@pytest.mark.asyncio
async def test_requests_within_limit_are_allowed():
    for _ in range(5):
        allowed, _ = await _check_local("1.2.3.4", limit=5, window_seconds=60)
        assert allowed is True


@pytest.mark.asyncio
async def test_requests_over_limit_are_rejected():
    for _ in range(5):
        await _check_local("1.2.3.4", limit=5, window_seconds=60)
    allowed, retry_after = await _check_local("1.2.3.4", limit=5, window_seconds=60)
    assert allowed is False
    assert retry_after > 0


@pytest.mark.asyncio
async def test_different_ips_are_tracked_independently():
    for _ in range(5):
        await _check_local("1.1.1.1", limit=5, window_seconds=60)
    allowed, _ = await _check_local("2.2.2.2", limit=5, window_seconds=60)
    assert allowed is True


@pytest.mark.asyncio
async def test_window_resets_after_it_elapses():
    for _ in range(5):
        await _check_local("1.2.3.4", limit=5, window_seconds=0.05)
    allowed_before_reset, _ = await _check_local("1.2.3.4", limit=5, window_seconds=0.05)
    assert allowed_before_reset is False

    import asyncio
    await asyncio.sleep(0.1)

    allowed_after_reset, _ = await _check_local("1.2.3.4", limit=5, window_seconds=0.05)
    assert allowed_after_reset is True
