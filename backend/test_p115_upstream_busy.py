import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core import database
from app.models.schema import ExcelTask, ExcelTaskItem, PendingLink
from app.services import excel_batch, p115, tg_bot


OOM = "OOM command not allowed when used memory > 'maxmemory'."
URL = "https://115.com/s/example"


@pytest.fixture
def service(monkeypatch):
    svc = p115.P115Service(SimpleNamespace(id=1, name="test", save_file_limit=500))
    svc.is_connected = True
    svc.client = SimpleNamespace(
        fs_makedirs_app=AsyncMock(return_value={"state": True, "cid": 42}),
        share_receive_app=AsyncMock(return_value={"state": True}),
    )
    svc._share_snap_with_fallback = AsyncMock(return_value={
        "state": True,
        "data": {"shareinfo": {"share_state": 1}, "list": [{"fid": 7, "n": "sample"}]},
    })
    svc._ensure_save_dir = AsyncMock(return_value=10)
    svc.check_and_prepare_capacity = AsyncMock()
    monkeypatch.setattr(asyncio, "sleep", AsyncMock())
    return svc


@pytest.mark.parametrize("failure", [
    {"state": False, "error": OOM},
    {"state": False, "msg": OOM},
    OSError(5, {"error": OOM}),
    RuntimeError(OOM),
])
async def test_receive_retries_only_the_rejected_request(service, failure):
    receive = service.client.share_receive_app
    receive.side_effect = [failure, {"state": True}]
    result = await service._save_share_link_internal(URL)

    assert result["status"] == "success"
    assert result["to_cid"] == 42
    assert receive.await_count == 2
    assert receive.await_args_list[0] == receive.await_args_list[1]
    service.client.fs_makedirs_app.assert_awaited_once()
    service._share_snap_with_fallback.assert_awaited_once()
    assert len(service._last_save_times) == 1
    assert not service.is_restricted and not service.is_storage_quota_limited


async def test_persistent_oom_has_bounded_backoff_and_no_account_penalty(service):
    service.client.share_receive_app.return_value = {"state": False, "error": OOM}
    result = await service._save_share_link_internal(URL, db_id=8)

    assert result["status"] == "pending" and result["reason"] == "upstream_busy"
    assert result["db_id"] == 8
    assert service.client.share_receive_app.await_count == 3
    assert [c.args[0] for c in asyncio.sleep.await_args_list] == [5, 10]
    assert service.is_connected and not service.is_restricted and not service.is_storage_quota_limited
    assert not service._last_save_times


async def test_normal_api_errors_and_successful_file_names_are_not_retried(service):
    service._share_snap_with_fallback.return_value["data"]["list"][0]["n"] = OOM
    service.client.share_receive_app.return_value = {"state": False, "error": "访问码不正确"}
    result = await service._save_share_link_internal(URL)
    assert result["status"] == "error" and "访问码不正确" in result["message"]
    service.client.share_receive_app.assert_awaited_once()
    asyncio.sleep.assert_not_called()


async def test_busy_login_check_is_not_an_invalid_session(service):
    service.is_connected = False
    service.client.user_info = AsyncMock(return_value={"state": False, "message": OOM})
    result = await service._save_share_link_internal(URL)
    assert result["reason"] == "upstream_busy"
    assert not service.is_login_failed
    service.client.share_receive_app.assert_not_called()


async def test_unknown_outcome_of_share_creation_is_not_replayed(service):
    service.client.share_send_app = AsyncMock(side_effect=TimeoutError())
    with pytest.raises(TimeoutError):
        await service._share_fids_direct([7])
    service.client.share_send_app.assert_awaited_once()


async def test_telegram_queues_once_and_resumes_after_upstream_recovers(service, monkeypatch):
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(PendingLink.__table__.create)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    monkeypatch.setattr(database, "async_session", sessions)
    monkeypatch.setattr(tg_bot, "_get_svc", lambda mode="share": (service, None))
    service.client.share_receive_app.return_value = {"state": False, "error": OOM}
    bot = tg_bot.TGService()
    poll = bot.poll_pending_link
    bot.poll_pending_link = AsyncMock()
    message = SimpleNamespace(text=f"/save {URL}", caption=None, photo=None, entities=[],
                              caption_entities=[], reply_markup=None, chat=SimpleNamespace(id=1),
                              answer=AsyncMock(), reply=AsyncMock())
    try:
        await bot.handle_message(message)
        bot.poll_pending_link.assert_called_once()
        assert "繁忙" in message.answer.return_value.edit_text.await_args.args[0]
        async with sessions() as session:
            pending = (await session.scalars(select(PendingLink))).one()
            assert pending.status == "upstream_busy"
        service.get_share_status = AsyncMock(return_value={
            "is_expired": False, "is_pending": False, "share_state": 1,
        })
        service.client.share_receive_app.return_value = {"state": True}
        await poll(*bot.poll_pending_link.call_args.args)
        assert "直接保存成功" in message.reply.await_args.args[0]
        async with sessions() as session:
            assert await session.scalar(select(PendingLink)) is None
    finally:
        await engine.dispose()


async def test_oom_after_save_retries_sharing_without_receiving_again(service):
    service._fs_category_get_with_fallback = AsyncMock(return_value={"state": True, "size": 100})
    service._get_dir_items = AsyncMock(return_value=[{"id": 7}])
    service.client.share_send_app = AsyncMock(return_value={"state": False, "error": OOM})
    service._ensure_margin_poller = lambda: None
    result = await service.save_and_share(URL, sensitive_replace_enabled=False)
    assert result["status"] == "margin_limited" and result["limit_reason"] == "upstream_busy"
    assert service.margin_queue_size == 1
    assert service._margin_retry_queue[0]["save_result"]["to_cid"] == 42
    service.client.share_receive_app.assert_awaited_once()
    assert service.client.share_send_app.await_count == 3


async def test_batch_share_retry_updates_original_row_and_channels(service, monkeypatch):
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        for model in (ExcelTask, ExcelTaskItem):
            await conn.run_sync(model.__table__.create)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    monkeypatch.setattr(excel_batch, "async_session", sessions)
    bot = AsyncMock()
    monkeypatch.setattr(excel_batch, "tg_service", bot)
    monkeypatch.setattr(tg_bot, "tg_service", bot)
    service.get_history_link = AsyncMock(return_value=None)
    service.save_history_link = AsyncMock()
    service._fs_category_get_with_fallback = AsyncMock(return_value={"state": True, "size": 100})
    service._get_dir_items = AsyncMock(return_value=[{"id": 7}])
    service.client.share_send_app = AsyncMock(return_value={"state": False, "error": OOM})
    service._ensure_margin_poller = lambda: None
    try:
        async with sessions() as session:
            session.add(ExcelTask(id=1, name="batch", target_channels=["destination"]))
            session.add(ExcelTaskItem(id=2, task_id=1, row_index=1, original_url=URL))
            await session.commit()
        await excel_batch.excel_batch_service._process_item(2, svc=service)
        async with sessions() as session:
            assert (await session.get(ExcelTaskItem, 2)).status == "待分享"
        bot.broadcast_to_channels.assert_not_called()
        await service._margin_task_success(service._margin_retry_queue[0], "https://115.com/s/result")
        bot.broadcast_to_channels.assert_awaited_once()
        assert bot.broadcast_to_channels.await_args.kwargs["channel_ids"] == ["destination"]
        async with sessions() as session:
            item = await session.get(ExcelTaskItem, 2)
            assert (item.status, item.new_share_url) == ("成功", "https://115.com/s/result")
            assert (await session.get(ExcelTask, 1)).success_count == 1
        service.client.share_receive_app.assert_awaited_once()
    finally:
        await engine.dispose()
