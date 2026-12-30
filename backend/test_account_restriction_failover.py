import asyncio
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core import database
from app.core.config import settings
from app.models.schema import ExcelTask, ExcelTaskItem, LinkHistory, PendingLink
from app.services import account_manager, excel_batch, p115, tg_bot


def make_pool(count=2):
    manager = account_manager.AccountManager()
    manager._load_balance_enabled = True
    manager.update_last_used = AsyncMock()
    for i in range(1, count + 1):
        svc = p115.P115Service(SimpleNamespace(
            id=i, name=f"test-{i}", priority=i, enabled=True, last_used_at=0,
            storage_quota_until=0, restriction_until=0,
        ))
        svc.is_connected = True
        svc.client = object()
        svc._persist_restriction = AsyncMock()
        svc.check_capacity_and_cleanup = AsyncMock()
        manager._services[i] = svc
    return manager


def save_message():
    return SimpleNamespace(
        text="/save https://115.com/s/abc", caption=None, photo=None, entities=[],
        caption_entities=[], reply_markup=None, chat=SimpleNamespace(id=1),
        answer=AsyncMock(), reply=AsyncMock(),
    )


@pytest.mark.parametrize("balance", [True, False])
def test_restricted_primary_is_skipped_during_connection_verification(balance):
    manager = make_pool()
    manager._load_balance_enabled = balance
    primary, backup = manager.get_all_services()
    primary._restriction_until = time.time() + 3600
    backup.is_connected = False

    assert manager.get_primary_service() is backup
    assert manager.get_service_for_retry({1}) is backup
    backup._restriction_until = time.time() + 3600
    assert manager.get_primary_service() is None
    primary._restriction_until = time.time() - 1
    assert manager.get_primary_service() is primary


async def test_share_restriction_marks_account_and_retries_original_link(monkeypatch):
    manager = make_pool()
    first, second = manager.get_all_services()
    url = "https://115.com/s/abc"
    first._save_share_link_internal = AsyncMock(return_value={
        "status": "success", "to_cid": 7, "names": ["sample"], "share_url": url,
    })
    first._fs_category_get_with_fallback = AsyncMock(return_value={"state": True, "size": 100})
    first._get_dir_items = AsyncMock(return_value=[{"id": 42}])
    first.client = SimpleNamespace(share_send_app=AsyncMock(side_effect=RuntimeError("限制分享")))
    second.save_and_share = AsyncMock(return_value={"status": "success", "share_link": "result"})
    monkeypatch.setattr(asyncio, "sleep", AsyncMock())

    result, selected = await tg_bot.TGService()._save_with_account_failover(
        first, manager, lambda svc: svc.save_and_share(url, sensitive_replace_enabled=False)
    )
    assert first.is_restricted
    assert selected is second
    assert result["share_link"] == "result"
    second.save_and_share.assert_awaited_once_with(url, sensitive_replace_enabled=False)


async def test_batch_start_uses_pool_not_legacy_restriction(monkeypatch):
    from app.api import config, excel
    from fastapi import HTTPException

    manager = make_pool()
    primary, backup = manager.get_all_services()
    primary._restriction_until = time.time() + 3600
    for api in (excel, config):
        monkeypatch.setattr(api, "account_manager", manager)
        monkeypatch.setattr(api, "p115_service", primary)
    start = AsyncMock()
    monkeypatch.setattr(excel.excel_batch_service, "start_task", start)
    assert not (await config.get_config())["p115_restricted"]
    await excel.start_task(1, excel.StartTaskRequest())
    start.assert_awaited_once()

    backup._restriction_until = time.time() + 3600
    assert (await config.get_config())["p115_restricted"]
    with pytest.raises(HTTPException) as error:
        await excel.start_task(1, excel.StartTaskRequest())
    assert error.value.status_code == 400
    start.assert_awaited_once()


@pytest.fixture
async def sessions(monkeypatch):
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        for model in (ExcelTask, ExcelTaskItem, LinkHistory, PendingLink):
            await conn.run_sync(model.__table__.create)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    for module in (database, excel_batch, p115):
        monkeypatch.setattr(module, "async_session", factory)
    yield factory
    await engine.dispose()


@pytest.mark.parametrize("already_restricted", [True, False])
async def test_direct_save_switches_for_the_same_link(monkeypatch, sessions, already_restricted):
    manager = make_pool()
    primary, backup = manager.get_all_services()
    monkeypatch.setattr(account_manager, "account_manager", manager)
    monkeypatch.setattr(settings, "DIRECT_SAVE_ACCOUNT_ID", primary.account.id)
    if already_restricted:
        primary._restriction_until = time.time() + 3600
    primary._share_snap_with_fallback = AsyncMock(side_effect=RuntimeError("限制接收"))
    backup.save_share_link = AsyncMock(return_value={"status": "success"})
    bot = tg_bot.TGService()
    bot.poll_pending_link = AsyncMock()

    await bot.handle_message(save_message())
    assert primary.is_restricted
    assert primary._share_snap_with_fallback.await_count == int(not already_restricted)
    backup.save_share_link.assert_awaited_once()
    assert backup.save_share_link.await_args.args[0] == "https://115.com/s/abc"
    bot.poll_pending_link.assert_not_called()
    async with sessions() as session:
        assert await session.scalar(select(PendingLink)) is None


async def test_all_restricted_queue_once_and_resume_on_backup(monkeypatch, sessions):
    manager = make_pool()
    primary, backup = manager.get_all_services()
    monkeypatch.setattr(account_manager, "account_manager", manager)
    monkeypatch.setattr(settings, "DIRECT_SAVE_ACCOUNT_ID", primary.account.id)
    for svc in (primary, backup):
        svc._restriction_until = time.time() + 3600
        svc.save_share_link = AsyncMock(return_value={"status": "success"})
    bot = tg_bot.TGService()
    poll = bot.poll_pending_link
    bot.poll_pending_link = AsyncMock()
    message = save_message()

    await bot.handle_message(message)
    await bot.handle_message(message)
    bot.poll_pending_link.assert_called_once()
    primary.save_share_link.assert_not_called()
    backup.save_share_link.assert_not_called()
    async with sessions() as session:
        pending = (await session.scalars(select(PendingLink))).one()
        assert pending.status == "restricted"

    backup._restriction_until = 0
    backup.get_share_status = AsyncMock(return_value={
        "is_expired": False, "is_pending": False, "share_state": 1,
    })
    await asyncio.wait_for(poll(*bot.poll_pending_link.call_args.args), timeout=2)
    primary.save_share_link.assert_not_called()
    assert primary.is_restricted
    backup.save_share_link.assert_awaited_once()
    assert backup.save_share_link.await_args.kwargs["db_id"] == pending.id
    async with sessions() as session:
        assert await session.scalar(select(PendingLink)) is None


async def test_batch_retries_until_success_without_global_pause(monkeypatch, sessions):
    manager = make_pool(3)
    first, second, third = manager.get_all_services()
    monkeypatch.setattr(account_manager, "account_manager", manager)
    worker = excel_batch.ExcelBatchService()
    worker.pause_task = AsyncMock()
    worker._share_sub_batch_directory = AsyncMock()
    monkeypatch.setattr(excel_batch, "excel_batch_service", worker)
    for svc in (first, second):
        svc._share_snap_with_fallback = AsyncMock(side_effect=RuntimeError("限制接收"))
    third.save_share_link = AsyncMock(return_value={"status": "success"})
    async with sessions() as session:
        session.add(ExcelTask(id=1, name="batch", status="running", strategy="direct_save",
                              target_account_id=1, share_interval=3, interval_min=0, interval_max=0))
        for i in (1, 2):
            session.add(ExcelTaskItem(task_id=1, row_index=i, original_url=f"https://115.com/s/abc{i}"))
        await session.commit()

    await asyncio.wait_for(worker._worker(), timeout=3)
    worker.pause_task.assert_not_called()
    assert first.is_restricted and second.is_restricted
    assert third.save_share_link.await_count == 2
    worker._share_sub_batch_directory.assert_awaited_once_with(third, "115-Save", None, 1, 2)
    async with sessions() as session:
        task = await session.get(ExcelTask, 1)
        assert (task.status, task.success_count) == ("completed", 2)
        assert await session.scalar(select(PendingLink)) is None


async def test_sub_batch_stays_with_each_saving_account(monkeypatch, sessions):
    manager = make_pool()
    first, second = manager.get_all_services()
    monkeypatch.setattr(account_manager, "account_manager", manager)
    worker = excel_batch.ExcelBatchService()
    worker._share_sub_batch_directory = AsyncMock()
    first.save_share_link = AsyncMock(side_effect=[
        {"status": "success"}, {"status": "pending", "reason": "restricted"},
    ])
    second.save_share_link = AsyncMock(return_value={"status": "success"})
    async with sessions() as session:
        session.add(ExcelTask(id=1, name="batch", status="running", strategy="direct_save",
                              target_account_id=1, share_interval=2, interval_min=0, interval_max=0))
        for i in (1, 2):
            session.add(ExcelTaskItem(task_id=1, row_index=i, original_url=f"https://115.com/s/abc{i}"))
        await session.commit()

    await asyncio.wait_for(worker._worker(), timeout=3)
    assert [c.args for c in worker._share_sub_batch_directory.await_args_list] == [
        (first, "115-Save", None, 1, 1), (second, "115-Save", None, 2, 2),
    ]


@pytest.mark.parametrize("strategy", ["transfer", "push"])
async def test_exhausted_pool_keeps_batch_row_but_allows_push(monkeypatch, sessions, strategy):
    manager = make_pool()
    monkeypatch.setattr(account_manager, "account_manager", manager)
    monkeypatch.setattr(excel_batch, "tg_service", AsyncMock())
    for svc in manager.get_all_services():
        svc._restriction_until = time.time() + 3600
    async with sessions() as session:
        session.add(ExcelTask(id=1, name="batch", status="running", strategy=strategy,
                              interval_min=0, interval_max=0))
        session.add(ExcelTaskItem(id=1, task_id=1, row_index=1, original_url="https://115.com/s/abc"))
        await session.commit()

    await asyncio.wait_for(excel_batch.ExcelBatchService()._worker(), timeout=3)
    async with sessions() as session:
        task = await session.get(ExcelTask, 1)
        item = await session.get(ExcelTaskItem, 1)
        if strategy == "push":
            assert (task.status, item.status) == ("completed", "成功")
            excel_batch.tg_service.broadcast_to_channels.assert_awaited_once()
        else:
            assert (task.status, item.status, task.current_row) == ("paused", "待处理", 1)
            excel_batch.tg_service.broadcast_to_channels.assert_not_called()


async def test_telegram_labels_actual_share_account_even_when_reusing_history(monkeypatch, sessions):
    manager = make_pool()
    first, backup = manager.get_all_services()
    monkeypatch.setattr(account_manager, "account_manager", manager)
    first.get_share_status = AsyncMock(return_value={})
    first.save_and_share = AsyncMock(return_value={"status": "pending", "reason": "restricted"})
    backup.save_and_share = AsyncMock(return_value={"status": "success", "share_link": "https://115.com/s/new"})
    bot = tg_bot.TGService()
    bot.bot = AsyncMock()
    bot._get_enabled_broadcast_channels = lambda _: [{"id": "normal"}, {"id": "brief", "concise": True}]
    for _ in range(2):
        message = save_message()
        message.text = "/share https://115.com/s/abc"
        await bot.handle_message(message)
        assert "分享账号：test-2" in message.reply.await_args.args[0]
        assert bot.bot.send_message.await_count == 2
        for call in bot.bot.send_message.await_args_list:
            text = call.kwargs.get("text") or call.args[1]
            assert text.count("分享账号：test-2") == 1 and "test-1" not in text
            assert "https://115.com/s/new" in text
        bot.bot.reset_mock()
    backup.save_and_share.assert_awaited_once()


async def test_photo_and_multi_part_messages_keep_account_label():
    bot = tg_bot.TGService()
    bot.bot = AsyncMock()
    bot._get_enabled_broadcast_channels = lambda _: [{"id": "photo"}, {"id": "brief", "concise": True}]
    links = ["https://115.com/s/one", "https://115.com/s/two"]
    await bot.broadcast_to_channels(
        {"original": links, "{{share_link}}": links},
        {"full_text": "original" + "🍀" * 520, "photo_id": "photo", "share_account_name": "备用"},
    )
    caption = bot.bot.send_photo.await_args.kwargs["caption"]
    assert bot._get_utf16_len(caption) <= 1024 and caption.endswith("分享账号：备用")
    bot.bot.send_message.assert_awaited_once()
    text = bot.bot.send_message.await_args.args[1]
    assert text.endswith("分享账号：备用") and all(link in text for link in links)
