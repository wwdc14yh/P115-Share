import asyncio
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core import database
from app.core.config import settings
from app.models.schema import ExcelTask, ExcelTaskItem, LinkHistory, PendingLink, SystemSettings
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
async def sessions(monkeypatch, tmp_path):
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'test.db'}")
    async with engine.begin() as conn:
        for model in (ExcelTask, ExcelTaskItem, LinkHistory, PendingLink, SystemSettings):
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
    async def wait_for_recovery(*args):
        await asyncio.Event().wait()

    bot.poll_pending_link = AsyncMock(side_effect=wait_for_recovery)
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
    background = bot._pending_polls[pending.id]
    background.cancel()
    await asyncio.gather(background, return_exceptions=True)
    await asyncio.wait_for(poll(*bot.poll_pending_link.call_args.args), timeout=2)
    primary.save_share_link.assert_not_called()
    assert primary.is_restricted
    backup.save_share_link.assert_awaited_once()
    assert backup.save_share_link.await_args.kwargs["db_id"] == pending.id
    async with sessions() as session:
        assert await session.scalar(select(PendingLink)) is None


@pytest.fixture
def recovery_clock(monkeypatch):
    clock = SimpleNamespace(now=10000, waits=[])
    yield_to_loop = asyncio.sleep

    async def advance(seconds):
        clock.waits.append(seconds)
        clock.now += seconds
        await yield_to_loop(0)

    monkeypatch.setattr(tg_bot, "time", SimpleNamespace(time=lambda: clock.now, monotonic=lambda: clock.now))
    monkeypatch.setattr(asyncio, "sleep", advance)
    return clock


def ready_share_service():
    svc = make_pool(1).get_primary_service()
    svc.get_share_status = AsyncMock(return_value={
        "is_expired": False, "is_pending": False, "share_state": 1,
    })
    svc.save_history_link = AsyncMock()
    return svc


async def test_restricted_backlog_is_serial_and_reselects_after_wait(monkeypatch, sessions, recovery_clock):
    bot = tg_bot.TGService()
    bot.broadcast_to_channels = AsyncMock()
    primary, backup = ready_share_service(), ready_share_service()
    used = []

    def select_service(mode):
        return (primary if recovery_clock.now < 10600 else backup), None

    async def share(url, **kwargs):
        used.append((url, recovery_clock.now))
        return {"status": "success", "share_link": url + "new"}

    primary.save_and_share = AsyncMock(side_effect=share)
    backup.save_and_share = AsyncMock(side_effect=share)
    monkeypatch.setattr(tg_bot, "_get_svc", select_service)
    urls = [f"https://115.com/s/sample{i}" for i in range(3)]
    await asyncio.gather(*(
        bot.poll_pending_link(save_message(), {"share_url": url, "reason": "restricted"})
        for url in urls
    ))
    assert used == list(zip(urls, [10000, 10600, 11200]))
    assert primary.save_and_share.await_count == 1
    assert backup.save_and_share.await_count == 2
    assert bot.broadcast_to_channels.await_count == 3


async def test_recovery_survives_restart_and_does_not_delay_audits(monkeypatch, sessions, recovery_clock):
    svc = ready_share_service()
    monkeypatch.setattr(tg_bot, "_get_svc", lambda mode="share": (svc, None))
    starts = []

    async def save(url, **kwargs):
        starts.append((url, recovery_clock.now))
        return {"status": "success"}

    svc.save_share_link = AsyncMock(side_effect=save)
    pending = {"reason": "restricted", "metadata": {"command_mode": "save"}}
    await tg_bot.TGService().poll_pending_link(save_message(), {**pending, "share_url": "first"})
    recovery_clock.now += 100
    restarted = tg_bot.TGService()
    await restarted.poll_pending_link(save_message(), {**pending, "share_url": "audit", "reason": "auditing"})
    await restarted.poll_pending_link(save_message(), {**pending, "share_url": "after-restart"})
    assert starts == [("first", 10000), ("audit", 10160), ("after-restart", 10600)]


async def test_recovery_waits_after_long_running_share(monkeypatch, sessions, recovery_clock):
    svc = ready_share_service()
    monkeypatch.setattr(tg_bot, "_get_svc", lambda mode: (svc, None))
    starts = []

    async def save(url, **kwargs):
        starts.append(recovery_clock.now)
        if url == "slow":
            await asyncio.sleep(900)
        return {"status": "success"}

    svc.save_share_link = AsyncMock(side_effect=save)
    bot = tg_bot.TGService()
    for url in ("slow", "next"):
        await bot.poll_pending_link(save_message(), {
            "share_url": url, "reason": "restricted", "metadata": {"command_mode": "save"},
        })
    assert starts == [10000, 11500]


async def test_account_wait_does_not_expire_queued_links(monkeypatch, sessions, recovery_clock):
    svc = ready_share_service()
    svc.save_share_link = AsyncMock(return_value={"status": "success"})
    monkeypatch.setattr(settings, "TG_POLL_TIMEOUT_HOURS", 1)
    monkeypatch.setattr(tg_bot, "_get_svc", lambda mode: (
        svc if recovery_clock.now >= 17205 else None, None,
    ))
    await tg_bot.TGService().poll_pending_link(save_message(), {
        "share_url": "long-wait", "reason": "restricted", "metadata": {"command_mode": "save"},
    })
    svc.save_share_link.assert_awaited_once()
    assert recovery_clock.now == 17205


async def test_cancelled_wait_keeps_link_and_releases_recovery_slot(monkeypatch, sessions, recovery_clock):
    svc = ready_share_service()
    monkeypatch.setattr(tg_bot, "_get_svc", lambda mode: (svc, None))
    svc.save_share_link = AsyncMock(return_value={"status": "success"})
    bot = tg_bot.TGService()
    metadata = {"command_mode": "save"}
    await bot.poll_pending_link(save_message(), {
        "share_url": "first", "reason": "restricted", "metadata": metadata,
    })
    async with sessions() as session:
        pending = PendingLink(share_url="cancelled", status="restricted", metadata_json=metadata)
        session.add(pending)
        await session.commit()

    sleeping = asyncio.Event()
    advance = asyncio.sleep

    async def pause(seconds):
        sleeping.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(asyncio, "sleep", pause)
    waiting = asyncio.create_task(bot.poll_pending_link(save_message(), {
        "share_url": pending.share_url, "reason": "restricted", "metadata": metadata, "db_id": pending.id,
    }))
    await asyncio.wait_for(sleeping.wait(), timeout=2)
    waiting.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiting
    async with sessions() as session:
        assert await session.get(PendingLink, pending.id) is not None
    monkeypatch.setattr(asyncio, "sleep", advance)
    await bot.poll_pending_link(save_message(), {
        "share_url": "after-cancel", "reason": "restricted", "metadata": metadata,
    })
    assert recovery_clock.now == 10600
    assert [call.args[0] for call in svc.save_share_link.await_args_list] == ["first", "after-cancel"]


async def test_restriction_transition_remains_paced_after_another_restart(monkeypatch, sessions, recovery_clock):
    svc = ready_share_service()
    monkeypatch.setattr(tg_bot, "_get_svc", lambda mode: (svc, None))
    bot = tg_bot.TGService()
    svc.save_share_link = AsyncMock(return_value={"status": "success"})
    await bot.poll_pending_link(save_message(), {
        "share_url": "first", "reason": "restricted", "metadata": {"command_mode": "save"},
    })
    async with sessions() as session:
        pending = PendingLink(share_url="transition", status="upstream_busy",
                              metadata_json={"command_mode": "save"})
        session.add(pending)
        await session.commit()
    starts = []

    async def save(url, **kwargs):
        starts.append(recovery_clock.now)
        if len(starts) == 1:
            return {"status": "pending", "reason": "restricted"}
        if len(starts) == 2:
            return {"status": "pending", "reason": "upstream_busy"}
        return {"status": "success"}

    svc.save_share_link.side_effect = save
    advance = asyncio.sleep

    async def interrupt_next_retry(seconds):
        if seconds == 300 and len(starts) == 2:
            raise asyncio.CancelledError
        await advance(seconds)

    monkeypatch.setattr(asyncio, "sleep", interrupt_next_retry)
    with pytest.raises(asyncio.CancelledError):
        await bot.poll_pending_link(save_message(), {
            "share_url": pending.share_url, "reason": pending.status,
            "metadata": pending.metadata_json, "db_id": pending.id,
        })
    async with sessions() as session:
        restored = await session.get(PendingLink, pending.id)
        assert restored.status == "upstream_busy"
        assert restored.metadata_json["restricted_backlog"] is True
    monkeypatch.setattr(asyncio, "sleep", advance)
    await tg_bot.TGService().poll_pending_link(save_message(), {
        "share_url": restored.share_url, "reason": restored.status,
        "metadata": restored.metadata_json, "db_id": restored.id,
    })
    assert starts == [10300, 10600, 11200]
    async with sessions() as session:
        assert await session.get(PendingLink, pending.id) is None


@pytest.mark.parametrize("restricted_again", [False, True])
async def test_restricted_share_retries_use_same_gate_and_owning_account(monkeypatch, sessions, recovery_clock, restricted_again):
    svc, other = ready_share_service(), ready_share_service()
    other.create_share_link = AsyncMock()
    monkeypatch.setattr(tg_bot, "_get_svc", lambda mode: (other, None))
    bot = tg_bot.TGService()
    bot.send_admin_msg = AsyncMock()
    monkeypatch.setattr(tg_bot, "tg_service", bot)
    other.save_share_link = AsyncMock(return_value={"status": "success"})
    await bot.poll_pending_link(save_message(), {
        "share_url": "first", "reason": "restricted", "metadata": {"command_mode": "save"},
    })
    starts = []

    async def share(saved):
        starts.append((saved["to_cid"], recovery_clock.now))
        if restricted_again and len(starts) == 1:
            return {"status": "pending", "reason": "restricted"}
        return "https://115.com/s/shared"

    svc.create_share_link = AsyncMock(side_effect=share)
    svc._margin_task_success = AsyncMock()
    svc._ensure_margin_poller = lambda: None
    for cid in (7, 8):
        svc._enqueue_margin_retry({"to_cid": cid}, {"restricted_backlog": True})
    await svc._margin_retry_poller()
    expected = [(7, 10600), (7, 11200), (8, 11800)] if restricted_again else [(7, 10600), (8, 11200)]
    assert starts == expected
    assert svc._margin_task_success.await_count == 2
    other.create_share_link.assert_not_called()
    assert svc.margin_queue_size == 0


async def test_startup_restores_oldest_first_without_duplicate_workers(monkeypatch, sessions, recovery_clock):
    svc = ready_share_service()
    monkeypatch.setattr(tg_bot, "_get_svc", lambda mode="share": (svc, None))
    bot = tg_bot.TGService()
    starts = []

    async def save(url, **kwargs):
        starts.append((url, recovery_clock.now))
        return {"status": "success"}

    svc.save_share_link = AsyncMock(side_effect=save)
    async with sessions() as session:
        for url in ("oldest", "middle", "newest"):
            session.add(PendingLink(share_url=url, status="restricted",
                                    metadata_json={"command_mode": "save"}))
        await session.commit()
    ready = asyncio.Event()
    recovered_poll = bot._recovered_poll

    async def restore(pending_info):
        await ready.wait()
        await recovered_poll(pending_info)

    monkeypatch.setattr(bot, "_recovered_poll", restore)
    await bot.recover_pending_tasks()
    await bot.recover_pending_tasks()
    workers = list(bot._pending_polls.values())
    ready.set()
    await asyncio.gather(*workers)
    assert starts == [("oldest", 10000), ("middle", 10600), ("newest", 11200)]
    async with sessions() as session:
        assert await session.scalar(select(PendingLink)) is None


async def test_scheduled_share_review_only_broadcasts_and_skips_recovery_gate(monkeypatch, sessions, recovery_clock):
    svc = ready_share_service()
    svc.save_share_link = AsyncMock(return_value={"status": "success"})
    monkeypatch.setattr(tg_bot, "_get_svc", lambda mode="share": (svc, None))
    bot = tg_bot.TGService()
    await bot.poll_pending_link(save_message(), {
        "share_url": "first", "reason": "restricted", "metadata": {"command_mode": "save"},
    })
    bot._complete_scheduled_share_review = AsyncMock()
    manager = SimpleNamespace(get_service_by_id=AsyncMock(return_value=svc))
    monkeypatch.setattr(account_manager, "account_manager", manager)
    await bot.poll_pending_link(save_message(), {
        "share_url": "scheduled", "reason": "auditing",
        "metadata": {"restricted_backlog": True, "scheduled_share_review": {"account_id": 1}},
    })
    assert recovery_clock.now == 10060
    svc.save_share_link.assert_awaited_once()
    bot._complete_scheduled_share_review.assert_awaited_once()


async def test_resubmitted_backlog_link_cannot_bypass_recovery_interval(monkeypatch, sessions, recovery_clock):
    svc = ready_share_service()
    svc.save_share_link = AsyncMock(return_value={"status": "success"})
    monkeypatch.setattr(tg_bot, "_get_svc", lambda mode: (svc, None))
    bot = tg_bot.TGService()

    async def waiting(*args):
        await asyncio.Event().wait()

    bot.poll_pending_link = AsyncMock(side_effect=waiting)
    message = save_message()
    pending = await bot._queue_retry_link(message, "https://115.com/s/abc", {"command_mode": "save"}, "restricted")
    try:
        recovery_clock.now += 120
        await bot.handle_message(message)
        svc.save_share_link.assert_not_called()
        bot.poll_pending_link.assert_called_once()
        assert "10 分钟" in message.answer.return_value.edit_text.await_args.args[0]
    finally:
        worker = bot._pending_polls[pending["db_id"]]
        worker.cancel()
        await asyncio.gather(worker, return_exceptions=True)


async def test_restricted_file_owner_does_not_block_other_accounts(monkeypatch, sessions, recovery_clock):
    owner, available = ready_share_service(), ready_share_service()
    owner._restriction_until = time.time() + 3600
    monkeypatch.setattr(tg_bot, "_get_svc", lambda mode: (available, None))
    bot = tg_bot.TGService()
    monkeypatch.setattr(tg_bot, "tg_service", bot)
    available.save_share_link = AsyncMock(return_value={"status": "success"})
    owner.create_share_link = AsyncMock(return_value="shared")
    sleeping, recovered = asyncio.Event(), asyncio.Event()
    advance = asyncio.sleep

    async def controlled_sleep(seconds):
        if seconds == 5 and asyncio.current_task() is blocked:
            sleeping.set()
            await recovered.wait()
        else:
            await advance(seconds)

    monkeypatch.setattr(asyncio, "sleep", controlled_sleep)
    blocked = asyncio.create_task(owner._retry_queued_share({
        "save_result": {"to_cid": 1}, "metadata": {"restricted_backlog": True},
    }))
    try:
        await asyncio.wait_for(sleeping.wait(), timeout=2)
        await asyncio.wait_for(bot.poll_pending_link(save_message(), {
            "share_url": "other-account", "reason": "restricted", "metadata": {"command_mode": "save"},
        }), timeout=2)
        available.save_share_link.assert_awaited_once()
        owner.create_share_link.assert_not_called()
        owner._restriction_until = 0
        recovered.set()
        assert await asyncio.wait_for(blocked, timeout=2) == "shared"
        assert recovery_clock.now == 10600
    finally:
        blocked.cancel()
        await asyncio.gather(blocked, return_exceptions=True)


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
