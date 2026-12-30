import asyncio
from types import SimpleNamespace

from app.services.account_manager import AccountManager
from app.services.p115 import P115Service
from app.services.tg_bot import TGService


def test_monthly_storage_quota_error_extracts_reset_timestamp():
    result = P115Service._storage_quota_error_payload(
        4100013,
        {"space_tip": {"reset_time": 1796054400}},
        "本月存储额度不足",
    )

    assert result == {
        "status": "error",
        "error_type": "storage_quota",
        "message": "本月存储额度不足",
        "reset_time": 1796054400.0,
    }


def test_api_errno_takes_precedence_over_wrapping_os_errno():
    assert P115Service._get_error_errno(5, {"errno": 4100013}) == 4100013


class StubService:
    is_restricted = False

    def __init__(self, account_id):
        self.account = SimpleNamespace(id=account_id, storage_quota_until=0)

    @property
    def is_storage_quota_limited(self):
        return self.account.storage_quota_until > 0


class StubAccountManager:
    def __init__(self, services):
        self.services = services
        self.marked = []
        self.updated_last_used = []

    async def update_last_used(self, account_id):
        self.updated_last_used.append(account_id)

    async def mark_storage_quota_limited(self, account_id, reset_time):
        self.marked.append((account_id, reset_time))
        next(service for service in self.services if service.account.id == account_id).account.storage_quota_until = reset_time

    def get_service_for_retry(self, excluded_account_ids):
        return next(
            (
                service for service in self.services
                if service.account.id not in excluded_account_ids
                and not service.is_storage_quota_limited
            ),
            None,
        )


def test_retry_selection_respects_queue_priority_and_account_limits():
    available_by_queue = StubService(1)
    available_by_queue.account.priority = 1
    available_by_queue.account.enabled = True
    available_by_queue.account.last_used_at = 0
    available_by_queue.is_restricted = False
    available_by_queue.is_connected = True
    available_by_queue.queue_size = 5

    available_by_priority = StubService(2)
    available_by_priority.account.priority = 2
    available_by_priority.account.enabled = True
    available_by_priority.account.last_used_at = 0
    available_by_priority.is_restricted = False
    available_by_priority.is_connected = True
    available_by_priority.queue_size = 1

    quota_limited = StubService(3)
    quota_limited.account.priority = 0
    quota_limited.account.enabled = True
    quota_limited.is_restricted = False
    quota_limited.is_connected = True
    quota_limited.queue_size = 0
    quota_limited.account.storage_quota_until = 1796054400

    manager = AccountManager.__new__(AccountManager)
    manager._services = {
        1: available_by_queue,
        2: available_by_priority,
        3: quota_limited,
    }
    manager._load_balance_enabled = True

    assert manager.get_service_for_retry(set()) is available_by_priority


def test_quota_limited_account_is_skipped_and_save_retried():
    first, second = StubService(1), StubService(2)
    manager = StubAccountManager([first, second])
    calls = []

    async def save(service):
        calls.append(service.account.id)
        if service is first:
            return {
                "status": "error",
                "error_type": "storage_quota",
                "message": "本月存储额度不足",
                "reset_time": 1796054400,
            }
        return {"status": "success"}

    result, selected = asyncio.run(
        TGService.__new__(TGService)._save_with_account_failover(first, manager, save)
    )

    assert result == {"status": "success"}
    assert selected is second
    assert calls == [1, 2]
    assert manager.marked == [(1, 1796054400)]


def test_quota_error_is_returned_after_all_available_accounts_fail():
    first, second = StubService(1), StubService(2)
    manager = StubAccountManager([first, second])

    async def save(service):
        return {
            "status": "error",
            "error_type": "storage_quota",
            "message": "本月存储额度不足",
            "reset_time": 1796054400 + service.account.id,
        }

    result, _ = asyncio.run(
        TGService.__new__(TGService)._save_with_account_failover(first, manager, save)
    )

    assert result["error_type"] == "storage_quota"
    assert result["message"] == "所有可用账号的本月存储额度不足，暂无法转存"
    assert manager.marked == [(1, 1796054401), (2, 1796054402)]
