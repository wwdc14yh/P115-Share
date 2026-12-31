from aiogram import Bot, Dispatcher, types
from aiogram.filters import Command
from aiogram.types import BotCommand
from aiogram.client.session.aiohttp import AiohttpSession
from aiogram.exceptions import TelegramAPIError, TelegramNetworkError, TelegramRetryAfter
from aiohttp_socks import (
    ProxyConnectionError,
    ProxyConnector,
    ProxyError,
    ProxyTimeoutError,
    SocksError,
)
from html.parser import HTMLParser
from contextlib import asynccontextmanager
from app.core.config import settings
from app.services.account_manager import get_scheduled_service, share_account_name
from app.services.mh_decrypt import resolve_display_share_url
from loguru import logger
import aiohttp
import asyncio
import re
import time
from datetime import datetime
from urllib.parse import urljoin, urlsplit


class _TelegraphPageParser(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.hrefs = []
        self.text_parts = []

    def handle_starttag(self, tag, attrs):
        if tag.lower() == "a":
            href = dict(attrs).get("href")
            if href:
                self.hrefs.append(href)

    def handle_data(self, data):
        self.text_parts.append(data)

def _get_svc(command_mode="share"):
    preferred_id = settings.DIRECT_SAVE_ACCOUNT_ID if command_mode == "save" else None
    return get_scheduled_service(preferred_id)

class TGService:
    # 60s 内同一链接去重窗口（秒）
    _DEDUP_WINDOW = 60
    _RECOVERY_INTERVAL = 600
    _RECOVERY_DEADLINE_KEY = "tg_restricted_next_run"

    def __init__(self):
        self.bot = None
        self.dp = None
        self.polling_task = None
        self.is_connected = False
        self._lock = asyncio.Lock()
        self._current_polling_id = 0
        self._verify_tasks = []
        self._commands_registered = False
        self._recovery_lock = asyncio.Lock()
        self._pending_queue_lock = asyncio.Lock()
        self._pending_polls: dict[int, asyncio.Task] = {}
        self._pending_links: dict[str, dict] = {}
        # url -> 开始处理时的时间戳，用于60s内去重
        self._processing_urls: dict[str, float] = {}
        if settings.TG_BOT_TOKEN:
            self.init_bot(settings.TG_BOT_TOKEN)

    def _start_pending_poll(self, pending_info, message=None):
        """同一数据库记录只保留一个后台轮询任务。"""
        pending_info = {"status": "pending", **pending_info}
        db_id = pending_info.get("db_id")
        current = self._pending_polls.get(db_id)
        if current is not None and not current.done():
            return
        coroutine = (self.poll_pending_link(message, pending_info) if message is not None
                     else self._recovered_poll(pending_info))
        task = asyncio.create_task(coroutine)
        if db_id is not None:
            self._pending_polls[db_id] = task
        self._pending_links[pending_info["share_url"]] = pending_info

        def completed(finished):
            if self._pending_polls.get(db_id) is finished:
                self._pending_polls.pop(db_id, None)
            if self._pending_links.get(pending_info["share_url"]) is pending_info:
                self._pending_links.pop(pending_info["share_url"], None)
            if not finished.cancelled() and finished.exception() is not None:
                logger.error(f"排队链接处理失败，保留数据库记录以便恢复: {finished.exception()}")

        task.add_done_callback(completed)

    async def _update_pending_state(self, pending_info, reason):
        """持久化状态变化，曾因封控排队的链接始终沿用恢复限速。"""
        from app.core.database import async_session
        from app.models.schema import PendingLink

        metadata = dict(pending_info.get("metadata") or {})
        if reason == "restricted":
            metadata["restricted_backlog"] = True
        pending_info.update(reason=reason, metadata=metadata)
        registered = self._pending_links.get(pending_info["share_url"])
        if registered and registered.get("db_id") == pending_info.get("db_id"):
            registered.update(reason=reason, metadata=metadata)
        if pending_info.get("db_id"):
            async with async_session() as session:
                task = await session.get(PendingLink, pending_info["db_id"])
                if task:
                    task.status = reason
                    task.metadata_json = metadata
                    await session.commit()

    async def _set_recovery_deadline(self):
        from app.core.database import async_session
        from app.models.schema import SystemSettings

        async with async_session() as session:
            await session.merge(SystemSettings(
                key=self._RECOVERY_DEADLINE_KEY,
                value=str(time.time() + self._RECOVERY_INTERVAL),
            ))
            await session.commit()

    @asynccontextmanager
    async def _pending_service(self, command_mode, recovery_backlog, fixed_svc=None):
        if not recovery_backlog:
            yield (fixed_svc, None) if fixed_svc is not None else _get_svc(command_mode)
            return

        from app.core.database import async_session
        from app.models.schema import SystemSettings

        while True:
            # 等待账号时不占用全局锁，让其他可执行的积压任务继续前进。
            svc, acct_mgr = (fixed_svc, None) if fixed_svc is not None else _get_svc(command_mode)
            if svc is None or svc.is_restricted:
                await asyncio.sleep(5)
                continue
            # 锁覆盖限速等待、账号重选和实际处理，防止恢复时同时提交。
            async with self._recovery_lock:
                async with async_session() as session:
                    state = await session.get(SystemSettings, self._RECOVERY_DEADLINE_KEY)
                    next_run = float(state.value) if state else 0
                while next_run > time.time():
                    await asyncio.sleep(next_run - time.time())
                # 等待期间账号状态可能变化；补分享仍需沿用文件所属账号。
                svc, acct_mgr = (fixed_svc, None) if fixed_svc is not None else _get_svc(command_mode)
                if svc is None or svc.is_restricted:
                    continue

                # 开始前预留时间，进程重启或处理中断也不能绕过冷却期。
                await self._set_recovery_deadline()
                try:
                    yield svc, acct_mgr
                finally:
                    # 从完成时计算，耗时较长的分享也不会与下一条挤在一起。
                    await self._set_recovery_deadline()
                return

    async def _save_with_account_failover(self, svc, acct_mgr, save_operation):
        """受限或月度额度不足时切换账号，同一条链接每个账号最多尝试一次。"""
        attempted_account_ids = set()
        current_svc = svc
        last_result = None
        restricted_result = None

        while current_svc:
            account = current_svc.account
            account_id = account.id if account else None
            if account_id is not None and account_id in attempted_account_ids:
                break
            if account_id is not None:
                attempted_account_ids.add(account_id)

            if current_svc.is_restricted:
                last_result = {"status": "pending", "reason": "restricted"}
            elif current_svc.is_storage_quota_limited:
                last_result = {
                    "status": "error",
                    "error_type": "storage_quota",
                    "message": "本账号本月存储额度不足",
                    "reset_time": account.storage_quota_until,
                }
            else:
                last_result = await save_operation(current_svc)

            if not isinstance(last_result, dict):
                return last_result, current_svc
            if last_result.get("status") == "pending" and last_result.get("reason") == "restricted":
                restricted_result = last_result
            elif last_result.get("error_type") == "storage_quota":
                reset_time = last_result.get("reset_time") or 0
                if acct_mgr and account_id is not None and reset_time:
                    await acct_mgr.mark_storage_quota_limited(account_id, float(reset_time))
            else:
                return last_result, current_svc

            if not acct_mgr:
                break
            current_svc = acct_mgr.get_service_for_retry(attempted_account_ids)
            if current_svc and current_svc.account:
                logger.info(f"🔄 转存切换账号: [{account_id}] → [{current_svc.account.id}]")
                asyncio.create_task(acct_mgr.update_last_used(current_svc.account.id))

        if restricted_result:
            return restricted_result, svc
        if isinstance(last_result, dict) and last_result.get("error_type") == "storage_quota":
            last_result["message"] = "所有可用账号的本月存储额度不足，暂无法转存"
        return last_result, current_svc or svc

    async def _queue_retry_link(self, message, share_url, metadata, reason):
        """账号受限或上游繁忙时，按链接复用已有轮询任务。"""
        from app.core.database import async_session
        from app.models.schema import PendingLink
        from sqlalchemy import select

        async with self._pending_queue_lock, async_session() as session:
            existing = await session.scalar(select(PendingLink).where(
                PendingLink.share_url == share_url, PendingLink.status.in_(("restricted", "upstream_busy"))
            ))
            task = existing or PendingLink(share_url=share_url, metadata_json=metadata, status=reason)
            if not existing:
                session.add(task)
                await session.commit()
            pending = {"status": "pending", "reason": task.status, "share_url": share_url,
                       "metadata": task.metadata_json, "db_id": task.id}
        self._start_pending_poll(pending, message)
        return pending

    def init_bot(self, token: str):
        """Synchronous initialization for startup or immediate use. 
        Note: For clean restarts, use restart_polling instead."""
        try:
            # Configure proxy if set
            session = None
            if settings.PROXY_ENABLED and settings.PROXY_HOST and settings.PROXY_PORT:
                proxy_type = settings.PROXY_TYPE.lower()
                auth = f"{settings.PROXY_USER}:{settings.PROXY_PASS}@" if settings.PROXY_USER and settings.PROXY_PASS else ""
                proxy_url = f"{proxy_type}://{auth}{settings.PROXY_HOST}:{settings.PROXY_PORT}"
                session = AiohttpSession(proxy=proxy_url)
                logger.info(f"Telegram Bot using {settings.PROXY_TYPE} proxy: {settings.PROXY_HOST}:{settings.PROXY_PORT}")
            else:
                # Use default session
                session = AiohttpSession()

            # Add retry middleware to session with improved backoff
            async def retry_middleware(make_request, bot, method):
                max_retries = 5  # 增加到 5 次
                base_delay = 2.0
                for attempt in range(max_retries):
                    try:
                        return await make_request(bot, method)
                    except (TelegramNetworkError, asyncio.TimeoutError) as e:
                        if attempt == max_retries - 1:
                            raise
                        # 指数退避：2, 4, 8, 16 秒
                        wait_time = base_delay * (2 ** attempt)
                        logger.warning(f"Bot network error: {e}. Retrying ({attempt + 1}/{max_retries}) in {wait_time:.1f}s...")
                        await asyncio.sleep(wait_time)
                    except TelegramRetryAfter as e:
                        logger.warning(f"Flood control exceeded. Waiting for {e.retry_after} seconds before retrying...")
                        await asyncio.sleep(e.retry_after)
                        continue
                    except Exception as e:
                        # 非网络错误直接抛出，不重试
                        logger.error(f"Bot API non-network error: {e}")
                        raise
            
            session.middleware(retry_middleware)
                
            self.bot = Bot(token=token, session=session)
            self.dp = Dispatcher()
            self._register_handlers()
            logger.info("Telegram Bot initialized successfully")
            
            # Verify connection asynchronously and track the task
            v_task = asyncio.create_task(self.verify_connection())
            self._verify_tasks.append(v_task)
            # Cleanup finished verify tasks
            v_task.add_done_callback(lambda t: self._verify_tasks.remove(t) if t in self._verify_tasks else None)
        except Exception as e:
            import traceback
            logger.error(f"Failed to initialize Telegram Bot: {e}")
            logger.error(traceback.format_exc())
            self.bot = None
            self.is_connected = False

    async def _cleanup_bot(self, bot_instance=None):
        """Thoroughly clean up specified or current bot instance and its session"""
        target_bot = bot_instance or self.bot
        prefix = f"[Cleanup-Internal]" if bot_instance else f"[Cleanup-Main-ID:{self._current_polling_id}]"
        
        if target_bot:
            try:
                # Log with safe ID access (bot.id is an int)
                bot_id_str = str(getattr(target_bot, 'id', 'unknown'))
                logger.debug(f"{prefix} 🧹 正在清理 Bot 实例 (ID: {bot_id_str[:5]}...)")
                
                # 0. Cancel all pending verify tasks
                num_v = len(self._verify_tasks)
                for vt in self._verify_tasks[:]:
                    if not vt.done():
                        vt.cancel()
                self._verify_tasks.clear()
                if num_v > 0:
                    logger.debug(f"{prefix} 已取消 {num_v} 个验证任务")
                
                # 1. Webhook Cleanup (best effort, may fail if proxy is broken)
                try:
                    logger.debug(f"{prefix} 正在尝试删除 Webhook...")
                    await asyncio.wait_for(target_bot.delete_webhook(drop_pending_updates=True), timeout=3.0)
                    logger.debug(f"{prefix} ✅ Webhook 已删除")
                except asyncio.TimeoutError:
                    logger.debug(f"{prefix} Webhook 删除超时 (代理可能已失效)，跳过")
                except Exception as ex:
                    logger.debug(f"{prefix} Webhook 删除失败 (非致命): {ex}")

                # 2. 直接关闭 HTTP 会话 (强制断开所有 TCP 连接)
                if hasattr(target_bot, 'session') and target_bot.session:
                    try:
                        logger.debug(f"{prefix} 正在强制关闭 HTTP 会话...")
                        await target_bot.session.close()
                        logger.debug(f"{prefix} ✅ HTTP 会话已关闭，所有 TCP 连接已断开")
                    except Exception as ex:
                        logger.debug(f"{prefix} HTTP 会话关闭出错: {ex}")
            except Exception as e:
                logger.error(f"{prefix} ❌ 清理过程中发生严重错误: {e}")
            finally:
                if not bot_instance:
                    self.bot = None
                    self.dp = None
                    self.is_connected = False
                    self._commands_registered = False
                    logger.debug(f"{prefix} 状态变量已重置为 None")

    def _get_allowed_chats(self):
        if not settings.TG_ALLOW_CHATS:
            return []
        return [c.strip() for c in settings.TG_ALLOW_CHATS.split(",") if c.strip()]

    def _register_handlers(self):
        self.dp.message(Command("start"))(self.handle_start)
        self.dp.message(Command("help"))(self.handle_help)
        self.dp.message(Command("id"))(self.handle_id)
        self.dp.message(Command("share"))(self.handle_message)
        self.dp.message(Command("save"))(self.handle_message)
        self.dp.message()(self.handle_message)

    async def _ensure_bot_commands(self):
        """向 Telegram 注册机器人命令，使客户端显示左侧 Menu 菜单。"""
        if not self.bot or self._commands_registered:
            return
        commands = [
            BotCommand(command="start", description="显示欢迎信息"),
            BotCommand(command="help", description="查看使用说明"),
            BotCommand(command="share", description="转存并生成长期分享链接"),
            BotCommand(command="save", description="仅转存到网盘（不分享）"),
            BotCommand(command="id", description="获取当前聊天 ID"),
        ]
        try:
            await self.bot.set_my_commands(commands)
            self._commands_registered = True
            logger.info("✅ Telegram 机器人命令菜单已注册")
        except Exception as e:
            logger.warning(f"⚠️ 注册 Telegram 命令菜单失败: {e}")

    async def handle_start(self, message: types.Message):
        allowed = self._get_allowed_chats()
        if allowed and str(message.chat.id) not in allowed:
            logger.warning(f"Unauthorized chat access attempt for /start: {message.chat.id}")
            return
        help_text = (
            "👋 欢迎使用 P115-Share 机器人！\n\n"
            "直接发送 115 分享链接（支持 115.com, 115cdn.com, anxia.com, telegra.ph），我将自动为你保存并创建长期分享。\n\n"
            "💡 可用命令：\n"
            "/start - 显示欢迎信息\n"
            "/help - 查看详细使用说明\n"
            "/share - 转存并生成长期分享（可跟链接）\n"
            "/save - 仅转存到网盘（可跟链接）\n"
            "/id - 获取当前聊天的 ID (用于设置白名单)"
        )
        await message.answer(help_text)

    async def handle_help(self, message: types.Message):
        allowed = self._get_allowed_chats()
        if allowed and str(message.chat.id) not in allowed:
            logger.warning(f"Unauthorized chat access attempt for /help: {message.chat.id}")
            return
        await self.handle_start(message)

    async def handle_id(self, message: types.Message):
        allowed = self._get_allowed_chats()
        if allowed and str(message.chat.id) not in allowed:
            logger.warning(f"Unauthorized chat access attempt for /id: {message.chat.id}")
            return
        await message.answer(f"当前聊天 ID: `{message.chat.id}`", parse_mode="Markdown")

    async def _fetch_telegraph_links(self, url: str) -> tuple[list[str], list[str]]:
        """Fetch a Telegraph page and return its 115 and ed2k links."""

        def is_telegraph_url(candidate: str) -> bool:
            try:
                parsed = urlsplit(candidate)
                expected_port = 443 if parsed.scheme == "https" else 80
                return (
                    parsed.scheme in {"http", "https"}
                    and parsed.hostname == "telegra.ph"
                    and parsed.username is None
                    and parsed.password is None
                    and parsed.port in (None, expected_port)
                )
            except ValueError:
                return False

        if not is_telegraph_url(url):
            raise ValueError("仅支持 telegra.ph 域名")

        timeout = aiohttp.ClientTimeout(total=15)
        proxy_url = None
        connector = None
        if settings.PROXY_ENABLED and settings.PROXY_HOST and settings.PROXY_PORT:
            proxy_type = settings.PROXY_TYPE.lower()
            auth = (
                f"{settings.PROXY_USER}:{settings.PROXY_PASS}@"
                if settings.PROXY_USER and settings.PROXY_PASS
                else ""
            )
            proxy_url = (
                f"{proxy_type}://{auth}{settings.PROXY_HOST}:{settings.PROXY_PORT}"
            )
            if proxy_type == "socks5":
                connector = ProxyConnector.from_url(proxy_url)
            elif proxy_type != "http":
                raise ValueError(f"不支持的代理类型: {settings.PROXY_TYPE}")

        async with aiohttp.ClientSession(
            timeout=timeout, connector=connector
        ) as session:
            page_url = url
            for redirect_count in range(4):
                async with session.get(
                    page_url,
                    allow_redirects=False,
                    proxy=proxy_url if connector is None else None,
                ) as response:
                    if response.status in {301, 302, 303, 307, 308}:
                        location = response.headers.get("Location")
                        redirected_url = urljoin(page_url, location or "")
                        if not location or not is_telegraph_url(redirected_url):
                            raise ValueError("Telegraph 页面重定向到非 telegra.ph 域名")
                        if redirect_count == 3:
                            raise ValueError("Telegraph 页面重定向次数过多")
                        page_url = redirected_url
                        continue
                    if response.status != 200:
                        raise ValueError(f"Telegraph 页面返回 HTTP {response.status}")

                    content = await response.content.read(2 * 1024 * 1024 + 1)
                    if len(content) > 2 * 1024 * 1024:
                        raise ValueError("Telegraph 页面超过 2 MB，已停止解析")
                    html = content.decode(response.charset or "utf-8", errors="replace")
                    break
            else:
                raise ValueError("Telegraph 页面重定向次数过多")

        parser = _TelegraphPageParser()
        parser.feed(html)
        page_content = "\n".join(parser.text_parts + parser.hrefs)
        share_pattern = (
            r'https?://(?:115\.com|115cdn\.com|anxia\.com)/s/'
            r'[a-zA-Z0-9]+(?:[\?#][^ \s\n\r"\'<>]+)?'
        )
        ed2k_pattern = r'ed2k://\|file\|[^\s"\'<>]+'

        share_links = []
        for match in re.finditer(share_pattern, page_content, flags=re.IGNORECASE):
            link = match.group(0).rstrip(".,;:!?)]}")
            if link not in share_links:
                share_links.append(link)

        ed2k_links = []
        for match in re.finditer(ed2k_pattern, page_content, flags=re.IGNORECASE):
            link = match.group(0).rstrip(".,;:!?)]}")
            if link not in ed2k_links:
                ed2k_links.append(link)

        return share_links, ed2k_links

    async def handle_message(self, message: types.Message):
        # Whitelist check
        allowed = self._get_allowed_chats()
        if allowed and str(message.chat.id) not in allowed:
            logger.warning(f"Unauthorized chat access attempt: {message.chat.id}")
            return

        # Get message content - text from message or caption from photo message
        full_text = message.caption or message.text or ""
        photo = message.photo[-1] if message.photo else None  # Get highest resolution photo
        entities = message.caption_entities or message.entities or []
        
        # Debug logging
        logger.debug(f"📨 收到消息 - 文本长度: {len(full_text)}, 图片: {bool(photo)}, 实体数量: {len(entities)}")
        
        # Extract all URLs from entities (hyperlinks)
        entity_urls = []
        for entity in entities:
            if entity.type == "text_link" and hasattr(entity, 'url'):
                entity_urls.append(entity.url)
            elif entity.type == "url":
                start = entity.offset
                end = entity.offset + entity.length
                url = full_text[start:end]
                entity_urls.append(url)
        if message.reply_markup:
            for row in message.reply_markup.inline_keyboard:
                for button in row:
                    if button.url:
                        entity_urls.append(button.url)

        telegraph_pattern = r'https?://telegra\.ph/[^\s\n\r"\'<>]+'
        telegraph_urls = []
        for url in re.findall(telegraph_pattern, full_text, flags=re.IGNORECASE):
            url = url.rstrip(".,;:!?)]}")
            if url not in telegraph_urls:
                telegraph_urls.append(url)
        for url in entity_urls:
            if re.match(r'^https?://telegra\.ph/', url, flags=re.IGNORECASE) and url not in telegraph_urls:
                telegraph_urls.append(url)

        telegraph_share_urls = []
        ed2k_links = []
        for telegraph_url in telegraph_urls:
            try:
                page_share_urls, page_ed2k_links = await self._fetch_telegraph_links(telegraph_url)
                telegraph_share_urls.extend(page_share_urls)
                ed2k_links.extend(page_ed2k_links)
            except (
                aiohttp.ClientError,
                asyncio.TimeoutError,
                ValueError,
                ProxyConnectionError,
                ProxyError,
                ProxyTimeoutError,
                SocksError,
            ) as exc:
                logger.warning(f"解析 Telegraph 页面失败 {telegraph_url}: {exc}")
                await message.reply(f"⚠️ Telegraph 页面解析失败：{telegraph_url}\n原因：{exc}")

        telegraph_share_urls = list(dict.fromkeys(telegraph_share_urls))
        ed2k_links = list(dict.fromkeys(ed2k_links))
        if ed2k_links:
            failed_channels = await self.broadcast_text_to_channels("\n".join(ed2k_links))
            if failed_channels is None:
                await message.reply("⚠️ 未找到已启用的自动转发频道，ed2k 链接未推送。")
            elif failed_channels:
                await message.reply(
                    "⚠️ ed2k 链接推送失败，频道："
                    + ", ".join(failed_channels)
                )

        broadcast_text = full_text
        if telegraph_share_urls:
            broadcast_text += "\n\n" + "\n".join(telegraph_share_urls)
        
        # 115 Link Detection (Regex)
        link_pattern = r'https?://(?:115\.com|115cdn\.com|anxia\.com)/s/[a-zA-Z0-9]+(?:[\?#][^ \s\n\r"\'<>]+)?'
        
        # Extract links from text and entity URLs
        text_links = re.findall(link_pattern, broadcast_text)
        all_potential_links = text_links + telegraph_share_urls + [url for url in entity_urls if re.match(link_pattern, url)]
        
        # Deduplicate while preserving order
        share_urls = []
        seen = set()
        for url in all_potential_links:
            if url not in seen:
                share_urls.append(url)
                seen.add(url)
        
        if not share_urls:
            logger.debug(f"❌ 未检测到 115 链接 - 文本: '{full_text[:100]}...', 实体URLs: {entity_urls}")
            if ed2k_links:
                return
            if full_text.startswith("/share") or full_text.startswith("/save"):
                cmd = "/save" if full_text.startswith("/save") else "/share"
                tip = "仅转存到网盘" if cmd == "/save" else "转存并生成长期分享"
                await message.answer(
                    f"💡 用法：`{cmd}` + 115 分享链接\n"
                    f"作用：{tip}\n\n"
                    "也可直接发送链接（按默认模式处理）。\n"
                    "支持域名: 115.com, 115cdn.com, anxia.com, telegra.ph",
                    parse_mode="Markdown",
                )
            elif not full_text.startswith("/"):
                await message.answer("⚠️ 请发送有效的 115 分享链接。\n支持域名: 115.com, 115cdn.com, anxia.com, telegra.ph")
            return

        # ── 60s 内重复提交去重 ──────────────────────────────────────────
        now = time.monotonic()
        # 先清理已过期的记录
        expired = [u for u, ts in self._processing_urls.items() if now - ts > self._DEDUP_WINDOW]
        for u in expired:
            self._processing_urls.pop(u, None)

        dedup_skipped = []
        filtered_urls = []
        for url in share_urls:
            if url in self._processing_urls:
                elapsed = now - self._processing_urls[url]
                remaining = int(self._DEDUP_WINDOW - elapsed)
                logger.info(f"⏭️ 链接在 {self._DEDUP_WINDOW}s 内已提交处理，跳过重复请求 (还有 {remaining}s): {url}")
                dedup_skipped.append((url, remaining))
            else:
                filtered_urls.append(url)
                self._processing_urls[url] = now  # 标记为处理中

        if dedup_skipped:
            skip_msgs = "\n".join([f"• {u}\n  ⏱ 距上次提交不足 {self._DEDUP_WINDOW}s（还有 {r}s），已跳过" for u, r in dedup_skipped])
            await message.answer(f"⚠️ 以下链接在 {self._DEDUP_WINDOW}s 内已提交过，自动跳过重复处理：\n{skip_msgs}")

        if not filtered_urls:
            return  # 全部都是重复链接，直接返回

        share_urls = filtered_urls
        # ────────────────────────────────────────────────────────────────

        # Determine command mode
        command_mode = settings.TG_DEFAULT_COMMAND_MODE
        if full_text.startswith("/save"):
            command_mode = "save"
        elif full_text.startswith("/share"):
            command_mode = "share"

        total_links = len(share_urls)
        logger.info(f"🎯 发现 {total_links} 个 115 链接，开始批量处理 (模式: {command_mode})...")

        status_msg = await message.answer(f"⌛️ 正在处理 {total_links} 个链接，请稍候...")

        # Prepare metadata entities common logic
        ser_entities = []
        if entities:
            for e in entities:
                try:
                    ser_entities.append(e.model_dump())
                except AttributeError:
                    ser_entities.append(dict(e))

        share_accounts: dict[str, str] = {}

        async def process_single_link(share_url, index, segment_info=None):
            try:
                # Clean description for folder/link naming
                clean_description = full_text
                if clean_description.startswith("/save"):
                    clean_description = clean_description[5:].strip()
                elif clean_description.startswith("/share"):
                    clean_description = clean_description[6:].strip()

                metadata = {
                    "description": clean_description.strip(),
                    "full_text": segment_info["text"] if segment_info else full_text,
                    "photo_id": segment_info["photo_id"] if segment_info else (photo.file_id if photo else None),
                    "share_url": share_url,
                    "entities": segment_info["entities"] if segment_info else ser_entities,
                    "command_mode": command_mode
                }

                queued = self._pending_links.get(share_url)
                if queued is not None:
                    return queued, None

                svc, acct_mgr = _get_svc(command_mode)
                if svc is None:
                    if not acct_mgr or acct_mgr.is_pool_restricted:
                        return await self._queue_retry_link(message, share_url, metadata, "restricted"), None
                    accounts = acct_mgr.get_all_services()
                    if accounts and all(s.is_storage_quota_limited for s in accounts):
                        return {"error_type": "storage_quota", "message": "所有可用账号的本月存储额度不足，暂无法转存"}, None
                    return {"error_type": "unavailable", "message": "没有可用的 115 账号，请检查启用和登录状态"}, None

                svc.update_tg_activity()
                if acct_mgr:
                    asyncio.create_task(acct_mgr.update_last_used(svc.account.id))

                if command_mode == "share":
                    share_status = await svc.get_share_status(share_url)
                    if share_status and not share_status.get("is_pending") and share_status.get("is_prohibited"):
                        logger.warning(f"🚫 分享链接包含违规内容，停止处理: {share_url}")
                        await message.reply("🚫 分享链接包含违规内容，已停止处理")
                        return {"error_type": "violated", "message": "分享链接包含违规内容"}, None
                    if (
                        settings.TG_SKIP_LONG_TERM_SHARES
                        and share_status
                        and share_status.get("is_normal")
                        and share_status.get("is_long_term")
                    ):
                        logger.info(f"⏭️ 检测到长期有效分享链接，跳过转存并推送原链接: {share_url}")
                        await message.reply("✅ 此链接为长期分享，已跳过转存并推送原链接")
                        return True, share_url

                # 0. Check history first (Only for share mode)
                if command_mode == "share" and not (
                    share_status and share_status.get("is_pending")
                ):
                    history_share_link = await svc.get_history_link(share_url, metadata=metadata)

                    if history_share_link:
                        logger.info(f"✨ [{index}/{total_links}] 发现历史记录: {share_url}")
                        share_accounts[share_url] = metadata["share_account_name"]
                        display_url = resolve_display_share_url(share_url)
                        await message.reply(f"✅ 处理成功！\n👤 分享账号：{share_accounts[share_url]}\n长期分享链接：\n{history_share_link}")
                        await message.reply(f"🔔 链接保存成功！\n👤 分享账号：{share_accounts[share_url]}\n原链接: {display_url}\n新分享: {history_share_link}")
                        return True, history_share_link

                if svc.queue_size > 0 or svc.is_busy:
                    position = svc.queue_size + (1 if svc.is_busy else 0)
                    await message.reply(f"⏳ 系统繁忙，您的请求已加入队列（当前排在第 {position} 位），请稍候...")

                if command_mode == "save":
                    save_res, save_svc = await self._save_with_account_failover(
                        svc,
                        acct_mgr,
                        lambda candidate: candidate.save_share_link(
                            share_url,
                            metadata=metadata,
                            target_dir=settings.DIRECT_SAVE_DIR,
                            skip_large_package=True,
                        ),
                    )
                    if save_res:
                        if save_res.get("status") == "success":
                            acc_name = save_svc.account.name if save_svc.account else "默认账号"
                            names = save_res.get("names", [])
                            names_str = ", ".join(names[:3]) + ("..." if len(names) > 3 else "")
                            display_url = resolve_display_share_url(share_url, save_res)
                            await message.reply(
                                f"✅ 直接保存成功！\n"
                                f"原链接: {display_url}\n"
                                f"保存账号: {acc_name}\n"
                                f"保存路径: {settings.DIRECT_SAVE_DIR}\n"
                                f"包含项目: {names_str}"
                            )
                            return True, None
                        elif save_res.get("status") == "skipped":
                            await message.reply("⚠️ 此分享链接为大包，已跳过处理")
                            return "skipped", None
                        elif save_res.get("status") == "pending":
                            if save_res.get("reason") in ("restricted", "upstream_busy"):
                                return await self._queue_retry_link(message, share_url, metadata, save_res["reason"]), None
                            self._start_pending_poll(save_res, message)
                            return save_res, None
                        elif save_res.get("status") == "error":
                            error_type = save_res.get("error_type")
                            error_msg = save_res.get("message") or "未知错误"
                            logger.warning(f"⚠️ 处理链接失败 ({error_type}): {error_msg}")
                            await message.reply(f"❌ 直接保存失败: {error_msg}")
                            return save_res, None
                    return {"error_type": "unknown", "message": "处理过程中发生未知错误"}, None

                # Share mode
                save_res, svc = await self._save_with_account_failover(
                    svc,
                    acct_mgr,
                    lambda candidate: candidate.save_and_share(
                        share_url,
                        metadata=metadata,
                        skip_large_package=True,
                        db_id=None, # 初次入库时不带ID
                    ),
                )

                if save_res:
                    if save_res.get("status") == "success":
                        share_link = save_res.get("share_link")
                        if share_link:
                            await svc.save_history_link(share_url, share_link)
                            share_accounts[share_url] = share_account_name(svc)
                            
                            # 处理递归保存中间产生的链接
                            recursive_links = save_res.get("recursive_links", [])
                            if recursive_links:
                                links_text = "\n".join([f"分卷 {idx}: {link}" for idx, link in enumerate(recursive_links, 1)])
                                await message.reply(f"👤 分享账号：{share_accounts[share_url]}\n📦 递归保存中产生的中间链接：\n{links_text}")

                            # Send detailed success messages to sender
                            display_url = resolve_display_share_url(share_url, save_res)
                            await message.reply(f"✅ 处理成功！\n👤 分享账号：{share_accounts[share_url]}\n长期分享链接：\n{share_link}")
                            await message.reply(f"🔔 链接保存成功！\n👤 分享账号：{share_accounts[share_url]}\n原链接: {display_url}\n新分享: {share_link}")
                            return True, share_link
                    elif save_res.get("status") == "skipped":
                        msg_text = "⚠️ 此分享链接为大包，已跳过处理"
                        await message.reply(msg_text)
                        return "skipped", None
                    elif save_res.get("status") == "pending":
                        if save_res.get("reason") in ("restricted", "upstream_busy"):
                            return await self._queue_retry_link(message, share_url, metadata, save_res["reason"]), None
                        self._start_pending_poll(save_res, message)
                        return save_res, None
                    elif save_res.get("status") == "margin_limited":
                        display_url = resolve_display_share_url(share_url, save_res)
                        logger.info(f"⏳ 分享排队 (限速/405)，已加入排队: {display_url}")
                        await message.reply(
                            f"⏳ 分享服务繁忙或受限，文件已转存成功。\n"
                            f"系统将每 5 分钟自动补推分享链接（最多约 2.5 小时）。\n"
                            f"📋 当前排队: {svc.margin_queue_size} 个任务"
                        )
                        return save_res, None
                    elif save_res.get("status") == "error":
                        error_type = save_res.get("error_type")
                        error_msg = save_res.get("message") or "未知错误"
                        logger.warning(f"⚠️ 处理链接失败 ({error_type}): {error_msg}")
                        return save_res, None
                
                # Generic failure without specific error info
                return {"error_type": "unknown", "message": "处理过程中发生未知错误"}, None
            except Exception as e:
                logger.error(f"❌ 处理链接出错 {share_url}: {e}")
                return {"error_type": "exception", "message": str(e)}, None
            finally:
                # 处理完成后（无论成功/失败），将该 URL 从去重字典中移除
                # 这样下次发送同一链接时，会重新走完整的 get_history_link 路径
                self._processing_urls.pop(share_url, None)

        # Prepare segments for broadcasting
        # We find the positions of all share URLs in the original and expanded text (UTF-16)
        text_utf16_len = self._get_utf16_len(broadcast_text)
        link_positions = [] # [(start_u16, end_u16, url)]
        
        # Search for each URL's position to define segment boundaries
        for url in share_urls:
            start_char = broadcast_text.find(url)
            if start_char != -1:
                start_u16 = self._get_utf16_len(broadcast_text[:start_char])
                end_char = start_char + len(url)
                end_u16 = start_u16 + self._get_utf16_len(url)
                link_positions.append((start_u16, end_u16, url))
        
        # Sort by start position
        link_positions.sort()
        
        # Smart segmentation: Find appropriate boundaries that work for both scenarios:
        # - Title before link: "title\nlink\n\ntitle2\nlink2"
        # - Title after link: "link\ntitle\n\nlink2\ntitle2"
        # Strategy: Segment from last boundary to current link, then extend to a natural break point.
        
        last_boundary = 0
        segments = [] # List of (segmented_text, segmented_entities, target_url)
        for idx, pos in enumerate(link_positions):
            start_u16, end_u16, url = pos
            
            # Default: end at current link's end (works for title-before-link)
            seg_end = end_u16
            
            # For non-last links, try to find a better boundary
            if idx < len(link_positions) - 1:
                next_start_u16 = link_positions[idx + 1][0]
                # Get text between current link end and next link start
                between_start_char = len(broadcast_text.encode('utf-16-le')[:end_u16*2].decode('utf-16-le', errors='ignore'))
                between_end_char = len(broadcast_text.encode('utf-16-le')[:next_start_u16*2].decode('utf-16-le', errors='ignore'))
                between_text = broadcast_text[between_start_char:between_end_char]
                
                # Look for double newline as a natural separator
                double_newline_pos = between_text.find('\n\n')
                if double_newline_pos != -1:
                    # Found a paragraph break, split there
                    split_char = between_start_char + double_newline_pos + 2  # +2 to include the \n\n
                    seg_end = self._get_utf16_len(broadcast_text[:split_char])
                else:
                    # No clear separator; use a heuristic
                    # If there's significant content after the link, include some of it
                    if len(between_text.strip()) > 10:
                        # Likely title-after-link scenario, extend to next link start
                        seg_end = next_start_u16
                    # Otherwise keep seg_end = end_u16 (title-before-link)
            else:
                # Last link: extend to end of text
                seg_end = text_utf16_len
            
            slice_text, slice_entities = self._slice_message(broadcast_text, ser_entities, last_boundary, seg_end)
            segments.append({
                "text": slice_text,
                "entities": slice_entities,
                "url": url,
                "photo_id": photo.file_id if photo else None
            })
            last_boundary = seg_end

        # Process links sequentially
        success_count = 0
        pending_count = 0
        failed_count = 0
        skip_count = 0
        failed_details = []  # Store failed link details: [(url, error_msg)]
        
        last_res = None
        for i, url in enumerate(share_urls, 1):
            if total_links > 1:
                await status_msg.edit_text(f"⏳ 正在处理第 {i}/{total_links} 个链接...")
            
            # Find the segment for this specific URL
            target_segment = next((s for s in segments if s["url"] == url), None)
            
            res, share_link = await process_single_link(url, i, target_segment)
            last_res = res

            if res is True:
                success_count += 1
                # Broadcast this segment IMMEDIATELY only if share_link is generated
                if share_link:
                    if target_segment:
                        await self.broadcast_to_channels(
                            {url: share_link},
                            {
                                "share_account_name": share_accounts.get(url, "未使用（原链接直发）"),
                                "full_text": target_segment["text"],
                                "entities": target_segment["entities"],
                                "photo_id": target_segment["photo_id"]
                            }
                        )
                    else:
                        # URL not found in visible text (e.g. text_link entity),
                        # broadcast with the full original message metadata
                        await self.broadcast_to_channels(
                            {url: share_link},
                            {
                                "share_account_name": share_accounts.get(url, "未使用（原链接直发）"),
                                "full_text": broadcast_text,
                                "entities": ser_entities,
                                "photo_id": photo.file_id if photo else None
                            }
                        )
            elif isinstance(res, dict) and res.get("status") in ("pending", "margin_limited"):
                pending_count += 1
            elif res == "skipped":
                skip_count += 1
            else:
                failed_count += 1
                # Record failure details
                error_msg = "未知错误"
                if isinstance(res, dict):
                    err_type = res.get("error_type")
                    if err_type == "expired":
                        error_msg = "链接已过期"
                    elif err_type == "violated":
                        error_msg = "包含违规内容"
                    elif err_type == "auth_required":
                        error_msg = "账号登录已失效，请重新登录"
                    elif res.get("message"):
                        error_msg = res.get("message")
                failed_details.append((url, error_msg))
        
        if total_links == 1:
            if success_count == 1:
                # For single successful link, delete the processing status message to reduce clutter
                try:
                    await status_msg.delete()
                except Exception:
                    pass
            elif isinstance(last_res, dict) and last_res.get("status") == "pending":
                # For single pending link, use a more friendly message based on reason
                reason = last_res.get("reason", "auditing")
                if reason == "restricted":
                    await status_msg.edit_text("⏳ 暂无可用的 115 账号，链接已排队；账号恢复后将按每 10 分钟一条依次处理。")
                elif reason == "upstream_busy":
                    await status_msg.edit_text("⏳ 115 服务暂时繁忙，链接已排队，5 分钟后自动重试。")
                elif reason == "snapshotting":
                    await status_msg.edit_text("🔍 分享链接正在生成快照，系统将自动重试处理")
                else:
                    await status_msg.edit_text("🔍 分享链接正在审核中，将在审核通过后，进行保存分享处理")
            elif skip_count == 1 or pending_count == 1:
                # 跳过和等待补分享均已单独回复，不能再报一次失败。
                try:
                    await status_msg.delete()
                except Exception:
                    pass
            else:
                # For single failed link
                error_text = "❌ 处理完成，但链接处理失败。"
                if isinstance(last_res, dict):
                    err_type = last_res.get("error_type")
                    if err_type == "expired":
                        error_text = "⚠️ 分享链接已过期"
                    elif err_type == "violated":
                        error_text = f"🚫 {last_res.get('message') or '分享链接包含违规内容'}"
                    elif err_type == "auth_required":
                        error_text = "🔐 账号登录已失效，请先在账号管理里重新登录后再试"
                    elif last_res.get("message"):
                        error_text = f"❌ {last_res.get('message')}"
                
                if error_text.startswith("❌ 处理完成"):
                    await status_msg.edit_text(f"{error_text}\n\n成功: 0\n❌ 失败: 1")
                else:
                    await status_msg.edit_text(error_text)
        else:
            # Final notification for batch
            result_text = f"✅ 批量处理完成！\n\n成功: {success_count}\n"
            if pending_count:
                result_text += f"⏳ 排队等待处理: {pending_count}\n"
            if skip_count:
                result_text += f"⏭️ 已跳过 (大包限制): {skip_count}\n"
            if failed_count:
                result_text += f"❌ 失败: {failed_count}\n"
                # Add detailed failure information
                if failed_details:
                    result_text += "\n📋 失败详情：\n"
                    for idx, (failed_url, error_msg) in enumerate(failed_details, 1):
                        # Shorten URL to make it more readable
                        short_url = failed_url if len(failed_url) <= 50 else failed_url[:47] + "..."
                        result_text += f"{idx}. {error_msg}\n   {short_url}\n"
            
            await status_msg.edit_text(result_text)

        # Broadcast removed from here because it's done segment-wise in the loop

        # Notify admin if configured
        if settings.TG_USER_ID and str(message.chat.id) != str(settings.TG_USER_ID):
            try:
                admin_msg = f"📢 用户 {message.chat.id} 提交了 {total_links} 个链接\n\n"
                admin_msg += f"成功: {success_count}\n"
                if share_accounts:
                    admin_msg += "👤 分享账号：" + "、".join(dict.fromkeys(share_accounts.values())) + "\n"
                if pending_count:
                    admin_msg += f"⏳ 排队等待处理: {pending_count}\n"
                if failed_count:
                    admin_msg += f"❌ 失败: {failed_count}\n"
                    if failed_details:
                        admin_msg += "\n失败详情：\n"
                        for idx, (failed_url, error_msg) in enumerate(failed_details[:3], 1):  # Show max 3 to admin
                            short_url = failed_url if len(failed_url) <= 40 else failed_url[:37] + "..."
                            admin_msg += f"{idx}. {error_msg}: {short_url}\n"
                        if len(failed_details) > 3:
                            admin_msg += f"... 还有 {len(failed_details) - 3} 个失败链接"
                
                await self.send_admin_msg(admin_msg)
            except Exception as e:
                logger.error(f"Failed to notify admin: {e}")

    async def send_admin_msg(self, text: str):
        """Send a message to the admin user"""
        if not self.bot or not settings.TG_USER_ID:
            return
        try:
            await self.bot.send_message(settings.TG_USER_ID, text)
        except Exception as e:
            logger.error(f"Failed to send admin message: {e}")


    async def poll_pending_link(self, message: types.Message, pending_info: dict, silent: bool = False):
        """等待链接可用；账号封控积压队列统一按十分钟间隔恢复。"""
        pending_info = {**pending_info, "metadata": dict(pending_info.get("metadata") or {})}
        share_url = pending_info["share_url"]
        reason = pending_info.get("reason", "auditing")
        command_mode = pending_info["metadata"].get("command_mode", "share")
        scheduled_review = pending_info["metadata"].get("scheduled_share_review")
        if reason == "restricted" and not scheduled_review:
            pending_info["metadata"]["restricted_backlog"] = True
            if not silent:
                try:
                    await message.reply(
                        f"⚠️ 暂无可用的 115 账号，该链接已排队；账号恢复后将按每 10 分钟一条依次处理。\n链接: {share_url}"
                    )
                except TelegramAPIError as exc:
                    logger.warning(f"排队通知发送失败，继续保留处理任务: {exc}")

        scheduled_svc = None
        if scheduled_review:
            from app.services.account_manager import account_manager
            scheduled_svc = await account_manager.get_service_by_id(scheduled_review["account_id"])
            if not scheduled_svc:
                await self._complete_scheduled_share_review(
                    None, pending_info, error=f"找不到网盘账号 {scheduled_review['account_id']}",
                )
                return

        timeout_seconds = max(300, settings.TG_POLL_TIMEOUT_HOURS * 3600)
        polling_wait = 0
        attempt = 0
        # 封控等待和统一限速等待不消耗审核重试预算，避免积压链接还未轮到就被删除。
        while (reason == "restricted" and not scheduled_review) or polling_wait < timeout_seconds:
            if reason != "restricted" or scheduled_review:
                if reason == "auditing":
                    interval = (60, 120)[attempt] if attempt < 2 else 300
                else:
                    interval = 1800 if reason == "snapshotting" else 300
                await asyncio.sleep(interval)
                polling_wait += interval
            attempt += 1

            recovery_backlog = bool(pending_info["metadata"].get("restricted_backlog")) and not scheduled_review
            async with self._pending_service(command_mode, recovery_backlog, scheduled_svc) as (svc, acct_mgr):
                if svc is None:
                    next_reason = "restricted"
                else:
                    next_reason = await self._process_pending_link(
                        message, pending_info, svc, acct_mgr, silent=silent,
                    )
            if next_reason is None:
                return
            if next_reason != reason:
                attempt = 0
                await self._update_pending_state(pending_info, next_reason)
                reason = next_reason

        logger.warning(f"⏰ 链接审核轮询超时 ({settings.TG_POLL_TIMEOUT_HOURS}小时): {share_url}")
        if scheduled_review:
            await self._complete_scheduled_share_review(
                scheduled_svc,
                pending_info,
                error=f"审核轮询超时（{settings.TG_POLL_TIMEOUT_HOURS}小时）",
            )
            return
        if reason == "upstream_busy":
            await message.reply(f"⏰ 115 服务繁忙，自动重试已超时，请稍后重新提交：{share_url}")
        else:
            await message.reply(f"⏰ 链接审核轮询超时 (已持续 {settings.TG_POLL_TIMEOUT_HOURS} 小时)，请稍后手动检查: {share_url}")
        await self._delete_pending_task(pending_info.get("db_id"))

    async def _process_pending_link(self, message, pending_info, svc, acct_mgr, *, silent):
        """处理一次状态检查，返回下次等待原因；返回 None 表示任务结束。"""
        share_url = pending_info["share_url"]
        metadata = pending_info.get("metadata") or {}
        reason = pending_info.get("reason", "auditing")
        command_mode = metadata.get("command_mode", "share")
        scheduled_review = metadata.get("scheduled_share_review")
        logger.info(f"🔄 检查排队链接状态 (原因: {reason}): {share_url}")
        status_info = await svc.get_share_status(share_url)

        if status_info is None:
            logger.warning(f"⚠️ 无法获取检查状态，将在下次重试: {share_url}")
            return reason

        if status_info["is_expired"]:
            logger.warning(f"⏰ 轮询检测到链接已过期: {share_url}")
            if scheduled_review:
                await self._complete_scheduled_share_review(
                    svc,
                    pending_info,
                    error="分享链接在审核期间已过期",
                )
                return
            await message.reply(f"⏰ 链接已失效：在审核期间该分享已过期。\n链接: {share_url}")
            await self._delete_pending_task(pending_info.get("db_id"))
            return

        if status_info.get("is_prohibited"):
            logger.warning(f"🚫 轮询检测到链接包含违规内容，停止处理: {share_url}")
            if scheduled_review:
                await self._complete_scheduled_share_review(
                    svc,
                    pending_info,
                    error="分享链接包含违规内容",
                )
            else:
                if not silent:
                    await message.reply(f"🚫 链接包含违规内容，已停止处理: {share_url}")
                await self._delete_pending_task(pending_info.get("db_id"))
            return

        if not status_info["is_pending"]:  # Not pending anymore (Audit passed and Snapshot ready)
            if scheduled_review:
                await self._complete_scheduled_share_review(svc, pending_info)
                return

            logger.info(f"🎉 链接可以开始处理 (status: {status_info['share_state']}): {share_url}")

            if (
                command_mode == "share"
                and settings.TG_SKIP_LONG_TERM_SHARES
                and status_info.get("is_normal")
                and status_info.get("is_long_term")
            ):
                logger.info(f"⏭️ 审核通过的链接为长期有效，跳过转存并推送原链接: {share_url}")
                metadata = {**metadata, "share_account_name": "未使用（原链接直发）"}
                await self.broadcast_to_channels({share_url: share_url}, metadata)
                success_text = f"✅ 审核通过！此链接为长期分享，已跳过转存并推送原链接：\n{share_url}"
                is_admin_chat = settings.TG_USER_ID and str(message.chat.id) == str(settings.TG_USER_ID)
                if not silent:
                    await message.reply(success_text)
                elif not is_admin_chat:
                    try:
                        await self.send_admin_msg(f"🔔 [后台任务] {success_text}")
                    except Exception:
                        logger.exception("长期分享审核完成后的管理员通知失败")
                await self._delete_pending_task(pending_info.get("db_id"))
                return

            if acct_mgr and svc.account:
                asyncio.create_task(acct_mgr.update_last_used(svc.account.id))

            if command_mode == "save":
                save_res, save_svc = await self._save_with_account_failover(
                    svc,
                    acct_mgr,
                    lambda candidate: candidate.save_share_link(
                        share_url,
                        metadata=metadata,
                        target_dir=settings.DIRECT_SAVE_DIR,
                        db_id=pending_info.get("db_id"),
                    ),
                )
                if save_res and save_res.get("status") == "success":
                    display_url = resolve_display_share_url(share_url, save_res)
                    logger.info(f"✅ 审核通过后直接保存成功: {display_url}")
                    acc_name = save_svc.account.name if save_svc.account else "默认账号"
                    names = save_res.get("names", [])
                    names_str = ", ".join(names[:3]) + ("..." if len(names) > 3 else "")
                    success_text = f"✅ 直接保存成功！\n原链接: {display_url}\n保存账号: {acc_name}\n保存路径: {settings.DIRECT_SAVE_DIR}\n包含项目: {names_str}"
                    if not silent:
                        await message.reply(success_text)

                    # Notify admin if not silent and not admin chat
                    is_admin_chat = settings.TG_USER_ID and str(message.chat.id) == str(settings.TG_USER_ID)
                    if not is_admin_chat:
                        try:
                            await self.send_admin_msg(f"🔔 [后台处理] {success_text}")
                        except Exception:
                            pass

                    await self._delete_pending_task(pending_info.get("db_id"))
                    return
                elif save_res and save_res.get("status") == "pending":
                    new_reason = save_res.get("reason", reason)
                    display_url = resolve_display_share_url(share_url, save_res)
                    logger.warning(f"⚠️ 尝试直接保存时再次返回排队状态(原因: {new_reason})，维持轮询: {display_url}")
                    return new_reason
                else:
                    display_url = resolve_display_share_url(share_url, save_res if isinstance(save_res, dict) else None)
                    logger.error(f"❌ 审核通过后直接保存仍然失败: {display_url}")
                    error_msg = "自动直接保存失败，请手动尝试"
                    if isinstance(save_res, dict) and save_res.get("message"):
                        error_msg = save_res.get("message")
                    if not silent:
                        await message.reply(f"❌ 直接保存失败: {error_msg}")
                    await self._delete_pending_task(pending_info.get("db_id"))
                    return

            # Share mode (original flow)
            save_res, svc = await self._save_with_account_failover(
                svc,
                acct_mgr,
                lambda candidate: candidate.save_and_share(
                    share_url,
                    metadata=metadata,
                    db_id=pending_info.get("db_id"),
                ),
            )

            if save_res and save_res.get("status") == "success":
                display_url = resolve_display_share_url(share_url, save_res)
                logger.info(f"✅ 审核通过后转存成功: {display_url}")
                share_link = save_res.get("share_link")

                if share_link:
                    await svc.save_history_link(share_url, share_link)
                    metadata = {**metadata, "share_account_name": share_account_name(svc)}
                    await self.broadcast_to_channels({share_url: share_link}, metadata)

                    # Use the title if available or a generic success msg
                    success_text = f"✅ 处理完成！\n👤 分享账号：{share_account_name(svc)}\n原链接: {display_url}\n新分享: {share_link}"

                    is_admin_chat = settings.TG_USER_ID and str(message.chat.id) == str(settings.TG_USER_ID)
                    if not silent:
                        await message.reply(success_text)
                    if not is_admin_chat:
                        await self.send_admin_msg(f"🔔 [后台处理] {success_text}")
                await self._delete_pending_task(pending_info.get("db_id"))
                return
            elif save_res and save_res.get("status") == "pending":
                new_reason = save_res.get("reason", reason)
                display_url = resolve_display_share_url(share_url, save_res)
                logger.warning(f"⚠️ 尝试转存时再次返回排队状态(原因: {new_reason})，维持轮询: {display_url}")
                return new_reason
            elif save_res and save_res.get("status") == "margin_limited":
                display_url = resolve_display_share_url(share_url, save_res)
                logger.info(f"⏳ 审核通过后分享排队 (限速/405): {display_url}")
                if not silent:
                    retry_notice = (
                        "分享服务繁忙或受限，已进入补分享队列，按至少每 10 分钟一条依次处理。"
                        if metadata.get("restricted_backlog") else
                        "分享服务繁忙或受限，系统将每 5 分钟自动补推分享链接（最多约 2.5 小时）。"
                    )
                    await message.reply(
                        f"⏳ 链接审核已通过，文件已转存成功。\n"
                        f"{retry_notice}\n"
                        f"原链接: {share_url}\n"
                        f"📋 当前排队: {svc.margin_queue_size} 个任务"
                    )
                await self._delete_pending_task(pending_info.get("db_id"))
                return
            else:
                display_url = resolve_display_share_url(share_url, save_res if isinstance(save_res, dict) else None)
                logger.error(f"❌ 审核通过后转存仍然失败: {display_url}")
                error_msg = "自动转存失败，请手动尝试"
                if isinstance(save_res, dict):
                    if save_res.get("error_type") == "violated":
                        error_msg = save_res.get("message") or "链接包含违规内容，无法转存分享"
                    elif save_res.get("message"):
                        error_msg = save_res.get("message")

                if not silent:
                    await message.reply(f"❌ 链接审核已通过，但{error_msg}: {share_url}")
                await self._delete_pending_task(pending_info.get("db_id"))
                return

        return "snapshotting" if status_info.get("is_snapshotting") else "auditing"

    def _slice_message(self, text: str, entities: list, start_u16: int, end_u16: int) -> tuple[str, list]:
        """Slice message and entities to a specific UTF-16 range"""
        # Encode to UTF-16-LE to work with offsets
        u16_text = text.encode('utf-16-le')
        # Each code unit is 2 bytes
        slice_u16 = u16_text[start_u16*2:end_u16*2]
        new_text = slice_u16.decode('utf-16-le')
        
        new_entities = []
        if entities:
            for e in entities:
                is_dict = isinstance(e, dict)
                offset = e.get("offset") if is_dict else e.offset
                length = e.get("length") if is_dict else e.length
                
                # Check if entity is within the slice
                if offset >= start_u16 and (offset + length) <= end_u16:
                    # Fully contained
                    new_offset = offset - start_u16
                    if is_dict:
                        e_copy = e.copy()
                        e_copy["offset"] = new_offset
                        new_entities.append(e_copy)
                    else:
                        e_copy = e.model_dump() if hasattr(e, "model_dump") else dict(e)
                        e_copy["offset"] = new_offset
                        new_entities.append(e_copy)
                elif offset < end_u16 and (offset + length) > start_u16:
                    # Partially contained - slice it
                    o_start = max(offset, start_u16)
                    o_end = min(offset + length, end_u16)
                    new_offset = o_start - start_u16
                    new_length = o_end - o_start
                    if is_dict:
                        e_copy = e.copy()
                        e_copy["offset"] = new_offset
                        e_copy["length"] = new_length
                        new_entities.append(e_copy)
                    else:
                        e_copy = e.model_dump() if hasattr(e, "model_dump") else dict(e)
                        e_copy["offset"] = new_offset
                        e_copy["length"] = new_length
                        new_entities.append(e_copy)
                        
        return new_text, new_entities

    def _get_utf16_len(self, text: str) -> int:
        """Calculate length in UTF-16 code units"""
        return len(text.encode('utf-16-le')) // 2

    def _expand_broadcast_link_map(self, share_links_map: dict, metadata: dict) -> dict:
        """扩展替换映射，避免 RT 密文原文对不上解密后的 share_url 导致频道仍推未解密链接。"""
        from app.services.mh_decrypt import (
            is_rt_encrypted_url,
            get_cached_plaintext_url,
            extract_share_code,
        )

        expanded = dict(share_links_map or {})
        if not expanded:
            return expanded

        meta = metadata or {}
        full_text = meta.get("full_text") or ""
        meta_share_url = meta.get("share_url") or ""

        def _plain(u: str) -> str:
            if not u:
                return ""
            cached = get_cached_plaintext_url(u)
            return cached or u

        def _code(u: str) -> str:
            return (extract_share_code(u) or "").lower()

        # 单条推送时，metadata.share_url 通常是用户原文里的链接（可能是 RT）
        if meta_share_url and len(expanded) == 1:
            only_new = next(iter(expanded.values()))
            expanded[meta_share_url] = only_new

        for old_url, new_link in list(expanded.items()):
            plain_old = _plain(old_url)
            if plain_old and plain_old not in expanded:
                expanded[plain_old] = new_link
            if is_rt_encrypted_url(old_url) and plain_old:
                expanded[plain_old] = new_link

        # 扫描正文中的 RT 链接：若已解密且与 map 中明文同源，则一并替换
        for m in re.finditer(
            r"https?://(?:115\.com|115cdn\.com|anxia\.com)/s/[A-Za-z0-9]+(?:\?[^\s\"'<>]*)?",
            full_text,
            flags=re.IGNORECASE,
        ):
            cand = m.group(0)
            if not is_rt_encrypted_url(cand):
                continue
            plain_cand = _plain(cand)
            if not plain_cand or plain_cand == cand:
                continue
            cand_code = _code(plain_cand)
            for old_url, new_link in list(expanded.items()):
                plain_old = _plain(old_url)
                if plain_cand == plain_old or (cand_code and cand_code == _code(plain_old)):
                    expanded[cand] = new_link
                    break

        return expanded

    def _strip_bot_command_prefix(self, text: str, entities: list) -> tuple[str, list]:
        """去掉开头的 /share、/save（可带 @bot），供频道推送使用。"""
        if not text:
            return text, entities or []
        match = re.match(r"^/(?:share|save)(?:@[A-Za-z0-9_]+)?(?:\s+|$)", text, flags=re.IGNORECASE)
        if not match:
            return text, entities or []
        start_u16 = self._get_utf16_len(match.group(0))
        end_u16 = self._get_utf16_len(text)
        if start_u16 >= end_u16:
            return "", []
        return self._slice_message(text, entities or [], start_u16, end_u16)

    async def _post_to_single_channel_batch(
        self,
        channel_config: dict,
        share_links_map: dict,
        metadata: dict,
        *,
        raise_on_error: bool = False,
    ):
        """Post to a single channel with multiple link replacements"""
        channel_id = channel_config.get("id")
        is_concise = channel_config.get("concise", False)
        remove_image = channel_config.get("remove_image", False)
        flatten_link = channel_config.get("flatten_link", False)
        
        if not channel_id:
            return
            
        full_text = metadata.get("full_text", "")
        photo_id = metadata.get("photo_id")
        account_name = metadata.get("share_account_name")
        footer = f"\n\n👤 分享账号：{account_name}" if account_name else ""

        # Handle remove_image setting: if enabled and not in concise mode, 
        # force sending as text-only message by stripping the photo_id.
        if remove_image and not is_concise:
            photo_id = None
        entities_raw = metadata.get("entities", [])

        # 频道推送去掉机器人命令前缀，避免出现 "/share https://..."
        full_text, entities_raw = self._strip_bot_command_prefix(full_text, entities_raw)
        if not is_concise:
            share_links_map = self._expand_broadcast_link_map(share_links_map, metadata)
        
        from aiogram.types import MessageEntity
        entities = []
        for e in entities_raw:
            if isinstance(e, dict):
                try: entities.append(MessageEntity(**e))
                except Exception: pass
            else:
                entities.append(e)

        try:
            if metadata.get("scheduled_share_per_file") and full_text:
                await self.bot.send_message(
                    channel_id,
                    text=full_text + footer,
                    disable_web_page_preview=False,
                )
                logger.info(
                    "已将逐条分享文件名及链接发送至频道: {}",
                    channel_id,
                )
                return

            if is_concise:
                for original_url, share_link in share_links_map.items():
                    if isinstance(share_link, list) and len(share_link) > 1:
                        links_text = "\n".join([f"分卷 {i+1}：{lnk}" for i, lnk in enumerate(share_link)])
                        await self.bot.send_message(channel_id, f"✅ 处理成功！\n{links_text}{footer}")
                    else:
                        actual_link = share_link[0] if isinstance(share_link, list) and share_link else share_link
                        await self.bot.send_message(channel_id, f"✅ 处理成功！\n链接：{actual_link}{footer}")
                return

            # Batch replacement logic
            new_text = full_text
            new_entities = entities
            
            # 1. Replace all URLs (in text and entities)
            for old_url, new_url_val in share_links_map.items():
                if not old_url: continue
                
                # Format list to multi-part links if needed
                if isinstance(new_url_val, list):
                    if len(new_url_val) > 1:
                        new_url = "\n" + "\n".join([f"分卷 {i+1}：{lnk}" for i, lnk in enumerate(new_url_val)])
                    elif new_url_val:
                        new_url = new_url_val[0]
                    else:
                        new_url = ""
                else:
                    new_url = new_url_val

                new_text, new_entities = self._replace_text_and_adjust_entities(
                    new_text, new_entities, old_url, new_url
                )
                
                # Also replace placeholder {{share_link}} if present in text
                if "{{share_link}}" in new_text:
                    new_text, new_entities = self._replace_text_and_adjust_entities(
                        new_text, new_entities, "{{share_link}}", new_url
                    )
                
                # If flattening is enabled, also find any text_link entities pointing to this old_url
                # and replace their label with the new URL.
                if flatten_link:
                    # We iterate on a copy because _replace_text_and_adjust_entities modifies the list
                    # and we need to find entities that MAY NOT have been modified yet or were modified.
                    # Actually, the most robust way is to scan current new_entities.
                    i = 0
                    while i < len(new_entities):
                        e = new_entities[i]
                        # Check both the updated URL and potentially the old URL if not yet updated
                        if e.type == "text_link" and (e.url == new_url or e.url == old_url):
                            # Get the text covered by this entity
                            u16_text = new_text.encode('utf-16-le')
                            label_u16 = u16_text[e.offset*2 : (e.offset + e.length)*2]
                            label_text = label_u16.decode('utf-16-le', errors='ignore')
                            
                            if label_text != new_url:
                                # Replace this specific label with the URL
                                # We need a version of replace that only replaces at a specific offset
                                # but for simplicity, if label_text is distinct enough, we can use the helper
                                # or better, implement a positional replace.
                                new_text, new_entities = self._replace_text_at_offset(
                                    new_text, new_entities, e.offset, e.length, new_url
                                )
                                # Re-check entities from start because indices/offsets changed
                                i = -1 
                        i += 1
            
            # 2. Update all access codes
            new_text, new_entities = self._update_access_codes(new_text, new_entities, share_links_map)

            if photo_id:
                max_len_utf16 = 1024 - self._get_utf16_len(footer)
                current_len_utf16 = self._get_utf16_len(new_text)
                if current_len_utf16 > max_len_utf16:
                    new_text_encoded = new_text.encode('utf-16-le')
                    new_text = new_text_encoded[:max_len_utf16 * 2].decode('utf-16-le', errors='ignore')
                    if new_entities:
                        final_len_utf16 = self._get_utf16_len(new_text)
                        valid_entities = []
                        for e in new_entities:
                            if e.offset < final_len_utf16:
                                if e.offset + e.length > final_len_utf16:
                                    e.length = final_len_utf16 - e.offset
                                valid_entities.append(e)
                        new_entities = valid_entities

                await self.bot.send_photo(
                    channel_id, 
                    photo=photo_id, 
                    caption=new_text + footer,
                    caption_entities=new_entities
                )
            else:
                await self.bot.send_message(
                    channel_id, 
                    text=new_text + footer,
                    entities=new_entities,
                    disable_web_page_preview=False
                )
            logger.info(f"已将推送发送至频道: {channel_id}")
        except Exception as e:
            logger.error(f"Failed to post to channel {channel_id}: {e}")
            if raise_on_error:
                raise

    def _update_access_codes(self, text: str, entities: list, share_links_map: dict) -> tuple[str, list]:
        """Update access codes in text to match new links for multiple pairs"""
        from urllib.parse import urlparse, parse_qs
        import re
        
        current_text = text
        current_entities = list(entities)
        
        # Sort original URLs by their appearance in text
        sorted_originals = sorted(share_links_map.keys(), key=lambda url: text.find(url) if url in text else 999999)

        for old_url in sorted_originals:
            share_link_val = share_links_map[old_url]
            # If it's a list (multi-part share), use the first link to parse the password
            # Since all parts usually share the same password setting
            if isinstance(share_link_val, list):
                if not share_link_val:
                    continue
                share_link = share_link_val[0]
            else:
                share_link = share_link_val

            parsed = urlparse(share_link)
            params = parse_qs(parsed.query)
            new_pwd = params.get("password", [""])[0]
            
            if not new_pwd:
                continue

            pwd_patterns = [
                r'((?:访问码|提取码|密码)(?:：|:|%EF%BC%9A|%3A)\s*)([a-zA-Z0-9]{4})',
                r'((?:%E8%AE%BF%E9%97%AE%E7%A0%81|%E6%8F%90%E5%8F%96%E7%A0%81|%E5%AF%86%E7%A0%81)(?:%EF%BC%9A|%3A)(?:%20)*)([a-zA-Z0-9]{4})'
            ]
            
            search_start = 0
            if old_url in current_text:
                search_start = current_text.find(old_url)
            elif share_link in current_text:
                search_start = current_text.find(share_link)
            
            best_match = None
            best_start = 999999
            
            for pattern in pwd_patterns:
                for match in re.finditer(pattern, current_text[search_start:], flags=re.IGNORECASE):
                    start = search_start + match.start()
                    if start < best_start:
                        best_start = start
                        best_match = match
                
            if best_match:
                prefix, old_code = best_match.groups()
                if old_code != new_pwd:
                    old_str = f"{prefix}{old_code}"
                    new_str = f"{prefix}{new_pwd}"
                    current_text, current_entities = self._replace_text_and_adjust_entities(
                        current_text, current_entities, old_str, new_str
                    )
                    
        return current_text, current_entities

    def _replace_text_and_adjust_entities(self, text: str, entities: list, old_str: str, new_str: str):
        """Helper to replace text and shift entity offsets/lengths accordingly"""
        has_text_match = old_str in text
        
        if not has_text_match:
            # Check if any text_link URL matches
            new_entities = []
            changed = False
            for entity in entities:
                if hasattr(entity, 'url') and entity.url == old_str:
                    entity.url = new_str
                    changed = True
                new_entities.append(entity)
            return text, new_entities

        start_pos_char = text.find(old_str)
        end_pos_char = start_pos_char + len(old_str)
        
        start_pos_u16 = self._get_utf16_len(text[:start_pos_char])
        old_len_u16 = self._get_utf16_len(old_str)
        end_pos_u16 = start_pos_u16 + old_len_u16
        new_len_u16 = self._get_utf16_len(new_str)
        diff_u16 = new_len_u16 - old_len_u16
        
        new_text = text[:start_pos_char] + new_str + text[end_pos_char:]

        new_entities = []
        if entities:
            from aiogram.types import MessageEntity
            for entity in entities:
                is_dict = isinstance(entity, dict)
                e_offset = entity.get("offset") if is_dict else entity.offset
                e_length = entity.get("length") if is_dict else entity.length
                e_url = (entity.get("url") if is_dict else getattr(entity, "url", None))
                e_type = entity.get("type") if is_dict else entity.type
                
                if e_offset >= end_pos_u16:
                    e_offset += diff_u16
                elif e_offset <= start_pos_u16 and (e_offset + e_length) >= end_pos_u16:
                    e_length += diff_u16
                elif e_offset == start_pos_u16 and e_length == old_len_u16:
                    e_length = new_len_u16
                
                if e_url == old_str:
                    e_url = new_str

                new_entities.append(MessageEntity(
                    type=e_type,
                    offset=e_offset,
                    length=e_length,
                    url=e_url,
                    user=entity.get("user") if is_dict else getattr(entity, "user", None),
                    language=entity.get("language") if is_dict else getattr(entity, "language", None),
                    custom_emoji_id=entity.get("custom_emoji_id") if is_dict else getattr(entity, "custom_emoji_id", None)
                ))
        return new_text, new_entities

    def _replace_text_at_offset(self, text: str, entities: list, offset_u16: int, length_u16: int, new_str: str):
        """Helper to replace text at a specific UTF-16 position and shift entities"""
        u16_text = text.encode('utf-16-le')
        prefix_u16 = u16_text[:offset_u16*2]
        suffix_u16 = u16_text[(offset_u16 + length_u16)*2:]
        
        new_text_prefix = prefix_u16.decode('utf-16-le', errors='ignore')
        new_text_suffix = suffix_u16.decode('utf-16-le', errors='ignore')
        new_text = new_text_prefix + new_str + new_text_suffix
        
        new_len_u16 = self._get_utf16_len(new_str)
        diff_u16 = new_len_u16 - length_u16
        
        new_entities = []
        if entities:
            from aiogram.types import MessageEntity
            for entity in entities:
                is_dict = isinstance(entity, dict)
                e_offset = entity.get("offset") if is_dict else entity.offset
                e_length = entity.get("length") if is_dict else entity.length
                e_url = (entity.get("url") if is_dict else getattr(entity, "url", None))
                e_type = entity.get("type") if is_dict else entity.type
                
                # If entity is after the replacement
                if e_offset >= (offset_u16 + length_u16):
                    e_offset += diff_u16
                # If entity IS the one we're replacing (or covers it)
                elif e_offset == offset_u16 and e_length == length_u16:
                    e_length = new_len_u16
                    # If it was a text_link, we change it to url so it's treated as a plain URL
                    if e_type == "text_link":
                        e_type = "url"
                        e_url = None
                # If entity overlaps or wraps the replacement
                elif e_offset <= offset_u16 and (e_offset + e_length) >= (offset_u16 + length_u16):
                    e_length += diff_u16
                
                new_entities.append(MessageEntity(
                    type=e_type,
                    offset=e_offset,
                    length=e_length,
                    url=e_url,
                    user=entity.get("user") if is_dict else getattr(entity, "user", None),
                    language=entity.get("language") if is_dict else getattr(entity, "language", None),
                    custom_emoji_id=entity.get("custom_emoji_id") if is_dict else getattr(entity, "custom_emoji_id", None)
                ))
        return new_text, new_entities

    async def get_chat_info(self, chat_id: str):
        """Fetch chat info (title, type) from Telegram"""
        if not self.bot:
            return None
        try:
            chat = await self.bot.get_chat(chat_id)
            return {"id": str(chat.id), "title": chat.title, "type": chat.type}
        except Exception as e:
            logger.error(f"Failed to get chat info for {chat_id}: {e}")
            return None

    def _get_enabled_broadcast_channels(self, channel_ids: list = None) -> list[dict]:
        import json

        try:
            channels = json.loads(settings.TG_CHANNELS)
        except (json.JSONDecodeError, TypeError):
            channels = []

        legacy_id = settings.TG_CHANNEL_ID
        if legacy_id and not any(c.get("id") == str(legacy_id) for c in channels):
            channels.append({"id": str(legacy_id), "enabled": True, "concise": False})

        enabled_channels = [channel for channel in channels if channel.get("enabled")]
        if channel_ids is not None:
            target_ids = {str(channel_id) for channel_id in channel_ids}
            return [
                channel
                for channel in enabled_channels
                if str(channel.get("id")) in target_ids
            ]

        # 普通消息推送：仅发送至开启了“自动转发”的频道。
        return [
            channel
            for channel in enabled_channels
            if channel.get("auto_forward", True)
        ]

    async def broadcast_text_to_channels(
        self, text: str, channel_ids: list = None
    ) -> list[str] | None:
        """Send raw text to enabled auto-forward channels; return failed IDs or None if none exist."""
        channels = self._get_enabled_broadcast_channels(channel_ids)
        if not channels:
            logger.warning(f"没有符合条件的目标频道 (channel_ids={channel_ids})，跳过文本广播")
            return None
        if not self.bot:
            raise RuntimeError("Telegram Bot 尚未初始化，无法推送消息")

        failed_channels = []
        for channel in channels:
            channel_id = channel.get("id")
            if not channel_id:
                logger.error(f"目标频道缺少 ID，无法推送消息: {channel}")
                failed_channels.append("unknown")
                continue
            try:
                await self.bot.send_message(
                    channel_id,
                    text=text,
                    disable_web_page_preview=False,
                )
            except (TelegramAPIError, asyncio.TimeoutError) as exc:
                logger.error(f"向频道 {channel_id} 推送文本失败: {exc}")
                failed_channels.append(str(channel_id))
        return failed_channels

    async def broadcast_to_channels(
        self,
        share_links_map: dict,
        metadata: dict,
        channel_ids: list = None,
        *,
        raise_on_error: bool = False,
        validate_only: bool = False,
    ):
        """Broadcast processed link(s) to all configured and enabled channels
        :param channel_ids: Optional list of channel IDs to filter the broadcast. If None, send to all enabled.
        """
        enabled_channels = self._get_enabled_broadcast_channels(channel_ids)
        
        if not enabled_channels:
            logger.debug(f"没有符合条件的目标频道 (channel_ids={channel_ids})，跳过广播")
            if raise_on_error:
                raise RuntimeError(f"没有可用的推送频道 (channel_ids={channel_ids})")
            return

        if validate_only:
            if not self.bot:
                raise RuntimeError("Telegram Bot 尚未初始化，无法推送葵花宝典分享链接")
            return

        for chan in enabled_channels:
            is_concise = chan.get("concise", False)
            if is_concise:
                # Concise mode: Every success link gets a separate simple message
                sent = set()
                for original_url, share_link in share_links_map.items():
                    key = tuple(share_link) if isinstance(share_link, list) else share_link
                    if key in sent:
                        continue
                    sent.add(key)
                    temp_meta = metadata.copy()
                    temp_meta["share_url"] = original_url
                    await self._post_to_single_channel_batch(
                        chan,
                        {original_url: share_link},
                        temp_meta,
                        raise_on_error=raise_on_error,
                    )
            else:
                # Normal mode: Single broadcast with all links replaced
                await self._post_to_single_channel_batch(
                    chan,
                    share_links_map,
                    metadata,
                    raise_on_error=raise_on_error,
                )

    async def _delete_pending_task(self, db_id: int):
        if db_id:
            from app.core.database import async_session
            from app.models.schema import PendingLink
            from sqlalchemy import delete
            async with async_session() as session:
                await session.execute(delete(PendingLink).where(PendingLink.id == db_id))
                await session.commit()

    async def enqueue_scheduled_share_review(self, share_url: str, metadata: dict):
        """持久化并轮询 scheduler 创建的分享链接，不对该链接再次转存或生成分享。"""
        from app.core.database import async_session
        from app.models.schema import PendingLink
        from sqlalchemy import select

        async with async_session() as session:
            result = await session.execute(
                select(PendingLink).where(PendingLink.share_url == share_url)
            )
            existing = result.scalars().first()
            if existing:
                existing_review = (existing.metadata_json or {}).get("scheduled_share_review")
                requested_review = metadata.get("scheduled_share_review")
                if not existing_review or existing_review.get("task_id") != requested_review.get("task_id"):
                    raise RuntimeError(f"该分享链接已有其他待处理任务，拒绝覆盖: {share_url}")
                pending_id = existing.id
            else:
                pending = PendingLink(
                    share_url=share_url,
                    metadata_json=metadata,
                    status="auditing",
                )
                session.add(pending)
                await session.commit()
                pending_id = pending.id

        self._start_pending_poll({
            "share_url": share_url,
            "metadata": metadata,
            "db_id": pending_id,
            "reason": "auditing",
        })

    async def _set_scheduled_share_status(self, review_info: dict, status: str):
        if review_info.get("sunflower_mode"):
            logger.info(
                "🌻 葵花宝典分享审核结果不覆盖任务执行状态：task_id=%s, review_status=%s",
                review_info.get("task_id"),
                status,
            )
            return

        from app.core.database import async_session
        from app.models.schema import ScheduledShareTask

        async with async_session() as session:
            task = await session.get(ScheduledShareTask, review_info["task_id"])
            if task:
                task.status = status[:50]
                task.last_run_at = datetime.utcnow()
                await session.commit()
            else:
                logger.warning(
                    f"定时分享任务 {review_info['task_id']} 已不存在，无法更新审核结果状态"
                )

    async def _complete_scheduled_share_review(
        self,
        svc,
        pending_info: dict,
        *,
        error: str = None,
    ):
        metadata = pending_info.get("metadata", {})
        review_info = metadata["scheduled_share_review"]

        if error is None:
            try:
                channels = review_info.get("target_channels") or []
                if channels:
                    await self.broadcast_to_channels(
                        {pending_info["share_url"]: pending_info["share_url"]},
                        {**metadata, "share_account_name": metadata.get("share_account_name") or share_account_name(svc)},
                        channel_ids=channels,
                        raise_on_error=bool(review_info.get("sunflower_mode")),
                    )

                if review_info.get("share_mode") != "direct":
                    from app.services.scheduler import _cleanup_scheduled_temp_dir
                    await _cleanup_scheduled_temp_dir(
                        svc,
                        cid=review_info["cleanup_cid"],
                        folder_name=review_info["cleanup_folder_name"],
                        enabled=review_info.get("cleanup_enabled", True),
                    )
            except Exception as exc:
                error = f"审核通过后的推送或清理失败: {exc}"
                logger.error(
                    f"❌ 定时分享链接审核完成后的处理失败: {pending_info['share_url']}: {exc}",
                    exc_info=True,
                )

        if error:
            await self._set_scheduled_share_status(
                review_info, f"failed: {error}"
            )
            await self.send_admin_msg(
                f"❌ 定时分享链接审核未完成\n链接: {pending_info['share_url']}\n原因: {error}"
            )
        else:
            await self._set_scheduled_share_status(review_info, "success")
            logger.info(f"✅ 定时分享链接审核通过并完成后续处理: {pending_info['share_url']}")

        await self._delete_pending_task(pending_info.get("db_id"))

    async def recover_pending_tasks(self):
        from app.core.database import async_session
        from app.models.schema import PendingLink
        from sqlalchemy import select, delete
        async with async_session() as session:
            result = await session.execute(
                select(PendingLink)
                .where(PendingLink.status.in_(["auditing", "snapshotting", "restricted", "no_space", "upstream_busy"]))
                .order_by(PendingLink.created_at, PendingLink.id)
            )
            tasks = result.scalars().all()
            if tasks:
                # 按 share_url 去重：保留每个 URL 的最新一条（id 最大），删除其余重复行
                seen_urls: dict[str, PendingLink] = {}
                dup_ids: list[int] = []
                for task in tasks:
                    if task.share_url in seen_urls:
                        # 保留 id 较大（较新）的那条，丢弃较旧的
                        older = seen_urls[task.share_url] if seen_urls[task.share_url].id < task.id else task
                        newer = task if seen_urls[task.share_url].id < task.id else seen_urls[task.share_url]
                        dup_ids.append(older.id)
                        seen_urls[task.share_url] = newer
                    else:
                        seen_urls[task.share_url] = task
                if dup_ids:
                    logger.warning(f"⚠️ 发现 {len(dup_ids)} 条重复 pending_links 记录，已清理: {dup_ids}")
                    await session.execute(delete(PendingLink).where(PendingLink.id.in_(dup_ids)))
                    await session.commit()

                deduped_tasks = list(seen_urls.values())

                # 统计受限链接并发送汇总消息
                restricted_tasks = [t for t in deduped_tasks if t.status == "restricted"]
                if restricted_tasks:
                    svc, _ = _get_svc()
                    if svc is None:
                        summary_msg = f"暂无可用的 115 账号，共有 {len(restricted_tasks)} 个链接已排队；账号恢复后将按每 10 分钟一条依次处理，重启后仍会保持处理间隔。"
                        await self.send_admin_msg(summary_msg)
                
                for task in deduped_tasks:
                    pending_info = {
                        "share_url": task.share_url, 
                        "metadata": task.metadata_json, 
                        "db_id": task.id,
                        "reason": task.status
                    }
                    self._start_pending_poll(pending_info)

    async def _recovered_poll(self, pending_info: dict):
        class MockMessage:
            def __init__(self, bot, user_id):
                self.bot = bot
                self.chat = type('obj', (object,), {'id': user_id})
            async def reply(self, text):
                try: await self.bot.send_message(self.chat.id, text)
                except Exception: pass
        user_id = settings.TG_USER_ID or "0"
        mock_msg = MockMessage(self.bot, user_id)
        await self.poll_pending_link(mock_msg, pending_info, silent=True)

    async def verify_connection(self) -> bool:
        if not self.bot:
            self.is_connected = False
            return False
        try:
            # 添加超时控制，避免长时间阻塞
            me = await asyncio.wait_for(self.bot.get_me(), timeout=10.0)
            if me:
                self.is_connected = True
                logger.info(f"✅ Telegram Bot 连接验证成功: @{me.username}")
                await self._ensure_bot_commands()
                return True
        except asyncio.TimeoutError:
            logger.warning("⏱️ Telegram Bot 连接验证超时")
            self.is_connected = False
            return False
        except Exception as e:
            logger.warning(f"❌ Telegram Bot 连接验证失败: {e}")
            self.is_connected = False
            return False
        self.is_connected = False
        return False

    async def start_polling(self):
        if not self.dp or not self.bot:
            return

        self._current_polling_id += 1
        polling_id = self._current_polling_id

        logger.info(f"🚀 Telegram Bot 启动轮询 (Polling ID: {polling_id})")

        retry_count = 0
        max_retry_delay = 300  # 最大重试间隔 5 分钟

        while polling_id == self._current_polling_id:
            try:
                # 验证连接
                connection_ok = await self.verify_connection()

                if connection_ok:
                    retry_count = 0  # 重置重试计数
                    await self.dp.start_polling(self.bot, skip_updates=True, handle_signals=False)
                    # 正常退出
                    if polling_id != self._current_polling_id:
                        break
                else:
                    # 连接失败，使用指数退避
                    retry_count += 1
                    delay = min(10 * (2 ** min(retry_count - 1, 5)), max_retry_delay)
                    logger.warning(f"Bot 未连接，将在 {delay} 秒后重试 (第 {retry_count} 次)...")
                    await asyncio.sleep(delay)
                    continue

            except Exception as e:
                self.is_connected = False
                retry_count += 1
                delay = min(10 * (2 ** min(retry_count - 1, 5)), max_retry_delay)
                logger.error(f"Polling error: {e}，将在 {delay} 秒后重试 (第 {retry_count} 次)...")

            # 异常退出，等待后重试
            if polling_id == self._current_polling_id:
                if retry_count == 0:
                    retry_count = 1
                delay = min(10 * (2 ** min(retry_count - 1, 5)), max_retry_delay)
                await asyncio.sleep(delay)

    async def stop_polling(self):
        if self.dp:
            try: await self.dp.stop_polling()
            except Exception: pass
        if self.polling_task and not self.polling_task.done():
            try: await asyncio.wait_for(asyncio.shield(self.polling_task), timeout=3.0)
            except asyncio.TimeoutError:
                self.polling_task.cancel()
                try: await self.polling_task
                except: pass
            self.polling_task = None

    async def restart_polling(self):
        async with self._lock:
            await self.stop_polling()
            await self._cleanup_bot()
            await asyncio.sleep(5)
            if not settings.TG_BOT_TOKEN: return
            self.init_bot(settings.TG_BOT_TOKEN)
            if not self.bot: return
            try: await self.bot.delete_webhook(drop_pending_updates=True)
            except: pass
            await asyncio.sleep(2)
            self.polling_task = asyncio.create_task(self.start_polling())

    async def test_send_to_user(self):
        if not self.bot or not settings.TG_USER_ID: return False, "未配置"
        try:
            await self.bot.send_message(settings.TG_USER_ID, "🔔 测试成功")
            self.is_connected = True
            return True, "成功"
        except Exception as e: 
            self.is_connected = False
            return False, str(e)

    async def test_send_to_channel(self, channel_id: str = None):
        target_id = channel_id or settings.TG_CHANNEL_ID
        if not self.bot or not target_id: return False, "未配置"
        try:
            await self.bot.send_message(target_id, "📢 测试成功")
            self.is_connected = True
            return True, "成功"
        except Exception as e: 
            self.is_connected = False
            return False, str(e)

tg_service = TGService()
