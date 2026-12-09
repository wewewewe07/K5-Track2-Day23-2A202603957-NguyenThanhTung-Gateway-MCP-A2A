"""BÀI A3 — Router: agent điều phối tìm và giao việc cho agent khác qua Agent Card.

Agent CSKH không nên hard-code URL của từng agent. Nó đọc Agent Card của các agent trong
công ty (danh sách URL từ registry), lập chỉ mục skill → agent, rồi giao việc theo skill.

    router = AgentRouter()
    await router.discover(["http://refund...", "http://shipping...", ...])
    task = await router.delegate("refund.request", "hoàn tiền LX-2048 5000000")   # → INPUT_REQUIRED
    task = await router.reply(task, "approve")    # tự gửi về ĐÚNG agent đang giữ task

Việc cần làm (tìm TODO): discover, find, find_by_tag, _client_for, delegate, reply.

Tự chấm:  pytest -v     (test tự khởi động các agent trong fixture_agents.py)
"""

from __future__ import annotations

import httpx
from a2a.client import A2ACardResolver, Client, ClientConfig, create_client
from a2a.helpers import new_text_message
from a2a.types import AgentCard, Role, SendMessageRequest, Task


class NoAgentFound(LookupError):
    """Không có agent nào cung cấp skill / không biết task thuộc agent nào."""


class DuplicateSkillError(ValueError):
    """Hai agent khác nhau cùng khai báo một skill id → router không biết chọn ai."""


async def send_message(client: Client, text: str, task_id: str | None = None,
                       context_id: str | None = None) -> Task:
    """Gửi một tin nhắn qua A2A client, trả về Task cuối cùng (đã viết sẵn)."""
    msg = new_text_message(text, role=Role.ROLE_USER, task_id=task_id, context_id=context_id)
    task = None
    async for chunk in client.send_message(SendMessageRequest(message=msg)):
        if chunk.HasField("task"):
            task = chunk.task
    if task is None:
        raise RuntimeError("Agent không trả về Task")
    return task


class AgentRouter:
    def __init__(self, http_timeout: float = 3.0) -> None:
        self.http_timeout = http_timeout
        self.cards: dict[str, AgentCard] = {}  # tên agent → Agent Card
        self.skill_owner: dict[str, str] = {}  # skill id  → tên agent
        self.unreachable: list[str] = []  # URL không đọc được card
        self.clients: dict[str, Client] = {}  # tên agent → A2A client (tạo một lần, dùng lại)
        self.task_owner: dict[str, str] = {}  # task id   → tên agent đang giữ task

    # ---- Khám phá ------------------------------------------------------------------------
    async def discover(self, base_urls: list[str]) -> None:
        """Đọc Agent Card của từng URL, điền self.cards và self.skill_owner.

        - URL lỗi (không kết nối được, card hỏng...) → thêm vào self.unreachable, đi tiếp
        - Hai agent KHÁC TÊN cùng khai báo một skill id → raise DuplicateSkillError
        """
        # TODO A3.1: dùng httpx.AsyncClient(timeout=self.http_timeout) và
        #            A2ACardResolver(httpx_client=..., base_url=url).get_agent_card()
        async with httpx.AsyncClient(timeout=self.http_timeout) as http:
            for url in base_urls:
                try: 
                    card = await A2ACardResolver(httpx_client=http, base_url=url).get_agent_card()
                except Exception:
                    self.unreachable.append(url)
                    continue
                
                self.cards[card.name] = card
                for skill in card.skills:
                    existing = self.skill_owner.get(skill.id)
                    if existing is not None and existing != card.name:
                        raise DuplicateSkillError(
                            f"Skill {skill.id!r} bị trùng giữa {existing} và {card.name}"
                        )
                    self.skill_owner[skill.id] = card.name


    def find(self, skill_id: str) -> AgentCard:
        """Agent Card của agent sở hữu skill_id; không có → NoAgentFound."""
        # TODO A3.2
        owner = self.skill_owner.get(skill_id)
        if owner is None:
            raise NoAgentFound(f"Không có agent nào cung cấp skill {skill_id!r}")
        return self.cards[owner]

    def find_by_tag(self, tag: str) -> list[AgentCard]:
        """Mọi agent có ít nhất một skill mang tag này, sắp xếp theo tên; không có → []."""
        # TODO A3.3
        matches = [
            card for card in self.cards.values() if any(tag in skill.tags for skill in card.skills)
        ]
        return sorted(matches, key=lambda c: c.name)

    # ---- Giao việc ---------------------------------------------------------------------
    async def _client_for(self, name: str) -> Client:
        """A2A client cho agent `name` — tạo lần đầu bằng create_client(agent=card,
        client_config=ClientConfig(streaming=False)), các lần sau dùng lại từ self.clients."""
        # TODO A3.4
        if name not in self.clients:
            card = self.cards.get(name)
            if card is None:
                raise NoAgentFound(f"Không tìm thấy agent {name!r}")
            self.clients[name] = await create_client(
                agent=card,
                client_config=ClientConfig(streaming=False),
            )
        return self.clients[name]

    async def delegate(self, skill_id: str, text: str) -> Task:
        """Tìm agent theo skill, gửi text, GHI NHỚ task thuộc agent nào (self.task_owner)."""
        # TODO A3.5: dùng self.find, self._client_for và send_message (đã viết sẵn)
        card = self.find(skill_id)
        client = await self._client_for(card.name)
        task = await send_message(client, text)
        self.task_owner[task.id] = card.name
        return task

    async def reply(self, task: Task, text: str) -> Task:
        """Gửi lượt trả lời vào CÙNG task, tới ĐÚNG agent đang giữ task.
        Task không do router này giao → NoAgentFound."""
        # TODO A3.6: send_message(client, text, task_id=task.id, context_id=task.context_id)
        owner = self.task_owner.get(task.id)
        if owner is None:
            raise NoAgentFound(f"Không biết task {task.id!r} thuộc agent nào")
        client = await self._client_for(owner)
        return await send_message(client, text, task_id=task.id, context_id=task.context_id)

    async def close(self) -> None:
        for client in self.clients.values():
            await client.close()
        self.clients.clear()
