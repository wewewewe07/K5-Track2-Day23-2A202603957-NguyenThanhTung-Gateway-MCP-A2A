"""BÀI A2 — Task nhiều lượt: AGENT ĐỔI LỊCH GIAO HÀNG.

Khác A1: một yêu cầu không xong trong một lượt. Agent phải HỎI LẠI (INPUT_REQUIRED),
client trả lời vào CÙNG task_id, agent kiểm tra và có thể hỏi lại lần nữa.
Client cũng có thể huỷ task đang chờ (CANCELED).

    "đổi lịch giao VD-1001"  → INPUT_REQUIRED  "Ngày giao mới?"
    "20/12"                  → INPUT_REQUIRED  "Sai định dạng, còn 2 lần"   (cùng task)
    "2026-12-20"             → COMPLETED       artifact {tracking_id, old_eta, new_eta}

Agent Card đã khai báo sẵn. Việc cần làm (tìm TODO, chi tiết: a2a/README.md mục A2):
  A2.1  parse_new_date()                 kiểm tra ngày người dùng nhập
  A2.2  RescheduleExecutor.execute()     lượt trả lời cho task đang INPUT_REQUIRED
  A2.3  RescheduleExecutor.execute()     lượt đầu
  A2.4  RescheduleExecutor.cancel()      huỷ task đang chờ

Chạy thử:  python reschedule_agent.py          → http://127.0.0.1:9102
Tự chấm:   pytest -v
"""

from __future__ import annotations

import re
from datetime import date

import uvicorn
from a2a.helpers import get_message_text, new_data_part, new_task_from_user_message, new_text_message
from a2a.server.agent_execution import AgentExecutor, RequestContext
from a2a.server.events import EventQueue
from a2a.server.request_handlers import DefaultRequestHandler
from a2a.server.routes import create_agent_card_routes, create_jsonrpc_routes
from a2a.server.tasks import InMemoryTaskStore, TaskUpdater
from a2a.types import AgentCapabilities, AgentCard, AgentInterface, AgentProvider, AgentSkill, TaskState
from starlette.applications import Starlette

PORT = 9102
TRACKING_RE = re.compile(r"VD-\d+")
TODAY = date(2026, 12, 8)  # cố định để test ổn định
MAX_ATTEMPTS = 3  # số lần được nhập sai ngày trước khi task FAILED

SHIPMENTS: dict[str, dict[str, str]] = {
    "VD-1001": {"status": "in_transit", "eta": "2026-12-10"},
    "VD-1002": {"status": "delivered", "eta": "2026-12-05"},
    "VD-1003": {"status": "pending_pickup", "eta": "2026-12-12"},
}


def make_agent_card(base_url: str) -> AgentCard:
    return AgentCard(
        name="reschedule-agent",
        description="Đổi ngày giao hàng cho vận đơn chưa giao (team Logistics)",
        version="1.0.0",
        provider=AgentProvider(organization="Logistics", url="https://logistics.example.com"),
        default_input_modes=["text/plain"],
        default_output_modes=["text/plain", "application/json"],
        capabilities=AgentCapabilities(streaming=False),
        supported_interfaces=[AgentInterface(protocol_binding="JSONRPC", url=base_url, protocol_version="1.0")],
        skills=[
            AgentSkill(
                id="shipping.reschedule",
                name="Đổi lịch giao hàng",
                description="Hỏi ngày giao mới (YYYY-MM-DD), kiểm tra hợp lệ rồi cập nhật vận đơn",
                tags=["shipping", "reschedule", "multi-turn"],
                examples=["đổi lịch giao VD-1001"],
            )
        ],
    )


def parse_new_date(text: str) -> date | None:
    """Ngày hợp lệ: đúng định dạng YYYY-MM-DD và SAU hôm nay (TODAY). Sai → None."""
    s = text.strip()
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", s):
        return None
    try:
        d = date.fromisoformat(s)
    except ValueError:
        return None
    return d if d > TODAY else None

class RescheduleExecutor(AgentExecutor):
    def __init__(self) -> None:
        # task_id → {"tracking_id": ..., "attempts": số lần nhập sai}
        # Lưu theo task_id để nhiều cuộc hội thoại song song không lẫn nhau.
        self.sessions: dict[str, dict] = {}

    async def execute(self, context: RequestContext, event_queue: EventQueue) -> None:
        text = get_message_text(context.message)
        task = context.current_task
        if task is None:
            task = new_task_from_user_message(context.message)
            await event_queue.enqueue_event(task)
        updater = TaskUpdater(event_queue=event_queue, task_id=task.id, context_id=task.context_id)

        def reply(msg: str):
            return new_text_message(msg, context_id=task.context_id, task_id=task.id)

        session = self.sessions.get(task.id)

        # ---- Lượt trả lời cho một task đang INPUT_REQUIRED --------------------------
        if session is not None:
            # TODO A2.2: kiểm tra ngày bằng parse_new_date(text)
            #   - sai  → tăng session["attempts"]; hết MAX_ATTEMPTS lần → updater.failed(...)
            #            còn lượt → updater.requires_input(...) nêu định dạng đúng + số lần còn lại
            #   - đúng → cập nhật SHIPMENTS[...]["eta"], add_artifact(name="reschedule",
            #            data part {"tracking_id", "old_eta", "new_eta"}) rồi updater.complete(...)
            #   Nhớ xoá session khi task kết thúc.
            new_date = parse_new_date(text)
            if new_date is None:
                session["attempts"] += 1
                remaining = MAX_ATTEMPTS - session["attempts"]
                if remaining <= 0:
                    self.sessions.pop(task.id, None)
                    await updater.failed(message=reply("Đã nhập sai ngày quá số lần cho phép."))
                else:
                    await updater.requires_input(message=reply(
                        f"Ngày không hợp lệ, hãy nhập theo định dạng YYYY-MM-DD "
                        f"(sau {TODAY.isoformat()}). Còn {remaining} lần thử."
                        )
                    )
                return
            tracking_id = session["tracking_id"]
            old_eta = SHIPMENTS[tracking_id]["eta"]
            new_eta = new_date.isoformat()
            SHIPMENTS[tracking_id]["eta"] = new_eta
            self.sessions.pop(task.id, None)
            await updater.add_artifact(
                name="reschedule",
                parts=[
                    new_data_part({
                        "tracking_id": tracking_id,
                        "old_eta": old_eta,
                        "new_eta": new_eta
                        },
                        media_type="application/json",
                    )
                ],
            )
            await updater.complete(message=reply(f"Đã đổi lịch giao {tracking_id} sang {new_eta}."))
            return

        # ---- Lượt đầu ------------------------------------------------------------------
        # TODO A2.3: giống A1 — không có mã → reject; không tìm thấy → failed;
        #   đã giao (status == "delivered") → reject.
        #   Còn lại: lưu self.sessions[task.id] = {"tracking_id": ..., "attempts": 0}
        #   rồi updater.requires_input(...) hỏi ngày mới (nêu định dạng YYYY-MM-DD).
        match = TRACKING_RE.search(text)
        if not match:
            await updater.reject(message=reply("Yêu cầu thiếu mã vận đơn hợp lệ (VD-...)."))
            return
        tracking_id = match.group(0)
        shipment = SHIPMENTS.get(tracking_id)
        if shipment is None:
            await updater.failed(message=reply(f"Không tìm thấy vận đơn {tracking_id}."))
            return

        if shipment["status"] == "delivered":
            await updater.reject(message=reply(f"Vận đơn {tracking_id} đã giao xong, không thể đổi lịch."))
            return
        
        self.sessions[task.id] = {
            "tracking_id": tracking_id,
            "attempts": 0
        }
        await updater.requires_input(message=reply(
            f"Vui lòng nhập ngày giao mới cho {tracking_id} theo định dạng YYYY-MM-DD (sau {TODAY.isoformat()})."
        ))
    async def cancel(self, context: RequestContext, event_queue: EventQueue) -> None:
        # TODO A2.4: dọn session của task (context.task_id) rồi chuyển task sang CANCELED:
        #   TaskUpdater(event_queue=..., task_id=context.task_id, context_id=context.context_id).cancel(...)
        if context.task_id:
            self.sessions.pop(context.task_id, None)
        updater = TaskUpdater(event_queue=event_queue, task_id=context.task_id, context_id=context.context_id)
        await updater.cancel(message=new_text_message(
            "Đã huỷ yêu cầu đổi lịch giao hàng.",
            context_id=context.context_id,
            task_id=context.task_id,
            ))
# ---- Phần khung, không cần sửa ---------------------------------------------------------
def build_app(base_url: str = f"http://127.0.0.1:{PORT}") -> Starlette:
    card = make_agent_card(base_url)
    handler = DefaultRequestHandler(agent_executor=RescheduleExecutor(), task_store=InMemoryTaskStore(),
                                    agent_card=card)
    return Starlette(routes=[*create_agent_card_routes(card), *create_jsonrpc_routes(handler, "/")])


if __name__ == "__main__":
    uvicorn.run(build_app(), host="127.0.0.1", port=PORT, log_level="warning")
