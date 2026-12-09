"""BÀI R3 — Workflow hoàn tiền có người duyệt bằng LangGraph, sống qua restart.

                         ┌── amount <= 0 ────────────────────────────► END  (status "invalid")
    START ─► validate ───┼── amount <= THRESHOLD ──► refund ─────────► END  (status "refunded")
                         └── lớn hơn ─► notify ─► approval ─┬ approve ─► refund
                                                            └ khác ────► reject ─► END ("rejected")

Yêu cầu chính (README mục R3):
  - Node approval dùng interrupt() chờ người duyệt; checkpoint lưu SQLite → process chết vẫn resume được.
  - Side effect (notifier.send, payments.refund) chạy ĐÚNG MỘT LẦN dù resume / restart.
    Nhớ bẫy ở 04-platform/4e-durable-runtime/langgraph_interrupt.py: resume chạy lại node TỪ ĐẦU.
  - thread_id = "<user_id>:<handle>" — hai người dùng cùng handle không được đụng nhau.
  - Node refund gửi idempotency_key = "<thread_id>:refund" để nếu node bị chạy lại, API không hoàn hai lần.

Việc cần làm (tìm TODO): thread_config, các node, build_graph.

Chạy thử:  python approval_graph.py
Tự chấm:   pytest -v
"""

from __future__ import annotations

from typing import TypedDict

from langchain_core.runnables import RunnableConfig
from langgraph.graph import END, START, StateGraph
from langgraph.types import interrupt

THRESHOLD = 1_000_000  # khoản lớn hơn mức này cần người duyệt


class RefundState(TypedDict, total=False):
    order_id: str
    amount: int
    approved: bool
    status: str  # "invalid" | "refunded" | "rejected"
    refund_id: str


def thread_config(user_id: str, handle: str) -> dict:
    """Config cho graph.invoke: {"configurable": {"thread_id": "<user_id>:<handle>"}}."""
    # TODO R3.1
    return {"configurable": {"thread_id": f"{user_id}:{handle}"}}


def build_graph(payments, notifier) -> StateGraph:
    """payments.refund(order_id, amount, idempotency_key) -> {"id": ...};  notifier.send(order_id, amount)."""

    # Tên node CỐ ĐỊNH (test kiểm tra): "validate", "notify", "approval", "refund", "reject"

    def validate(state: RefundState) -> dict:
        # TODO R3.2: amount <= 0 → {"status": "invalid"}; ngược lại không đổi gì ({}).
        if state["amount"] <= 0:
            return {"status": "invalid"}
        return {}

    def route_after_validate(state: RefundState) -> str:
        # TODO R3.3: invalid → END;  amount <= THRESHOLD → "refund";  còn lại → "notify"
        if state.get("status") == "invalid":
            return END
        if state["amount"] <= THRESHOLD:
            return "refund"
        return "notify"

    def notify(state: RefundState) -> dict:
        # TODO R3.4: gọi notifier.send(order_id, amount). Vì sao node này phải tách khỏi approval?
        notifier.send(state["order_id"], state["amount"])
        return {}

    def approval(state: RefundState) -> dict:
        # TODO R3.5: decision = interrupt({"order_id": ..., "amount": ...})
        #            approved = decision sau khi strip() + lower() có bằng "approve" không
        decision = interrupt({"order_id": state["order_id"], "amount": state["amount"]})
        approved = isinstance(decision, str) and decision.strip().lower() == "approve"
        return {"approved": approved}

    def route_after_approval(state: RefundState) -> str:
        # TODO R3.6: approved → "refund"; ngược lại → "reject"
        return "refund" if state.get("approved") else "reject"

    def refund(state: RefundState, config: RunnableConfig) -> dict:
        # TODO R3.7: key = f"{thread_id}:refund" (thread_id lấy từ config["configurable"]);
        #            gọi payments.refund(order_id, amount, idempotency_key=key)
        #            trả {"status": "refunded", "refund_id": result["id"]}
        thread_id = config["configurable"]["thread_id"]
        key = f"{thread_id}:refund"
        result = payments.refund(state["order_id"], state["amount"], idempotency_key=key)
        return {"status": "refunded", "refund_id": result["id"]}

    def reject(state: RefundState) -> dict:
        return {"status": "rejected"}

    g = StateGraph(RefundState)
    # TODO R3.8: add_node cho 5 node, add_edge(START, "validate"),
    #            add_conditional_edges("validate", route_after_validate, ["refund", "notify", END]),
    #            notify → approval, add_conditional_edges("approval", ...), refund → END, reject → END
    g = StateGraph(RefundState)
    g.add_node("validate", validate)
    g.add_node("notify", notify)
    g.add_node("approval", approval)
    g.add_node("refund", refund)
    g.add_node("reject", reject)

    g.add_edge(START, "validate")
    g.add_conditional_edges("validate", route_after_validate, ["refund", "notify", END])
    g.add_edge("notify", "approval")
    g.add_conditional_edges("approval", route_after_approval, ["refund", "reject"])
    g.add_edge("refund", END)
    g.add_edge("reject", END)
    return g

if __name__ == "__main__":
    import os
    import tempfile

    from langgraph.checkpoint.sqlite import SqliteSaver
    from langgraph.types import Command

    class Payments:
        def refund(self, order_id, amount, idempotency_key):
            print(f"    [side effect] hoàn {amount:,}đ cho {order_id} (key={idempotency_key})")
            return {"id": "re_1"}

    class Notifier:
        def send(self, order_id, amount):
            print(f"    [side effect] báo người duyệt: {order_id} {amount:,}đ")

    db = os.path.join(tempfile.mkdtemp(), "approvals.db")
    cfg = thread_config("user-an", "refund-LX-2048")
    print("Lần chạy 1:")
    with SqliteSaver.from_conn_string(db) as saver:
        graph = build_graph(Payments(), Notifier()).compile(checkpointer=saver)
        graph.invoke({"order_id": "LX-2048", "amount": 5_000_000}, cfg)
        print("    đang chờ tại:", graph.get_state(cfg).next)
    print("... restart ... người duyệt gửi 'approve':")
    with SqliteSaver.from_conn_string(db) as saver:
        graph = build_graph(Payments(), Notifier()).compile(checkpointer=saver)
        print("   ", graph.invoke(Command(resume="approve"), cfg))
