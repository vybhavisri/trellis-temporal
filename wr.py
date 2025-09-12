from __future__ import annotations
from datetime import timedelta
from temporalio import workflow
from temporalio.common import RetryPolicy
from config import TASK_QUEUE_ORDERS, TASK_QUEUE_SHIPPING

# Activity cap per attempt (keeps total runtime safely under 15s)
SHORT = timedelta(seconds=1)
RETRY = RetryPolicy(maximum_attempts=3)

@workflow.defn
class OrderWorkflow:
    def __init__(self):
        self.approved = False
        self.canceled = False
        self.step = "init"
        self._address = {}

    # ---- Signals ----
    @workflow.signal
    async def approve(self):
        self.approved = True

    @workflow.signal
    async def cancel(self):
        self.canceled = True

    @workflow.signal
    async def update_address(self, new_addr: dict):
        # store on workflow state (used by shipping child later)
        self._address = {**self._address, **(new_addr or {})}

    # ---- Query ----
    @workflow.query
    def status(self) -> dict:
        return {
            "step": self.step,
            "approved": self.approved,
            "canceled": self.canceled,
        }

    # ---- Workflow ----
    @workflow.run
    async def run(self, order_id: str, payment_id: str, address: dict) -> str:
        # keep address locally & allow update via signal before shipping
        self._address = dict(address or {})

        # 1) Receive
        self.step = "receive"
        order = await workflow.execute_activity(
            "receive_order_act",
            args=[order_id],                          # SDK-compatible args=[...]
            start_to_close_timeout=SHORT,
            retry_policy=RETRY,
            task_queue=TASK_QUEUE_ORDERS,
        )

        # 2) Validate
        self.step = "validate"
        await workflow.execute_activity(
            "validate_order_act",
            args=[order],
            start_to_close_timeout=SHORT,
            retry_policy=RETRY,
            task_queue=TASK_QUEUE_ORDERS,
        )

        # 3) Manual review gate (wait up to ~4s to stay under 15s)
        self.step = "manual_review"
        deadline = workflow.now() + timedelta(seconds=4)
        while True:
            if self.canceled:
                raise RuntimeError("Canceled in review")
            if self.approved:
                break
            remaining = deadline - workflow.now()
            if remaining <= timedelta(0):
                raise RuntimeError("Manual review timed out")
            await workflow.wait_condition(
                lambda: self.approved or self.canceled,
                timeout=min(remaining, timedelta(milliseconds=500)),
            )

        # 4) Charge (idempotent inside activity)
        self.step = "charge"
        await workflow.execute_activity(
            "charge_payment_act",
            args=[order, payment_id],
            start_to_close_timeout=SHORT,
            retry_policy=RETRY,
            task_queue=TASK_QUEUE_ORDERS,
        )

        # 5) Shipping (child workflow on its own queue)
        self.step = "shipping"
        await workflow.execute_child_workflow(
            ShippingWorkflow.run,                     # callable (registered)
            args=[order, self._address],
            id=f"ship-{order_id}",
            task_queue=TASK_QUEUE_SHIPPING,
        )

        self.step = "done"
        return "done"


@workflow.defn
class ShippingWorkflow:
    def __init__(self):
        self.step = "init"

    @workflow.query
    def status(self) -> dict:
        return {"step": self.step}

    @workflow.run
    async def run(self, order: dict, address: dict) -> str:
        self.step = "prepare"
        await workflow.execute_activity(
            "prepare_package_act",
            args=[order],
            start_to_close_timeout=SHORT,
            retry_policy=RETRY,
            task_queue=TASK_QUEUE_SHIPPING,
        )
        self.step = "dispatch"
        await workflow.execute_activity(
            "dispatch_carrier_act",
            args=[order],
            start_to_close_timeout=SHORT,
            retry_policy=RETRY,
            task_queue=TASK_QUEUE_SHIPPING,
        )
        self.step = "done"
        return "Shipped"
