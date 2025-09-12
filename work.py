
from __future__ import annotations
import asyncio, logging
from temporalio.client import Client
from temporalio.worker import Worker
import activities
from workflows import OrderWorkflow, ShippingWorkflow
from config import TASK_QUEUE_ORDERS, TASK_QUEUE_SHIPPING

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

async def main():
    client = await Client.connect("localhost:7233")
    print(f"🔵 Polling {TASK_QUEUE_ORDERS}")
    orders = Worker(
        client,
        task_queue=TASK_QUEUE_ORDERS,
        workflows=[OrderWorkflow],
        activities=[
            activities.receive_order_act,
            activities.validate_order_act,
            activities.charge_payment_act,
        ],
    )

    print(f"🟠 Polling {TASK_QUEUE_SHIPPING}")
    shipping = Worker(
        client,
        task_queue=TASK_QUEUE_SHIPPING,
        workflows=[ShippingWorkflow],
        activities=[activities.prepare_package_act, activities.dispatch_carrier_act],
    )

    async with orders, shipping:
        print("✅ Workers running. Ctrl+C to exit.")
        await asyncio.Event().wait()

if __name__ == "__main__":
    asyncio.run(main())
