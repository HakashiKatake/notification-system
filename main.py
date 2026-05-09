from enum import Enum
from typing import Dict, List

from fastapi import FastAPI
from pydantic import BaseModel, Field


class Channel(str, Enum):
    EMAIL = "email"
    SMS = "sms"
    PUSH = "push"


class NotificationInput(BaseModel):
    notification_id: str
    user_id: str
    subject: str
    message: str
    channels: List[Channel]


class DeliveryTask(BaseModel):
    notification_id: str
    user_id: str
    subject: str
    message: str
    channel: Channel
    attempt: int = 1
    available_at: int = 0

    def key(self) -> str:
        return f"{self.notification_id}:{self.channel.value}"


class DeliveryRecord(BaseModel):
    notification_id: str
    channel: Channel
    status: str = "pending"
    attempts: int = 0
    history: List[str] = Field(default_factory=list)


class ProviderError(Exception):
    pass


class ChannelProvider:
    def __init__(self, name: str, planned_failures: Dict[str, int] | None = None):
        self.name = name
        self.planned_failures = planned_failures or {}

    def send(self, task: DeliveryTask) -> str:
        remaining_failures = self.planned_failures.get(task.key(), 0)

        if remaining_failures == -1:
            raise ProviderError(f"{self.name} provider failed permanently")

        if remaining_failures > 0:
            self.planned_failures[task.key()] = remaining_failures - 1
            raise ProviderError(f"{self.name} provider failed temporarily")

        return f"{self.name} delivery successful"


class KafkaBroker:
    def __init__(self):
        self.topics = {
            "notifications": [],
            "retry": [],
            "dead_letter": [],
        }

    def publish(self, topic: str, message: dict) -> None:
        self.topics[topic].append(message)

    def consume(self, topic: str) -> dict | None:
        if not self.topics[topic]:
            return None
        return self.topics[topic].pop(0)

    def clear(self) -> None:
        for topic in self.topics:
            self.topics[topic] = []


class RetryManager:
    def __init__(self, max_attempts: int = 3):
        self.max_attempts = max_attempts

    def retry_delay(self, attempt: int) -> int:
        return 2**attempt


class NotificationService:
    def __init__(self):
        self.broker = KafkaBroker()
        self.retry_manager = RetryManager(max_attempts=3)
        self.clock = 0
        self.records: Dict[str, DeliveryRecord] = {}
        self.providers = {
            Channel.EMAIL: ChannelProvider(
                "email",
                planned_failures={"notif-1001:email": 1},
            ),
            Channel.SMS: ChannelProvider(
                "sms",
                planned_failures={"notif-1002:sms": 2},
            ),
            Channel.PUSH: ChannelProvider(
                "push",
                planned_failures={"notif-1002:push": -1},
            ),
        }

    def submit_notification(self, data: NotificationInput) -> dict:
        for channel in data.channels:
            task = DeliveryTask(
                notification_id=data.notification_id,
                user_id=data.user_id,
                subject=data.subject,
                message=data.message,
                channel=channel,
            )
            record = DeliveryRecord(
                notification_id=data.notification_id,
                channel=channel,
            )
            self.records[task.key()] = record
            self._log(record, f"t={self.clock}s task created for {channel.value}")
            self.broker.publish("notifications", task.model_dump())

        return {
            "message": "Notification accepted",
            "notification_id": data.notification_id,
            "channels": [channel.value for channel in data.channels],
        }

    def process_once(self) -> dict:
        self._release_due_retries()

        task_data = self.broker.consume("notifications")
        if not task_data and self.broker.topics["retry"]:
            self.clock = min(item["available_at"] for item in self.broker.topics["retry"])
            self._release_due_retries()
            task_data = self.broker.consume("notifications")

        if not task_data:
            return {"processed": False, "message": "No tasks available"}

        task = DeliveryTask(**task_data)
        record = self.records[task.key()]
        record.attempts += 1
        self._log(record, f"t={self.clock}s attempt {task.attempt} started")

        try:
            result = self.providers[task.channel].send(task)
            record.status = "delivered"
            self._log(record, f"t={self.clock}s success: {result}")
            return {
                "processed": True,
                "task": task.key(),
                "status": "delivered",
            }
        except ProviderError as error:
            self._log(record, f"t={self.clock}s failure: {error}")

            if task.attempt >= self.retry_manager.max_attempts:
                record.status = "dead_letter"
                self._log(record, f"t={self.clock}s moved to dead-letter topic")
                self.broker.publish("dead_letter", task.model_dump())
                return {
                    "processed": True,
                    "task": task.key(),
                    "status": "dead_letter",
                }

            delay = self.retry_manager.retry_delay(task.attempt)
            retry_task = task.model_copy(
                update={
                    "attempt": task.attempt + 1,
                    "available_at": self.clock + delay,
                }
            )
            self._log(record, f"t={self.clock}s retry scheduled after {delay}s")
            self.broker.publish("retry", retry_task.model_dump())
            return {
                "processed": True,
                "task": task.key(),
                "status": "retry_scheduled",
            }

    def process_all(self) -> dict:
        steps = []
        while True:
            result = self.process_once()
            if not result["processed"]:
                break
            steps.append(result)

        return {
            "processed_steps": len(steps),
            "results": steps,
            "clock": self.clock,
        }

    def _release_due_retries(self) -> None:
        due = []
        future = []

        for task_data in self.broker.topics["retry"]:
            if task_data["available_at"] <= self.clock:
                due.append(task_data)
            else:
                future.append(task_data)

        self.broker.topics["retry"] = future

        for task_data in due:
            self.broker.publish("notifications", task_data)

    def _log(self, record: DeliveryRecord, message: str) -> None:
        record.history.append(message)

    def reset(self) -> dict:
        self.clock = 0
        self.records = {}
        self.broker.clear()
        self.providers = {
            Channel.EMAIL: ChannelProvider(
                "email",
                planned_failures={"notif-1001:email": 1},
            ),
            Channel.SMS: ChannelProvider(
                "sms",
                planned_failures={"notif-1002:sms": 2},
            ),
            Channel.PUSH: ChannelProvider(
                "push",
                planned_failures={"notif-1002:push": -1},
            ),
        }
        return {"message": "Service reset"}

    def load_demo_data(self) -> dict:
        self.reset()

        samples = [
            NotificationInput(
                notification_id="notif-1001",
                user_id="user-1",
                subject="Welcome",
                message="Your account has been created.",
                channels=[Channel.EMAIL, Channel.SMS],
            ),
            NotificationInput(
                notification_id="notif-1002",
                user_id="user-2",
                subject="Payment Reminder",
                message="Your payment is due tomorrow.",
                channels=[Channel.SMS, Channel.PUSH],
            ),
            NotificationInput(
                notification_id="notif-1003",
                user_id="user-3",
                subject="Flash Sale",
                message="Open the app for a new offer.",
                channels=[Channel.PUSH],
            ),
        ]

        for sample in samples:
            self.submit_notification(sample)

        return {"message": "Demo data loaded", "count": len(samples)}

    def status(self) -> dict:
        return {
            "clock": self.clock,
            "records": {key: record.model_dump() for key, record in self.records.items()},
            "topics": self.broker.topics,
        }


app = FastAPI(title="Notification System Demo")
service = NotificationService()


@app.get("/")
def home() -> dict:
    return {
        "message": "Notification System Demo is running",
        "docs": "/docs",
    }


@app.post("/notifications")
def create_notification(data: NotificationInput) -> dict:
    return service.submit_notification(data)


@app.post("/process")
def process_notifications() -> dict:
    return service.process_all()


@app.post("/demo/load")
def load_demo() -> dict:
    return service.load_demo_data()


@app.post("/demo/run")
def run_demo() -> dict:
    service.load_demo_data()
    result = service.process_all()
    return {
        "message": "Demo completed",
        "summary": result,
        "status": service.status(),
    }


@app.post("/reset")
def reset_service() -> dict:
    return service.reset()


@app.get("/status")
def get_status() -> dict:
    return service.status()
