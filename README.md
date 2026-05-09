# Notification System Mini Project

This mini project shows how a notification platform can send Email, SMS, and Push notifications with retry support, dead-letter handling, and simple API endpoints using `FastAPI`.

The code is intentionally kept in one file, [main.py](/Users/saurabhyadav/Desktop/notification-system-mini-proj/main.py), so it is easy to explain during presentation and viva.

## 1. Understanding the Real-World Problem

In real applications, notifications are not just simple messages. A single user action can create many notifications at the same time. For example, when a customer places an order, the system may send:

- an email invoice
- an SMS confirmation
- a push notification inside the mobile app

The challenge is that these channels behave differently. Email may be slow, SMS gateways may fail for a few seconds, and push systems may suddenly receive a very high number of requests. If the application sends everything directly in one step, the whole user flow can become slow or fail completely.

That is why real systems use queues, workers, retries, and monitoring. The main application accepts the request quickly, stores the event, and lets background workers deliver the message reliably.

## 2. Real-World Analogy

Think of this system like a courier company.

The customer gives one delivery request at the front desk. The front desk does not personally deliver every parcel. Instead, it writes the parcel details, places them into the correct dispatch line, and workers pick them up one by one.

If one truck is full, more trucks are added. If a delivery fails because the house was locked, the parcel is sent again later. If repeated attempts fail, the parcel is moved to a special holding area for manual review.

In this project:

- the API is the front desk
- Kafka is the dispatch belt
- workers are the delivery staff
- retry topics act like re-delivery scheduling
- dead-letter storage acts like the holding area for failed parcels

## 3. High Level Design

The High Level Design explains the major building blocks and how data flows between them.

At this level, the goal is to show how the system behaves under normal traffic, high traffic, and failure conditions without focusing on code details.

### HLD Diagram

```mermaid
flowchart LR
    subgraph Clients["Clients"]
        WEB["Web App"]
        APP["Mobile App"]
        ADMIN["Admin Panel"]
        ORDER["Order Service"]
    end

    subgraph Entry["Entry Layer"]
        LB["Load Balancer"]
        API["FastAPI Notification API"]
        RL["Rate Limiter"]
        AUTH["Auth / Validation"]
    end

    subgraph Core["Core Services"]
        PREF["User Preference Service"]
        TMPL["Template Service"]
        STATUS["Status Store"]
    end

    subgraph Kafka["Kafka Cluster"]
        ING["Topic: incoming_notifications"]
        CLASSIFY["Type and Priority Classifier"]
        EMAILQ["Topic: email_queue (partitions)"]
        SMSQ["Topic: sms_queue (partitions)"]
        PUSHQ["Topic: push_queue (partitions)"]
        RETRYQ["Topic: retry_queue"]
        DLQ["Topic: dead_letter_queue"]
    end

    subgraph Workers["Consumer Groups"]
        ROUTER["Routing Consumer"]
        EW1["Email Worker 1..N"]
        SW1["SMS Worker 1..N"]
        PW1["Push Worker 1..N"]
        RETRY["Retry Scheduler"]
    end

    subgraph Providers["External Providers"]
        ESP["Email Provider"]
        SMPP["SMS Gateway"]
        FCM["Push Provider"]
    end

    subgraph Ops["Operations"]
        LOG["Central Logs"]
        MET["Metrics and Alerts"]
        LAG["Consumer Lag Monitor"]
        SCALE["Auto Scaling"]
    end

    WEB --> LB
    APP --> LB
    ADMIN --> LB
    ORDER --> LB

    LB --> API
    API --> RL
    RL --> AUTH
    AUTH --> PREF
    AUTH --> TMPL
    AUTH --> STATUS
    AUTH --> ING

    ING --> CLASSIFY
    CLASSIFY --> ROUTER
    ROUTER --> EMAILQ
    ROUTER --> SMSQ
    ROUTER --> PUSHQ

    EMAILQ --> EW1
    SMSQ --> SW1
    PUSHQ --> PW1

    EW1 --> ESP
    SW1 --> SMPP
    PW1 --> FCM

    EW1 --> STATUS
    SW1 --> STATUS
    PW1 --> STATUS

    EW1 --> RETRYQ
    SW1 --> RETRYQ
    PW1 --> RETRYQ

    RETRYQ --> RETRY
    RETRY --> EMAILQ
    RETRY --> SMSQ
    RETRY --> PUSHQ
    RETRY --> DLQ

    DLQ --> STATUS

    API --> LOG
    ROUTER --> LOG
    EW1 --> LOG
    SW1 --> LOG
    PW1 --> LOG
    RETRY --> LOG

    API --> MET
    EW1 --> MET
    SW1 --> MET
    PW1 --> MET
    RETRY --> MET

    EMAILQ --> LAG
    SMSQ --> LAG
    PUSHQ --> LAG
    RETRYQ --> LAG
    MET --> SCALE
    LAG --> SCALE
    SCALE --> EW1
    SCALE --> SW1
    SCALE --> PW1
```

### HLD Short Explanation

- Clients send notification requests through the API.
- The API validates the request, checks user preferences, applies templates, and publishes the event to Kafka.
- A classifier and routing consumer separate mixed traffic into channel-specific queues such as email, SMS, and push.
- Dedicated worker groups consume their own queues, which makes the system easier to scale independently.
- Failed deliveries are sent to the retry queue and then scheduled again.
- Messages that still fail after the retry limit are moved to the dead-letter queue.
- Metrics and queue lag help the system decide when more worker instances are needed during heavy traffic.

### How The System Handles Load

If many push notifications arrive at once, the `push_queue` grows. That queue is consumed by a push worker group, so new worker instances can be added without affecting email or SMS processing.

If email traffic is low but push traffic is extremely high, only the push workers need scaling. This is one of the main advantages of separating queues by notification type.

Kafka also helps because it stores messages durably. Even if workers are temporarily busy, messages remain in the queue instead of being lost.

### How Mixed Notification Types Are Handled Together

One user request may contain multiple channels. The router converts that single request into separate channel tasks:

- one task for email
- one task for SMS
- one task for push

These tasks go to different queues, which means all three can move independently. Email can succeed immediately, SMS can retry later, and push can fail into dead-letter storage, all for the same original notification.

The system can also receive different business notification categories at the same time, such as:

- OTP notifications
- transactional order updates
- promotional campaigns

In a larger production system, the classifier can use this information to assign queue priority, partition keys, and worker limits so urgent notifications like OTP messages are not delayed by bulk promotional traffic.

## 4. Low Level Design

The Low Level Design explains the internal logic more closely. Here we focus on the request model, task structure, retry logic, and class behavior used in the demo code.

### LLD Diagram

```mermaid
flowchart TD
    A["POST /notifications"] --> B["NotificationInput"]
    B --> C["NotificationService.submit_notification()"]
    C --> D["Create one DeliveryTask per channel"]
    D --> E["Create DeliveryRecord"]
    E --> F["KafkaBroker.publish('notifications')"]

    G["POST /process"] --> H["NotificationService.process_all()"]
    H --> I["process_once()"]
    I --> J["release_due_retries()"]
    J --> K["KafkaBroker.consume('notifications')"]
    K --> L["DeliveryTask"]
    L --> M["ChannelProvider.send()"]

    M -->|"Success"| N["Update DeliveryRecord status = delivered"]
    M -->|"Temporary failure"| O["RetryManager.retry_delay()"]
    O --> P["Publish to retry topic with next attempt"]
    M -->|"Final failure"| Q["Publish to dead_letter topic"]

    P --> J
    N --> R["GET /status"]
    Q --> R
```

### LLD Short Explanation

- `NotificationInput` represents the incoming API payload.
- `DeliveryTask` is the internal unit of work created for each channel.
- `DeliveryRecord` stores status, attempts, and event history.
- `KafkaBroker` is a simplified in-memory Kafka model used for the demo.
- `ChannelProvider` simulates delivery success, temporary failure, or permanent failure.
- `RetryManager` decides how long to wait before the next retry.
- `NotificationService` controls the full flow from intake to retry to dead-letter.

## 5. Important Code Explanation

This section explains only the important parts of the code.

### `Channel` and `NotificationInput`

These define the allowed notification types and the API request format. They keep input clean and make the API easier to validate.

### `DeliveryTask`

This is the most important internal model. The moment one request comes in, the system turns it into separate tasks for each channel. That is what makes parallel processing possible.

### `KafkaBroker`

The real system design uses Kafka, so the demo keeps a simple class with three topics:

- `notifications`
- `retry`
- `dead_letter`

This helps explain queue-based processing without needing a real Kafka installation.

### `ChannelProvider`

This class simulates external providers. In a production project, this is where actual email APIs, SMS gateways, or push services would be called.

For the demo, planned failures are added on purpose so retry and dead-letter behavior can be shown clearly.

### `RetryManager`

This class contains the retry policy. Right now it uses exponential backoff:

- attempt 1 retry waits `2` seconds
- attempt 2 retry waits `4` seconds

This is important because real systems should not retry failed messages continuously without any delay.

### `NotificationService`

This is the core of the application.

Important methods:

- `submit_notification()` accepts the request, creates channel tasks, creates delivery records, and pushes tasks into the queue.
- `process_once()` picks one task, sends it to the right provider, and decides success, retry, or dead-letter.
- `process_all()` runs processing until there is nothing left to consume.
- `_release_due_retries()` moves retry tasks back to the main queue once their scheduled time is reached.

## 6. API Endpoints

- `POST /notifications`
  Accepts a new notification request.
- `POST /process`
  Processes queued and retry-ready notifications.
- `POST /demo/load`
  Loads sample notifications.
- `POST /demo/run`
  Loads sample notifications and processes the full flow.
- `POST /reset`
  Clears in-memory state and resets the demo.
- `GET /status`
  Shows records, queue contents, and current clock value.

## 7. Sample Demo Cases

The demo contains three useful cases:

- `notif-1001` email fails once and then succeeds
- `notif-1002` SMS fails twice and then succeeds
- `notif-1002` push keeps failing and goes to the dead-letter queue

These three cases are enough to demonstrate success flow, retry flow, and final failure flow in a very small codebase.

## 8. How To Run

Install dependencies:

```bash
pip install fastapi uvicorn
```

If you are using the local project virtual environment:

```bash
.venv/bin/uvicorn main:app --reload
```

Or with a normal environment:

```bash
uvicorn main:app --reload
```

Open:

- [http://127.0.0.1:8000/docs](http://127.0.0.1:8000/docs)

## 9. Conclusion

- The project shows why queue-based design is important for notification systems.
- Kafka helps absorb high traffic and separate mixed notification workloads.
- Independent worker groups make scaling easier for email, SMS, and push traffic.
- Retry and dead-letter handling improve reliability.
- A simple FastAPI demo is enough to explain the core idea clearly.

This mini project stays simple in code, but the design thinking behind it is close to what real production systems use. That makes it a good submission because it is easy to present, easy to run, and strong from a system design point of view.
