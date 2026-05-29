import asyncio
import json
import random
import time
import uuid
from typing import Dict, List, Optional, Any
from pydantic import BaseModel
import redis.asyncio as redis
from fastapi import FastAPI
from fastapi.responses import JSONResponse
from prometheus_client import Counter, Gauge, generate_latest
import uvicorn
from contextlib import asynccontextmanager
from fastapi.responses import Response

REDIS_URL = "redis://127.0.0.1:6379"
WORKER_GROUP = "workers"
MAX_RETRIES = 3
BASE_BACKOFF = 2

STREAMS = {
    "HIGH": "stream:high",
    "NORMAL": "stream:normal",
    "LOW": "stream:low",
}
RESULT_STREAM = "task_results"

completed_tasks_metric = Counter("completed_tasks_total", "Total completed tasks")
failed_tasks_metric = Counter("failed_tasks_total", "Total failed tasks")
active_workers_metric = Gauge("active_workers", "Currently active workers")
queue_size_metric = Gauge("queue_size", "Queue size", ["priority"])
processing_rate_metric = Counter("processed_tasks_total", "Processed tasks")
workers_alive = Gauge('workers_alive', 'Number of workers with recent heartbeat')

class Task(BaseModel):
    task_id: str
    name: str
    payload: dict
    priority: str = "NORMAL"
    status: str = "PENDING"
    retries: int = 0
    dependencies: Optional[List[str]] = None
    created_at: float = time.time()

class TaskRequest(BaseModel):
    task_type: str
    data: Dict[str, Any]
    priority: str = "NORMAL"
    dependencies: Optional[List[str]] = None

class DistributedTaskQueue:
    def __init__(self, redis_url: str, group_name: str = "workers", consumer_name: str = None):
        self.redis = redis.from_url(
            redis_url,
            decode_responses=True,
            socket_connect_timeout=5,
            socket_timeout=5,
            retry_on_timeout=True,
            max_connections=20
        )
        self.group = group_name
        self.consumer = consumer_name or f"worker-{uuid.uuid4().hex[:8]}"
        self.streams = STREAMS
        self.heartbeat_key = f"worker:{self.consumer}:heartbeat"

    async def init_streams(self):
        for stream in self.streams.values():
            try:
                await self.redis.xgroup_create(stream, self.group, id="$", mkstream=True)
            except redis.ResponseError:
                pass

    async def heartbeat(self):
        while True:
            try:
                await self.redis.set(self.heartbeat_key, str(time.time()), ex=15)
                await asyncio.sleep(5)
            except redis.TimeoutError:
                await asyncio.sleep(1)

    async def worker(self):
        await self.init_streams()
        active_workers_metric.inc()
        asyncio.create_task(self.heartbeat())
        print(f" Worker {self.consumer} started on {list(self.streams.values())}")

        streams = {s: ">" for s in self.streams.values()}

        while True:
            try:
                resp = await self.redis.xreadgroup(
                    self.group, self.consumer, streams, count=1, block=2000
                )
                if not resp:
                    await self.handle_pending()
                    continue

                for stream_name, messages in resp:
                    for msg_id, fields in messages:
                        await self.process_message(stream_name, msg_id, fields)

            except redis.TimeoutError:
                print(f"[{self.consumer}] Redis timeout, retrying...")
                await asyncio.sleep(1)
                continue
            except Exception as e:
                print(f"Worker error: {e}")
                await asyncio.sleep(2)

    async def submit_task(self, task: Task) -> str:
        stream = self.streams.get(task.priority.upper(), self.streams["NORMAL"])
        await self.redis.xadd(stream, {"data": task.model_dump_json()})

        await self.redis.hset(f"task:{task.task_id}", mapping={
            "status": "PENDING",
            "priority": task.priority,
            "created_at": str(time.time()),
            "dependencies": json.dumps(task.dependencies or []),
            "dependents": json.dumps([])
        })

        if task.dependencies:
            for dep_id in task.dependencies:
                await self.redis.sadd(f"dependents:{dep_id}", task.task_id)

        return task.task_id

    async def process_message(self, stream: str, msg_id: str, fields: dict):
        try:
            task = Task.model_validate_json(fields["data"])
            print(f"[{self.consumer}] Got task {task.task_id} from {stream}")

            status = await self.redis.hget(f"task:{task.task_id}", "status")
            if status in ["COMPLETED", "RUNNING"]:
                await self.redis.xack(stream, self.group, msg_id)
                return

            if task.dependencies:
                deps_status = await asyncio.gather(*[
                    self.redis.hget(f"task:{dep}", "status")
                    for dep in task.dependencies
                ])
                if "FAILED" in deps_status:
                    await self.redis.hset(f"task:{task.task_id}", "status", "FAILED")
                    await self.redis.xack(stream, self.group, msg_id)
                    await self.propagate_failure(task.task_id)
                    return
                if "PENDING" in deps_status or "RUNNING" in deps_status:
                    return

            await self.redis.hset(f"task:{task.task_id}", "status", "RUNNING")
            result = await self.process_task(task)

            await self.redis.xack(stream, self.group, msg_id)
            await self.redis.hset(f"task:{task.task_id}", mapping={
                "status": "COMPLETED",
                "result": json.dumps(result),
                "completed_at": str(time.time())
            })
            completed_tasks_metric.inc()
            await self.notify_dependents(task.task_id)

        except Exception as e:
            print(f"Failed {msg_id}: {e}")
            await self.redis.hset(f"task:{task.task_id}", "status", "FAILED")
            failed_tasks_metric.inc()
            await self.propagate_failure(task.task_id)

    async def propagate_failure(self, failed_task_id: str):
        dependents = await self.redis.smembers(f"dependents:{failed_task_id}")
        for dep_id in dependents:
            status = await self.redis.hget(f"task:{dep_id}", "status")
            if status == "PENDING":
                await self.redis.hset(f"task:{dep_id}", "status", "FAILED")
                await self.propagate_failure(dep_id)

    async def notify_dependents(self, completed_task_id: str):
        dependents = await self.redis.smembers(f"dependents:{completed_task_id}")
        for dep_id in dependents:
            deps = await self.redis.hget(f"task:{dep_id}", "dependencies")
            deps = json.loads(deps) if deps else []
            statuses = await asyncio.gather(*[
                self.redis.hget(f"task:{d}", "status") for d in deps
            ])
            if all(s == "COMPLETED" for s in statuses):
                print(f"Dependent task {dep_id} is now ready")

    async def handle_pending(self):
     for stream in self.streams.values():
        pending = await self.redis.xpending_range(stream, self.group, min="-", max="+", count=10)
        for item in pending:
            msg_id = item['message_id']
            consumer = item['consumer'] 
            idle = int(item.get('time_since_delivered', item.get('idle', 0)))
            retry_count = int(item.get('delivery_count', item.get('deliveries', 1)))
            
            if retry_count > MAX_RETRIES:
                await self.redis.xack(stream, self.group, msg_id)
                continue
            if idle > 10000 * (BASE_BACKOFF ** retry_count):
                claimed = await self.redis.xclaim(stream, self.group, self.consumer, min_idle_time=10000, message_ids=[msg_id])
                if claimed:
                    await self.process_message(stream, msg_id, claimed[0][1])
    
    async def process_task(self, task: Task):
        processing_rate_metric.inc()
        await asyncio.sleep(random.randint(1, 3))
        if random.random() < 0.2:
            raise Exception("Simulated failure")
        print(f"Finished task {task.task_id}")
        return {"output": f"processed {task.name}"}

app = FastAPI(title="Distributed Task Queue")
queue = DistributedTaskQueue(REDIS_URL)

@asynccontextmanager
async def lifespan(app: FastAPI):
    print("Starting worker...")
    worker_task = asyncio.create_task(queue.worker())
    yield
    print("Shutting down worker...")
    worker_task.cancel()
    await queue.redis.aclose()

app.router.lifespan_context = lifespan

@app.post("/tasks")
async def create_task(task_req: TaskRequest):
    task = Task(
        task_id=str(uuid.uuid4()),
        name=task_req.task_type,
        payload=task_req.data,
        priority=task_req.priority,
        dependencies=task_req.dependencies,
        created_at=time.time()
    )
    task_id = await queue.submit_task(task)
    return {"task_id": task_id, "status": "queued"}

@app.get("/")
async def dashboard():
    queue_data = {}
    for priority, stream in STREAMS.items():
        length = await queue.redis.xlen(stream)
        queue_data[priority] = length
        queue_size_metric.labels(priority=priority).set(length)
    return {"queues": queue_data, "status": "RUNNING"}

@app.get("/tasks/{task_id}")
async def get_task(task_id: str):
    data = await queue.redis.hgetall(f"task:{task_id}")
    if not data:
        return JSONResponse(status_code=404, content={"error": "Task not found"})
    return data

@app.get("/metrics")
async def metrics():
    for priority, stream in STREAMS.items():
        length = await queue.redis.xlen(stream)
        queue_size_metric.labels(priority=priority).set(length)

    keys = await queue.redis.keys("worker:*:heartbeat")
    workers_alive.set(len(keys))

    return Response(generate_latest(), media_type="text/plain")

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000)