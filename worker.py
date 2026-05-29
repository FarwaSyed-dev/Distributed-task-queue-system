import asyncio
import os
import json
import redis.asyncio as redis
from redis.exceptions import TimeoutError, ConnectionError

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379")
STREAM_NAME = "task-stream"
GROUP_NAME = "task-group"
CONSUMER_NAME = os.getenv("HOSTNAME", "worker-1")

async def process_task(task_data: dict):
    print(f"[{CONSUMER_NAME}] Processing task: {task_data}")
    await asyncio.sleep(1)
    print(f"[{CONSUMER_NAME}] Task completed")

async def main():
    redis_client = redis.from_url(REDIS_URL, decode_responses=False)
    
    try:
        await redis_client.xgroup_create(STREAM_NAME, GROUP_NAME, id="0", mkstream=True)
        print(f"Created consumer group {GROUP_NAME}")
    except Exception:
        print(f"Consumer group {GROUP_NAME} already exists")
    
    print(f"[{CONSUMER_NAME}] Worker started, waiting for tasks...")
    
    while True:
        try:
          
            messages = await redis_client.xreadgroup(
                GROUP_NAME, 
                CONSUMER_NAME, 
                {STREAM_NAME: ">"}, 
                count=1, 
                block=5000
            )
            
            if messages:  
                for stream, entries in messages:
                    for message_id, fields in entries:
                        data = {k.decode(): v.decode() for k, v in fields.items()}
                        try:
                            task_data = json.loads(data.get("data", "{}"))
                            await process_task(task_data)
                            await redis_client.xack(STREAM_NAME, GROUP_NAME, message_id)
                        except Exception as e:
                            print(f"[{CONSUMER_NAME}] Error: {e}")
                        
        except TimeoutError:
            pass  
        except ConnectionError as e:
            print(f"[{CONSUMER_NAME}] Redis connection error: {e}")
            await asyncio.sleep(2)

if __name__ == "__main__":
    asyncio.run(main())