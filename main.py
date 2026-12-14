import asyncio
import json
import time
from contextlib import asynccontextmanager, suppress
from fastapi import FastAPI
from fastapi.responses import StreamingResponse

states = ['received', 'cooking', 'ready']
orders = [dict(status='received', changed=time.time(), version=0) for _ in range(50)]

async def simulate():
    while True:
        await asyncio.sleep(5)
        for order in orders:
            order.update(status=states[(states.index(order['status'])+1)%3],
                         changed=time.time(), version=order['version']+1)

@asynccontextmanager
async def lifespan(app):
    task = asyncio.create_task(simulate())
    yield
    task.cancel()
    with suppress(asyncio.CancelledError):
        await task

app = FastAPI(lifespan=lifespan)

@app.get('/status')
async def status(order_id: int = 0):
    return orders[order_id % 50]

@app.get('/stream')
async def stream(order_id: int = 0):
    async def events():
        last = -1
        while True:
            order = orders[order_id % 50]
            if order['version'] != last:
                last = order['version']
                yield 'data: ' + json.dumps(order) + '\n\n'
            await asyncio.sleep(0.1)
    return StreamingResponse(events(), media_type='text/event-stream')