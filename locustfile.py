import os
import json
import random
import time
from locust import HttpUser, task, constant

class OrderUser(HttpUser):
    wait_time = constant(2)

    def on_start(self):
        self.order_id = random.randrange(50)
        self.last = None

    def record(self, data):
        if self.last is not None and data['version'] != self.last:
            delay = (time.time() - data['changed']) * 1000
            self.environment.events.request.fire(request_type='EVENT',
                name='update staleness', response_time=delay,
                response_length=0, exception=None if delay <= 3000 else Exception('Late update'))
        self.last = data['version']

    @task
    def check(self):
        if os.getenv('VARIANT', 'poll') == 'poll':
            with self.client.get('/status', params={'order_id': self.order_id}, catch_response=True) as response:
                if response.ok:
                    self.record(response.json())
        else:
            with self.client.get('/stream', params={'order_id': self.order_id}, stream=True, timeout=10, catch_response=True) as response:
                if not response.ok:
                    return
                started = time.monotonic()
                try:
                    for line in response.iter_lines(chunk_size=1):
                        if line.startswith(b'data: '):
                            self.record(json.loads(line[6:]))
                        if time.monotonic() - started >= 20:
                            break
                except Exception as error:
                    response.failure(str(error))
                finally:
                    response.close()