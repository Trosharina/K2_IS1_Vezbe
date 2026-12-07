import random
import sys
import pika

from pydantic import ValidationError
from message import Response, Call
from rabbitmq import QUEUE_CALLS, connect

name = sys.argv[1] if len(sys.argv) > 1 else 'Driver'

conn, channel = connect()
channel.basic_qos(prefetch_count=1)

def takeover_call():
    for method, properties, body in channel.consume(queue=QUEUE_CALLS, inactivity_timeout=10):
        if method is not None:
            break
        print(f"[{name}] free, no calls")

    channel.cancel()
    return method, properties, body

print(f"{name} awaiting calls...(CTRL+C to exit)")
try:
    while True:
        method, properties, body = takeover_call()
        try:
            call = Call.model_validate_json(body)
        except ValidationError:
            print(f"[{name}] Invalid call discarded: {body.decode()}")
            channel.basic_nack(method.delivery_tag, requeue=False)
            continue
        minute = random.randint(2, 10)
        channel.basic_publish(
            exchange='', routing_key=properties.reply_to,
            body=Response(driver = name, minute = minute).model_dump_json(),
            properties=pika.BasicProperties(content_type='application/json', correlation_id=properties.correlation_id)
        )
        channel.basic_ack(method.delivery_tag)
        print(f'[{name}] Picked up a call: {call.customer} to {call.adress} -> arriving in {minute} min')
        conn.sleep(random.uniform(10, 30))
        print(f"[{name}] Drive finished")
except KeyboardInterrupt:
    conn.close()
