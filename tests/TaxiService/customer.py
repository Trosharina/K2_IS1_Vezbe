import sys
import uuid
import pika

from pydantic import ValidationError
from message import Response, Call
from rabbitmq import QUEUE_CALLS, CALL_DEADLINE , new_connection

name = sys.argv[1] if len(sys.argv) > 1 else 'Customer'
adress = ' '.join(sys.argv[2:]) if len(sys.argv) > 2 else 'Bulevar Kralja Aleksandra 73'

conn = new_connection()
channel = conn.channel()

reply_queue = channel.queue_declare(queue='', exclusive=True).method.queue
mark = str(uuid.uuid4())

call = Call(customer = name, adress= adress)
channel.confirm_delivery()
try:
    channel.basic_publish(
        exchange='', routing_key=QUEUE_CALLS,
        body = call.model_dump_json(),
        properties=pika.BasicProperties(
            content_type='application/json',
            delivery_mode=2,
            reply_to=reply_queue,
            correlation_id=mark
        ), mandatory=True
    )
except pika.exceptions.UnroutableError:
    print("Taxi service is not working, no active call queues")
    conn.close()
    sys.exit(1)

print(f"{name}: call accepted ({adress}), awaiting response...")
for method, properties, body in channel.consume(queue=reply_queue, auto_ack=True,
                                                inactivity_timeout=CALL_DEADLINE + 10):
    if method is None:
        print(f"{name}: Service is not responding")
        break
    if properties.correlation_id != mark:
        continue
    try:
        print(print(f"{name}: {Response.model_validate_json(body)}"))
    except ValidationError:
        print(f"{name}: invalid response: {body.decode()}")
    break

channel.cancel()
conn.close()