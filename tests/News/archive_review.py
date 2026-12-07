import sys
import uuid
import pika

from pydantic import ValidationError
from messages import *
from rabbitmq import QUEUE_ARCHIVE_REQUESTS, connect

category = Category(sys.argv[1]) if len(sys.argv) > 1 else None

RESPONSE_DEADLINE = 5

conn, channel = connect()

reply_queue = channel.queue_declare(queue='', exclusive=True).method.queue
mark = str(uuid.uuid4())

channel.basic_publish(
    exchange='', routing_key=QUEUE_ARCHIVE_REQUESTS,
    body = ArchiveRequests(category=category).model_dump_json(),
    properties=pika.BasicProperties(
        content_type="application/json",
        reply_to = reply_queue,
        correlation_id=mark,
        expiration=str(RESPONSE_DEADLINE * 1000)
    )
)

for method, properties, body in channel.consume(queue = reply_queue, auto_ack=True, inactivity_timeout=RESPONSE_DEADLINE):
    if method is None:
        print("Archive is not responding")
        break
    if properties.correlation_id != mark:
        continue
    try:
        response = ArchiveResponses.model_validate_json(body)
    except ValidationError:
        print(f"Invalid response from archve: {body.decode()}")
        break
    print(f'Archive ({category or "all categories"}): {len(response.news)} news')
    for news in response.news:
        print(f" {news}")
    break

channel.cancel()
conn.close()