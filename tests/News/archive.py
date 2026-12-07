from collections import deque

import pika
from pydantic import ValidationError
from messages import ArchiveResponses, News, ArchiveRequests
from rabbitmq import QUEUE_ARCHIVE, QUEUE_ARCHIVE_REQUESTS, connect

REMAINING = 10
archive: deque[News] = deque(maxlen=REMAINING)

conn, channel = connect()

def on_news(ch, method, properties, body):
    try:
        news = News.model_validate_json(body)
    except ValidationError:
        print(f"Archive: invalid news discarded: {body.decode()}")
        ch.basic_nack(method.delivery_tag)
        return
    archive.append(news)
    print(f"Archived: {news}")
    ch.basic_ack(method.delivery_tag)

def on_request(ch, method, properties, body):
    try:
        request = ArchiveRequests.model_validate_json(body)
    except ValidationError:
        print(f"Archive: invalid request discarder: {body.decode()}")
        ch.basic_nack(method.delivery_tag)
        return
    news = [v for v in archive if request.category is None or v.category == request.category]
    print(f"Request for review ({request.category or "all categories"}): sending {len(news)} news")
    ch.basic_publish(
        exchange = '', routing_key = properties.reply_to,
        body = ArchiveResponses(news = news).model_dump_json(),
        properties = pika.BasicProperties(content_type='application/json', correlation_id=properties.correlation_id)
    )
    ch.basic_acK(method.delivery_tag)

channel.basic_consume(queue=QUEUE_ARCHIVE, on_message_callback=on_news)
channel.basic_consume(queue=QUEUE_ARCHIVE_REQUESTS, on_message_callback=on_request)
print("Archive working... (CTRL + C to exit)")

try:
    channel.start_consuming()
except KeyboardInterrupt:
    conn.close()