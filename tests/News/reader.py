import sys
import time

from pydantic import ValidationError
from messages import News
from rabbitmq import EXCHANGE, connect

name = sys.argv[1] if len(sys.argv) > 1 else 'Reader'

conn, channel = connect()

queue_name = channel.queue_declare(queue='', exclusive=True).method.queue
channel.queue_bind(queue=queue_name, exchange=EXCHANGE, routing_key='#')

def on_message(ch, method, properties, body):
    try:
        news = News.model_validate_json(body)
    except ValidationError:
        print(f"{name}: invalid news discarded: {body.decode()}")
        ch.basic_nack(method.delivery_tag)
        return
    time.sleep(2)
    print(f'{name} read: {news}')

channel.basic_consume(queue=queue_name, on_message_callback=on_message, auto_ack=True)
print(f"{name} waiting for news...(CTRL + C to exit)")

try:
    channel.start_consuming()
except KeyboardInterrupt:
    conn.close()