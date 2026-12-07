import sys

from pydantic import ValidationError
from messages import Category, News
from rabbitmq import connect, client_queue

category = Category(sys.argv[1])

conn, channel = connect()
queue_name = client_queue(category)

def on_message(ch, method, properties, body):
    try:
        news = News.model_validate_json(body)
    except ValidationError:
        print(f"Client {category}: invalid news discarded: {body.decode()}")
        ch.basic_nack(method.delivery_tag, requeue = False)
        return
    print(f'Client {category}: {news}')
    ch.basic_ack(method.delivery_tag)

channel.basic_consume(queue=queue_name, on_message_callback=on_message)
print(f"Client {category} is awaiting news...(CTRL+C to exit)")

try:
    channel.start_consuming()
except KeyboardInterrupt:
    conn.close()