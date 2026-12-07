import sys
import time

from pydantic import ValidationError
from messages import News
from rabbitmq import QUEUE_PORTAL, connect

name = sys.argv[1] if len(sys.argv) > 1 else 'Portal'

conn, channel = connect()

channel.basic_qos(prefetch_count=1)

def on_message(ch, method, properties, body):
    try:
        news = News.model_validate_json(body)
    except ValidationError:
        print(f"{name}: invalid news discarded: {body.decode()}")
        ch.basic_nack(method.delivery_tag)
        return
    time.sleep(3)
    print(f"{name} showed {news}")
    ch.basic_ack(method.delivery_tag)

channel.basic_consume(queue=QUEUE_PORTAL, on_message_callback=on_message)
print(f"{name} awaiting news...(CTRL+C to exit)")

try:
    channel.start_consuming()
except KeyboardInterrupt:
    conn.close()