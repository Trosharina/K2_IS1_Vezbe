from pydantic import ValidationError
from messages import News
from rabbitmq import QUEUE_TABLE, connect

conn, channel = connect()

def on_message(ch, method, properties, body):
    try:
        news = News.model_validate_json(body)
    except ValidationError:
        print(f"Table: invalid news discarded: {body.decode()}")
        ch.basic_nack(method.delivery_tag)
        return
    print(f"Table: {news}")
    ch.basic_ack(method.delivery_tag)


channel.basic_consume(queue=QUEUE_TABLE, on_message_callback=on_message)
print("Announcement table awaiting announments...(CTRL + C to exit)")

try:
    channel.start_consuming()
except KeyboardInterrupt:
    conn.close()