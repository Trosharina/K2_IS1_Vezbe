import pika

from pydantic import ValidationError
from message import Response, Call
from rabbitmq import QUEUE_MISSED, CALL_DEADLINE, connect

conn, channel = connect()

def on_message(ch, method, properties, body):
    try:
        call = Call.model_validate_json(body)
    except ValidationError:
        print(f"Invalid response discarded: {body.decode()}")
        ch.basic_nack(method.delivery_tag, requeue = False)
        return
    print(f"Missed call: {call.customer}, {call.adress}"
          f"No driver picked up for {CALL_DEADLINE} s")
    ch.basic_publish(
        exchange = '', routing_key = properties.reply_to,
        body = Response().model_dump_json(),
        properties = pika.BasicProperties(content_type='application/json', correlation_id=properties.correlation_id)
    )
    ch.basic_ack(method.delivery_tag)

channel.basic_consume(queue=QUEUE_MISSED, on_message_callback=on_message)
print("Dispatcher awaiting calls...(CTRL+C to exit)")

try:
    channel.start_consuming()
except KeyboardInterrupt:
    conn.close()