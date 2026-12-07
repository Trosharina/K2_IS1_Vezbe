import sys
import time
import pika

from pydantic import ValidationError
from message import *
from rabbitmq import connect, station_queue

station = Station(sys.argv[1])
name = sys.argv[2] if len(sys.argv) > 2 else 'Cook'

conn, channel = connect()

channel.basic_qos(prefetch_count=1)

def on_message(ch, method, properties, body):
    try:
        entry = Entry.model_validate_json(body)
    except ValidationError:
        print(f"[{name}] Invalid entry discarded: {body.decode()}")
        ch.basic_nack(method.delivery_tag, requeue = False)
        return
    vip = ' (VIP)' if properties.priority else ''
    print(f"[{name}] Preparing {entry.meal} for table {entry.table}{vip}")

    _, duration = MENU[entry.meal]
    time.sleep(duration)

    prep = PrepMeal(table = entry.table, meal = entry.meal, cook = name)
    ch.basic_publish(
        exchange = '', routing_key = properties.reply_to,
        body = prep.model_dump_json(),
        properties = pika.BasicProperties(
            content_type='application/json', correlation_id=properties.correlation_id
        )
    )
    print(f"[{name}] Prepared: {entry.meal} for table {entry.table}")

    ch.basic_ack(method.delivery_tag)

channel.basic_consume(queue=station_queue(station), on_message_callback=on_message)
print(f"{name} awaitng orders on station {station}... (CTRL + C to exit)")

try:
    channel.start_consuming()
except KeyboardInterrupt:
    conn.close()