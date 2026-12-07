import sys
import random
import pika

from pydantic import ValidationError
from message import *
from rabbitmq import EXCHANGE_KITCHEN, MAX_PRIORITY, connect

name = sys.argv[1] if len(sys.argv) > 1 else 'Server'

TABLES = range(1,11)
VIP_TABLES = {1, 2}

conn, channel = connect()

reply_queue = channel.queue_declare(queue='', exclusive=True).method.queue

counter = 0
open: dict[str, tuple[int, list[Meal]]] = {}

def receive_order():
    global counter
    counter += 1
    mark = f'{name}-{counter}'
    table = random.choice(TABLES)
    meal = random.choices(list(Meal), k = random.randint(1, 3))
    priority = MAX_PRIORITY if table in VIP_TABLES else 0
    open[mark] = (table, list(meal))

    vip = ' (VIP)' if priority else ''
    print(f"[{name}] Order {mark}, table {table}{vip}: " + ', '.join(meal))
    for m in meal:
        station, _ = MENU[m]
        channel.basic_publish(
            exchange=EXCHANGE_KITCHEN, routing_key=str(station),
            body=Entry(table = table, meal = m).model_dump_json(),
            properties = pika.BasicProperties(
                content_type='application/json',
                delivery_mode=2,
                reply_to=reply_queue,
                correlation_id=mark,
                priority=priority
            )
        )
    schedule_order()

def schedule_order():
    conn.call_later(random.randint(8, 12), receive_order)

def on_message(ch, method, properties, body):
    try:
        prep = PrepMeal.model_validate_json(body)
    except ValidationError:
        print(f"[{name}] Invalid message discarded: {body.decode()}")
        return
    mark = properties.correlation_id
    if mark not in open or prep.meal not in open[mark][1]:
        print(f"[{name}] Meal prepared for an unknown order {mark}: {prep.meal}")
        return

    table, remaining = open[mark]
    remaining.remove(prep.meal)
    print(f"[{name}] Prepared: {prep.meal} for table {table} (cook {prep.cook})")
    if not remaining:
        del open[mark]
        print(f"[{name}] Order {mark} prepared, deliver to table {table}")

channel.basic_consume(queue=reply_queue, on_message_callback=on_message, auto_ack=True)
schedule_order()
print(f"{name} awaiting orders...(CTLR+C to exit)")

try:
    channel.start_consuming()
except KeyboardInterrupt:
    conn.close()