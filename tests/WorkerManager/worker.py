import pika
import random
import sys
import time

from pydantic import ValidationError

from message import *
from rabbitmq import *

worker = int(sys.argv[1])
specialty = Operation(sys.argv[2]) if len(sys.argv) > 2 else None

conn, channel = connect()
queue_name = worker_queue(channel, worker)
specialist_binding(channel, worker, specialty)

channel.basic_qos(prefetch_count=1)

def on_message(ch, method, properties, body):
    try:
        question = Question.model_validate_json(body)
    except ValidationError:
        print(f"[Worker {worker}] Invalid question discarded: {body.decode()}")
        ch.basic_nack(method.delivery_tag, requeue = False)
        return
    if question.operation == Operation.DIVISION and question.b == 0:
        ch.basic_publish(
            exchange = '', routing_key = QUEUE_IMPOSSIBLE,
            body = body,
            properties = pika.BasicProperties(content_type="application/json", delivery_mode=2)
        )
        print(f"[Worker {worker}]: question {question} is impossible (division by zero) - declined")
        ch.basic_ack(method.delivery_tag)
        return
    immediate = ' (IMMEDIATE)' if properties.priority else ''
    print(f"[Worker {worker}] Accepted question {question} ({question.whom()}) {immediate}")

    time.sleep(random.uniform(5, 10))
    answer = Answer(question = question, result=question.calculate(), worker = worker)

    ch.basic_publish(
        exchange = '', routing_key = QUEUE_ANSWERS,
        body = answer.model_dump_json(),
        properties = pika.BasicProperties(content_type="application/json", delivery_mode=2)
    )
    print(f"[WORKER {worker}] sent an answer {question} = {answer.result}")
    ch.basic_ack(method.delivery_tag)

channel.basic_consume(queue=queue_name, on_message_callback=on_message)
role = f' specialist for {specialty}' if specialty else ''
print(f"WORKER {worker}{role} waiting for questions...(CTRL+C to exit)")
try:
    channel.start_consuming()
except KeyboardInterrupt:
    conn.close()