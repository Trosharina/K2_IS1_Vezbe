from typing import Optional

import pika

from message import Operation, Question

HOST = 'localhost'
PORT = 5672
USER = 'guest'
PASSWORD = 'guest'

EXCHANGE_QUESTIONS = 'questions'
QUEUE_ANSWERS = 'answers'

EXCHANGE_RETURNS = 'returns'
QUEUE_RETURNS = 'returns'

QUEUE_IMPOSSIBLE = 'impossible'

WORKERS = [1,2,3]
QUESTION_DEADLINE = 120
MAX_PRIORITY = 9

def new_connection():
    return pika.BlockingConnection(
        pika.ConnectionParameters(HOST, PORT, credentials=pika.PlainCredentials(USER, PASSWORD))
    )

def connect():
    conn = new_connection()
    channel = conn.channel()
    channel.exchange_declare(exchange=EXCHANGE_QUESTIONS, exchange_type='headers', durable=True)
    channel.queue_declare(queue=QUEUE_ANSWERS, durable=True)
    channel.exchange_declare(exchange=EXCHANGE_RETURNS, exchange_type='fanout', durable=True)
    channel.queue_declare(queue=QUEUE_RETURNS, durable=True)
    channel.queue_bind(queue=QUEUE_RETURNS, exchange=EXCHANGE_RETURNS)
    channel.queue_declare(queue = QUEUE_IMPOSSIBLE, durable=True)
    return conn, channel

def worker_queue(channel, worker:int):
    queue_name = f"worker - {worker}"
    channel.queue_declare(queue = queue_name, durable = True, arguments = {
        'x-max-priority': MAX_PRIORITY,
        'x-message-ttl': QUESTION_DEADLINE * 1000,
        'x-dead-letter-exchange': EXCHANGE_RETURNS
    })
    channel.queue_bind(queue = queue_name, exchange = EXCHANGE_QUESTIONS, arguments = {'x-match': 'all', 'worker': worker})
    return queue_name

def specialist_binding(channel, worker:int, specialty: Optional[Operation]):
    queue_name = f'worker - {worker}'
    for op in Operation:
        condition = {'x-match': 'any', 'worker': worker, 'specialist': str(op)}
        if op == specialty:
            channel.queue_bind(queue = queue_name, exchange = EXCHANGE_QUESTIONS, arguments = condition)
        else:
            channel.queue_unbind(queue = queue_name, exchange = EXCHANGE_QUESTIONS, arguments = condition)

def send_question(channel, question:Question):
    if question.worker is not None:
        headers = {'worker': question.worker}
    else:
        headers = {'specialist':str(question.operation)}
    channel.basic_publish(
        exchange = EXCHANGE_QUESTIONS,
        routing_key = '',
        body = question.model_dump_json(),
        properties = pika.BasicProperties(
            content_type="application/json",
            delivery_mode=2,
            headers = headers,
            priority=MAX_PRIORITY if question.operation == Operation.MULTIPLICATION else 0
        ),
        mandatory = True
    )
