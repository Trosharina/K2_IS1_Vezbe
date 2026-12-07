import random
import pika
import itertools

from pydantic import ValidationError

from message import Operation, Question, Answer
from rabbitmq import *

SPECIALIST_RATE = 0.25

conn, channel = connect()

channel.confirm_delivery()

for worker in WORKERS:
    worker_queue(channel, worker)

def on_answer(ch, method, properties, body):
    try:
        answer = Answer.model_validate_json(body)
    except ValidationError:
        print(f"Invalid answer discarded: {body.decode()}")
        ch.basic_nack(method.delivery_tag, requeue = False)
        return
    q = answer.question
    correct = 'correct' if answer.result == q.calculate() else "INCORRECT"
    print(f"Worker - {answer.worker} answered {q} = {answer.result} ({correct})")
    ch.basic_ack(method.delivery_tag)

def on_timeout(ch, method, properties, body):
    try:
        question = Question.model_validate_json(body)
    except ValidationError:
        print(f"Invalid question discarded: {body.decode()}")
        ch.basic_nack(method.delivery_tag, requeue = False)
        return

    new_worker = random.choice([w for w in WORKERS if w != question.worker])
    print(f"Question {question} ({question.whom()} reached the limit of {QUESTION_DEADLINE}s)"
          f"-> transfered to worker {new_worker}")
    question.worker = new_worker
    send_question(ch, question)
    ch.basic_ack(method.delivery_tag)

def on_impossible(ch, method, properties, body):
    try:
        question = Question.model_validate_json(body)
    except ValidationError:
        print(f"Invalid question discarded: {body.decode()}")
        ch.basic_nack(method.delivery_tag, requeue = False)
        return
    print(f"Impossible question: {question} ({question.whom()} declined)")
    ch.basic_ack(method.delivery_tag)

channel.basic_consume(queue=QUEUE_ANSWERS, on_message_callback=on_answer)
channel.basic_consume(queue=QUEUE_RETURNS, on_message_callback=on_timeout)
channel.basic_consume(queue=QUEUE_IMPOSSIBLE, on_message_callback=on_impossible)
print("Manager working...(CTRL+C to exit)")

try:
    for question_id in itertools.count(1):
        conn.sleep(random.uniform(5,10))
        operation = random.choice(list(Operation))
        question = Question(
            id = question_id,
            worker = None if random.random() < SPECIALIST_RATE else random.choice(WORKERS),
            operation = operation,
            a = random.randint(1, 100),
            b = random.randint(0, 10) if operation == Operation.DIVISION else random.randint(1, 10)
        )
        try:
            send_question(channel, question)
            print(f"Question {question} -> {question.whom()}")
        except pika.exceptions.UnroutableError:
            question.worker = random.choice(WORKERS)
            print(f"Question {question} does not have a specialist for operation {question.operation} -> worker {question.worker}")
            send_question(channel, question)
except KeyboardInterrupt:
    conn.close()
