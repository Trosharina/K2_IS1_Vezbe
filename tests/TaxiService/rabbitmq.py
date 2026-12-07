import pika

HOST = 'localhost'
PORT = 5672
USER = 'guest'
PASSWORD = 'guest'

QUEUE_CALLS = 'calls'
CALL_DEADLINE = 20

EXCHANGE_MISSED = 'missed'
QUEUE_MISSED = 'missed'

def new_connection():
    return pika.BlockingConnection(pika.ConnectionParameters(HOST, PORT, credentials=
                                                             pika.PlainCredentials(USER, PASSWORD)))

def connect():
    conn = new_connection()
    channel = conn.channel()
    channel.exchange_declare(exchange=EXCHANGE_MISSED, exchange_type='fanout', durable=True)
    channel.queue_declare(queue=QUEUE_MISSED, durable=True)
    channel.queue_bind(queue=QUEUE_MISSED, exchange=EXCHANGE_MISSED)
    channel.queue_declare(queue=QUEUE_CALLS, durable=True, arguments={
        'x-message-ttl' : CALL_DEADLINE * 1000,
        'x-dead-letter-exchange': EXCHANGE_MISSED
    })
    return conn, channel