import pika
from messages import Category

HOST = 'localhost'
PORT = 5672
USER = 'guest'
PASSWORD = 'guest'

EXCHANGE = 'news'

QUEUE_PORTAL = 'portal'
QUEUE_TABLE = 'table'
QUEUE_ARCHIVE = 'archive'
QUEUE_ARCHIVE_REQUESTS = 'archive-requests'
QUEUE_TLDR = 'tldr'

def client_queue(category: Category):
    return f"client-{category}"

def new_connection():
    return pika.BlockingConnection(pika.ConnectionParameters(HOST, PORT, credentials = pika.PlainCredentials(USER, PASSWORD)))

def connect():
    conn = new_connection()
    channel = conn.channel()
    channel.exchange_declare(exchange=EXCHANGE, exchange_type='topic', durable=True)

    for category in Category:
        channel.queue_declare(queue=client_queue(category), durable=True)
        channel.queue_bind(queue=client_queue(category), exchange=EXCHANGE, routing_key=str(category))

    for queue_name in (QUEUE_PORTAL, QUEUE_ARCHIVE, QUEUE_TLDR):
        channel.queue_declare(queue=queue_name, durable=True)
        channel.queue_bind(queue=queue_name, exchange=EXCHANGE, routing_key='#')

    channel.queue_declare(queue=QUEUE_TABLE, durable=True, arguments={
        'x-max-length': 5,
        'x-message-ttl': 60000
    })
    channel.queue_bind(queue=QUEUE_TABLE, exchange=EXCHANGE, routing_key=str(Category.ANNOUNECMENTS))

    channel.queue_declare(queue=QUEUE_ARCHIVE_REQUESTS, durable=True)
    return conn, channel