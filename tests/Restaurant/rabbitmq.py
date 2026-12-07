import pika

from message import Station

HOST = 'localhost'
PORT = 5672
USER = 'guest'
PASSWORD = 'guest'

EXCHANGE_KITCHEN = 'kitchen'
MAX_PRIORITY = 9

def new_connection():
    return pika.BlockingConnection(pika.ConnectionParameters(HOST, PORT, credentials=pika.PlainCredentials(USER, PASSWORD)))

def station_queue(station: Station):
    return f'station-{station}'

def connect():
    conn = new_connection()
    channel = conn.channel()
    channel.exchange_declare(exchange=EXCHANGE_KITCHEN, exchange_type='direct', durable=True)
    for station in Station:
        queue_name = station_queue(station)
        channel.queue_declare(queue=queue_name, durable=True,
                              arguments={ 'x-max-priority': MAX_PRIORITY})
        channel.queue_bind(queue=queue_name, exchange=EXCHANGE_KITCHEN, routing_key=str(station))
    return conn, channel