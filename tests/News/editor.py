import sys
import datetime
import random
import pika

from messages import Category, News
from rabbitmq import EXCHANGE, connect

name = sys.argv[1] if len(sys.argv) > 1 else 'Editor'

conn, channel = connect()

try:
    num = 0
    while True:
        num += 1
        conn.sleep(5)
        news = News(
            editor = name,
            category = random.choice(list(Category)),
            title=f'News {num} editor {name}',
            time = datetime.datetime.now()
        )
        channel.basic_publish(
            exchange=EXCHANGE,
            routing_key=str(news.category),
            body=news.model_dump_json(),
            properties=pika.BasicProperties(
                content_type = 'application/json',
                delivery_mode = 2
            )
        )
        print(f"News published: {news}")
except KeyboardInterrupt:
    conn.close()