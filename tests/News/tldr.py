from pydantic import ValidationError

from messages import Category, News
from rabbitmq import QUEUE_TLDR, connect

conn, channel = connect()

by_category = {category: 0 for category in Category}
by_editor = {}

for method, properties, body in channel.consume(queue = QUEUE_TLDR, inactivity_timeout=3):
    if method is None:
        break
    try:
        news = News.model_validate_json(body)
    except ValidationError:
        print(f"Invalid news discarded: {body.decode()}")
        channel.basic_nack(method.delivery_tag)
        continue
    by_category[news.category] += 1
    by_editor[news.editor] = by_editor.get(news.editor, 0) + 1
    channel.basic_ack(method.delivery_tag)

channel.cancel()
conn.close()

total = sum(by_category.values())

if total == 0:
    print("No news have arrived since the last tldr")
else:
    print(f"TLDR: {total} news since last run")
    print("By category: " + ', '.join(f'{k} = {n}' for k, n in by_category.items()))
    print("By editor: " + ', '.join(f'{u} = {n}' for u, n in by_editor.items()))