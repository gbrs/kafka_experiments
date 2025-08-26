from confluent_kafka import Consumer, KafkaException

conf = {'bootstrap.servers': 'localhost:9092',
        'group.id': 'my-python-group',
        'auto.offset.reset': 'earliest'} # Читать с начала топика

consumer = Consumer(conf)
consumer.subscribe(['test-topic'])

try:
    while True:
        msg = consumer.poll(timeout=1.0) # Ждем сообщение 1 секунду
        if msg is None:
            continue
        if msg.error():
            raise KafkaException(msg.error())
        else:
            print(f"Получено сообщение: Ключ={msg.key().decode('utf-8')}, Значение={msg.value().decode('utf-8')}")
except KeyboardInterrupt:
    pass
finally:
    consumer.close()
