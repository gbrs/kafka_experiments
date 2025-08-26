from confluent_kafka import Producer
import socket

conf = {'bootstrap.servers': 'localhost:9092',
        'client.id': socket.gethostname()}

producer = Producer(conf)


def acked(err, msg):
    if err is not None:
        print(f"Ошибка доставки сообщения: {err}")
    else:
        print(f"Сообщение доставлено: {msg.topic()} [{msg.partition()}] @ offset {msg.offset()}")


producer.produce('test-topic', key='key', value='Привет, Kafka!', callback=acked)
producer.produce('test-topic', key='key2', value='Второе сообщение.', callback=acked)

producer.flush()  # Ждем, пока все сообщения не будут отправлены
