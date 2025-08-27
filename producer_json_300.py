"""
Каждые 5 секунд отправлять сообщения о "посылках" между случайными пользователями.
"""

from confluent_kafka import Producer
import json
import random
import time
import socket

# Список из 10 человек
people = [
    "Алексей", "Мария", "Иван", "Ольга", "Дмитрий",
    "Екатерина", "Сергей", "Анна", "Павел", "Наталья"
]

# Конфигурация Kafka producer
conf = {
    'bootstrap.servers': 'localhost:9092',  # Адрес Kafka брокера
    'client.id': socket.gethostname()  # Идентификатор клиента
}

# Создаем producer
producer = Producer(conf)


# Функция для подтверждения доставки сообщения
def delivery_report(err, msg):
    if err is not None:
        print(f'Ошибка доставки сообщения: {err}')
    else:
        print(f'Сообщение доставлено в топик {msg.topic()} '
              f'[{msg.partition()}] @ offset {msg.offset()}')


# Функция для генерации случайного сообщения
def generate_message():
    sender = random.choice(people)
    receiver = random.choice([p for p in people if p != sender])  # Чтобы отправитель и получатель не совпадали
    weight = round(random.uniform(0.1, 15.0), 2)  # Случайный вес от 0.1 до 15.0 кг

    return {
        'отправитель': sender,
        'получатель': receiver,
        'вес': weight,
        'время_отправки': time.strftime('%Y-%m-%d %H:%M:%S')
    }


# Основной цикл отправки сообщений
def main():
    topic_name = 'test-topic'  # Название топика

    for i in range(300):
        # Генерируем сообщение
        message_data = generate_message()

        # Преобразуем в JSON
        json_message = json.dumps(message_data, ensure_ascii=False)

        # Отправляем сообщение в Kafka
        producer.produce(
            topic=topic_name,
            key=message_data['отправитель'].encode('utf-8'),  # Ключом делаем отправителя
            value=json_message.encode('utf-8'),
            callback=delivery_report
        )

        print(f'Отправлено сообщение {i + 1}/300: {json_message}')

        # Ждем 5 секунд перед отправкой следующего сообщения
        time.sleep(5)

        # Периодически сбрасываем producer для гарантии доставки
        if i % 10 == 0:
            producer.flush()

    # Финальный сброс для доставки всех оставшихся сообщений
    producer.flush()
    print("Все сообщения отправлены!")


if __name__ == '__main__':
    main()