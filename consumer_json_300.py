"""
Принимает json-сообщения, выводит информацию о каждой посылке и ведет простенькую статистику.
"""

from confluent_kafka import Consumer, KafkaError, KafkaException
import json
import sys
from collections import defaultdict

# Конфигурация Kafka consumer
conf = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'посылочная-группа',  # Идентификатор группы потребителей
    'auto.offset.reset': 'earliest',  # Начинать чтение с начала топика
    'enable.auto.commit': True  # Автоматическое подтверждение обработки
}

# Создаем consumer
consumer = Consumer(conf)

# Статистика для анализа
statistics = {
    'total_messages': 0,
    'total_weight': 0.0,
    'messages_by_sender': defaultdict(int),
    'messages_by_receiver': defaultdict(int),
    'weight_by_sender': defaultdict(float)
}


# Функция для обработки сообщения
def process_message(message):
    try:
        # Декодируем JSON сообщение
        message_data = json.loads(message.value().decode('utf-8'))

        # Обновляем статистику
        statistics['total_messages'] += 1
        statistics['total_weight'] += message_data['вес']
        statistics['messages_by_sender'][message_data['отправитель']] += 1
        statistics['messages_by_receiver'][message_data['получатель']] += 1
        statistics['weight_by_sender'][message_data['отправитель']] += message_data['вес']

        # "Обрабатываем" посылку - имитируем реальную обработку
        print(f"ОБРАБОТКА ПОСЫЛКИ #{statistics['total_messages']}")
        print(f"   От: {message_data['отправитель']}")
        print(f"   Для: {message_data['получатель']}")
        print(f"   Вес: {message_data['вес']} кг")
        print(f"   Время: {message_data['время_отправки']}")
        print("-" * 40)

        # Периодически показываем статистику
        if statistics['total_messages'] % 10 == 0:
            show_statistics()

    except json.JSONDecodeError as e:
        print(f"Ошибка декодирования JSON: {e}")
    except KeyError as e:
        print(f"Отсутствует обязательное поле в сообщении: {e}")


# Функция для отображения статистики
def show_statistics():
    print("\n" + "=" * 60)
    print("ТЕКУЩАЯ СТАТИСТИКА ПОСЫЛОК")
    print(f"Всего обработано посылок: {statistics['total_messages']}")
    print(f"Общий вес всех посылок: {statistics['total_weight']:.2f} кг")

    # Самый активный отправитель
    if statistics['messages_by_sender']:
        top_sender = max(statistics['messages_by_sender'].items(), key=lambda x: x[1])
        print(f"Самый активный отправитель: {top_sender[0]} ({top_sender[1]} посылок)")

    # Самый популярный получатель
    if statistics['messages_by_receiver']:
        top_receiver = max(statistics['messages_by_receiver'].items(), key=lambda x: x[1])
        print(f"Самый популярный получатель: {top_receiver[0]} ({top_receiver[1]} посылок)")

    # Самый тяжелый отправитель (по общему весу)
    if statistics['weight_by_sender']:
        heavy_sender = max(statistics['weight_by_sender'].items(), key=lambda x: x[1])
        print(f"Отправитель с наибольшим общим весом: {heavy_sender[0]} ({heavy_sender[1]:.2f} кг)")

    print("=" * 60 + "\n")


def main():
    topic_name = 'test-topic'

    try:
        # Подписываемся на топик
        consumer.subscribe([topic_name])
        print(f"Consumer запущен и слушает топик '{topic_name}'...")
        print("Нажмите Ctrl+C для остановки\n")

        while True:
            # Читаем сообщение с таймаутом 1 секунда
            msg = consumer.poll(1.0)

            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    # Конец раздела (сообщения временно закончились) - нормальная ситуация
                    continue
                else:
                    raise KafkaException(msg.error())

            # Обрабатываем сообщение
            process_message(msg)

    except KeyboardInterrupt:
        print("\nОстановка consumer...")
    finally:
        # Показываем финальную статистику
        print("\nФИНАЛЬНАЯ СТАТИСТИКА")
        show_statistics()

        # Закрываем consumer
        consumer.close()
        print("Consumer остановлен.")


if __name__ == '__main__':
    main()