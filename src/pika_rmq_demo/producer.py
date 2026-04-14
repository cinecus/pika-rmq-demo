from email import message
import pika
import json

# สร้าง Credentials Object
credentials = pika.PlainCredentials('user', 'password')

def send_task(question: str):
    # เชื่อมต่อกับ RabbitMQ
    connection = pika.BlockingConnection(pika.ConnectionParameters(
        host='localhost',
        port=5672,
        credentials=credentials
    ))
    channel = connection.channel()

    # ประกาศ Queue (durable=True เพื่อให้ Queue ไม่หายเมื่อ Restart)
    channel.queue_declare(queue='ai_tasks', durable=True)
    channel.queue_declare(queue='generate_vocabulary_tasks', durable=True)

    # message = {'question': question}
    
    # channel.basic_publish(
    #     exchange='',
    #     routing_key='ai_tasks',
    #     body=json.dumps(message),
    #     properties=pika.BasicProperties(
    #         delivery_mode=2,  # ทำให้ message อยู่ยงคงกระพัน (Persistent)
    #     )
    # )
    message = {'question': question}
    channel.basic_publish(
        exchange="",
        routing_key="generate_vocabulary_tasks",
        body=json.dumps(message),
        properties=pika.BasicProperties(
            delivery_mode=2,  # ทำให้ message อยู่ยงคงกระพัน (Persistent)
        )
    )

    print(f" [x] Sent: {question}")
    connection.close()

if __name__ == "__main__":
    q = input("Ask AI something: ")
    send_task(q)