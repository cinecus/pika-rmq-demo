import random
import pika
import json
import time
import threading
from ollama import chat
from pymongo import MongoClient

# --- Configuration ---
MONGO_URI = "mongodb://user:password@localhost:27017/"
MODEL_NAME = "gemma4"  # หรือรุ่นที่คุณมี
credentials = pika.PlainCredentials("user", "password")

# Database Setup
client = MongoClient(MONGO_URI)
db = client["ai_assistant"]
collection = db["conversations"]


def process_ai_task(ch, method, properties, body):
    data = json.loads(body)
    question = data["question"]
    print(f" [•] Processing: {question}")

    try:
        # 1. เรียกใช้งาน Ollama
        response = chat(
            model=MODEL_NAME,
            messages=[
                {
                    "role": "user",
                    "content": question,
                },
            ],
        )

        answer = response.message.content

        # 2. บันทึกลง MongoDB
        doc = {
            "question": question,
            "answer": answer,
            "timestamp": pika.BasicProperties().timestamp,  # หรือใช้ datetime.now()
        }
        collection.insert_one(doc)

        print(f" [✓] Saved to DB: {question[:30]}...")

        # 3. ยืนยันว่าทำงานเสร็จแล้ว (Acknowledge)
        ch.basic_ack(delivery_tag=method.delivery_tag)

    except Exception as e:
        print(f" [!] Error: {e}")
        # กรณี Error อาจจะ Re-queue หรือเก็บลง Log


def generate_vocabulary_task(ch, method, properties, body):
    print(f" [•] Processing: generate vocabulary")
    start_time = time.time()
    stop_timer = threading.Event()

    def _log_elapsed_time():
        while not stop_timer.wait(1):
            elapsed_seconds = int(time.time() - start_time)
            print(f" [⏱] Elapsed: {elapsed_seconds}s")

    timer_thread = threading.Thread(target=_log_elapsed_time, daemon=True)
    timer_thread.start()

    try:
        topics = ["Space", "Biology", "Philosophy", "Technology", "Art"]
        selected_topic = random.choice(topics)
        format = {
            "vocabulary": "string",
            "partOfSpeech": "string",
            "translation": "string",
            "example": "string",
        }
        example = {
            "vocabulary": "Consistent",
            "partOfSpeech": "adjective",
            "translation": "สม่ำเสมอ",
            "example": "He has been consistent in his performance since the beginning of the season.",
        }
        response = chat(
            model=MODEL_NAME,
            messages=[
                {
                    "role": "system",
                    "content": "You are a helpful assistant designed to output strictly valid JSON. Do not include any conversational text, markdown formatting (like ```json), or explanations outside of the JSON object.",
                },
                {
                    "role": "user",
                    "content": f"""
                            Please provide an English vocabulary word related to {selected_topic} with its details. The output must follow this exact JSON structure:
                            {
                                json.dumps(format)
                            }
                            Example output for the word "Consistent":
                            {
                                json.dumps(example)
                            }
                            Now, provide a new vocabulary word with its translation in Thai and an example sentence.
                    """,
                },
            ],
            format="json",
            options={
                "temperature": 0.8,
                "repeat_penalty": 1.1,
                "top_k": 50,
                "top_p": 0.9,
            },
        )

        answer = response.message.content
        answer = json.loads(answer)
        doc = {**answer, "topic": selected_topic}
        collection.insert_one(doc)
        print(f" [✓] Saved to DB: ...")
        ch.basic_ack(delivery_tag=method.delivery_tag)
    except Exception as e:
        print(f" [!] Error: {e}")
    finally:
        stop_timer.set()
        timer_thread.join(timeout=0.1)
        total_seconds = time.time() - start_time
        print(f" [⏱] Total time: {total_seconds:.2f}s")


def main():
    try:
        connection = pika.BlockingConnection(
            pika.ConnectionParameters(host="localhost", port=5672, credentials=credentials)
        )
        channel = connection.channel()

        channel.queue_declare(queue="ai_tasks", durable=True)
        channel.queue_declare(queue="generate_vocabulary_tasks", durable=True)
        # จำกัดการดึงงานมาทำทีละ 1 อย่าง (Fair Dispatch)
        channel.basic_qos(prefetch_count=1)

        channel.basic_consume(queue="ai_tasks", on_message_callback=process_ai_task)
        channel.basic_consume(
            queue="generate_vocabulary_tasks", on_message_callback=generate_vocabulary_task
        )

        print(" [*] Waiting for messages. To exit press CTRL+C")
        channel.start_consuming()
    except KeyboardInterrupt:
        print("Stopping consumer...")
        channel.stop_consuming()
    finally:
        connection.close()



if __name__ == "__main__":
    main()
