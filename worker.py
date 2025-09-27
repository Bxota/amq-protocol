from pika import PlainCredentials, ConnectionParameters, BlockingConnection, BasicProperties, exceptions
import sys, os
import time
import json

def main():
  credentials = PlainCredentials("dev", "dev")
  connection = BlockingConnection(
    ConnectionParameters(
      host='localhost', 
      port=5672, 
      credentials=credentials,
      heartbeat=30,
      blocked_connection_timeout=300
    )
  )
  channel = connection.channel()

  # Ensure DLX and dead queue exist (idempotent):
  channel.exchange_declare(exchange='dlx', exchange_type='fanout', durable=True)
  channel.queue_declare(queue='dead', durable=True)
  channel.queue_bind(exchange='dlx', queue='dead')

  # Declare a retry queue with TTL that dead-letters back to tasks
  channel.queue_declare(
    queue='tasks.retry',
    durable=True,
    arguments={
      'x-message-ttl': 5000,  # 5s delay before returning
      'x-dead-letter-exchange': '',
      'x-dead-letter-routing-key': 'tasks'
    }
  )

  # Declare the tasks queue as durable and wired to DLX
  channel.queue_declare(queue='tasks', durable=True, arguments={'x-dead-letter-exchange': 'dlx'})

  def callback(ch, method, properties, body):
    try:
      data = json.loads(body.decode() if isinstance(body, (bytes, bytearray)) else body)
      time_to_sleep = int(data.get("n", 1))
      print(f"Le programme s'endort : { time_to_sleep } seconde(s)")
      time.sleep(time_to_sleep)
      
      if time_to_sleep == 1:
        raise RuntimeError("demo error")

      # Ack explicite après traitement
      ch.basic_ack(delivery_tag=method.delivery_tag)

      message = data.get("id")
      print(f" [x] processed : {message}")
    except Exception as e:
      print(f"Erreur pendant le traitement: {e}")
      # Retry with TTL via tasks.retry up to MAX_RETRIES
      MAX_RETRIES = 3
      headers = {}
      if properties and getattr(properties, 'headers', None):
        headers = dict(properties.headers)
      current = int(headers.get('x-retries', 0))

      if current < MAX_RETRIES:
        next_headers = dict(headers)
        next_headers['x-retries'] = current + 1
        retry_props = BasicProperties(delivery_mode=2, headers=next_headers)
        # republier vers la file de retry
        ch.basic_publish(exchange='', routing_key='tasks.retry', body=body, properties=retry_props)
        # Ack le message original après re-publication
        ch.basic_ack(delivery_tag=method.delivery_tag)
        print(f"→ Retry {current+1}/{MAX_RETRIES} programmé (5s) pour ce message")
      else:
        # Send to DLQ by not requeuing
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
        print("→ Max retries atteints, message envoyé en DLQ")

  channel.basic_qos(prefetch_count=1)
  channel.basic_consume(queue='tasks', on_message_callback=callback, auto_ack=False)

  print(' [*] Waiting for messages. To exit press CTRL+C')
  channel.start_consuming()
  
if __name__ == '__main__':
  try:
    main()
  except KeyboardInterrupt:
    print('Interrupted')
  try:
    sys.exit(0)
  except SystemExit:
    os._exit(0)