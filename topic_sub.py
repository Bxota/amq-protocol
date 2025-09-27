from pika import PlainCredentials, ConnectionParameters, BlockingConnection, exceptions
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

  binding_key = sys.argv[1] if len(sys.argv) > 1 else "app.*"

  channel.exchange_declare(
    exchange='logs', 
    exchange_type='topic', 
    durable=False)
  queue_name = channel.queue_declare(queue='', exclusive=True).method.queue
  channel.queue_bind(exchange='logs', queue=queue_name, routing_key=binding_key)
  print(f"Subscribed to pattern: {binding_key}")
  
  def callback(ch, method, properties, body):
    try:
      msg = body.decode() if isinstance(body, (bytes, bytearray)) else str(body)
      print(f"[{method.routing_key}] {msg}")
    except Exception as e:
      print(f"Erreur pendant le traitement: {e}")
      
  channel.basic_consume(queue=queue_name, on_message_callback=callback, auto_ack=True)
  print(' [*] Waiting for topic messages. To exit press CTRL+C')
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