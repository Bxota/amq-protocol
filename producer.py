from pika import PlainCredentials, ConnectionParameters, BlockingConnection, BasicProperties, exceptions
import json


# Create connection 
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

i = 0
while i < 50:
  body_message = { "id": i, "n": 1}
  body_json = json.dumps(body_message, separators=(",", ":"))
  body_bytes = body_json.encode("utf-8")
  
  basic_properties: BasicProperties = BasicProperties(delivery_mode=2)
  channel.basic_publish(
    exchange='',
    routing_key='tasks',
    body=body_bytes,
    properties=basic_properties
  )
  i = i + 1
  
connection.close()