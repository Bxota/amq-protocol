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
# Ensure the topic exchange exists (publisher may run before subscriber)
channel.exchange_declare(
  exchange='logs',
  exchange_type='topic',
  durable=False
)

app_info = { "topic": "app.info", "message": "service started" }
app_error = { "topic": "app.error", "message": "db connection failed" }
auth_info = { "topic": "auth.info", "message": "login ok" }

bytes_app_info = json.dumps(app_info, separators=(",", ":")).encode("utf-8")
bytes_app_error = json.dumps(app_error, separators=(",", ":")).encode("utf-8")
bytes_auth_info = json.dumps(auth_info, separators=(",", ":")).encode("utf-8")

basic_properties: BasicProperties = BasicProperties(
  delivery_mode=2,
  content_type='application/json'
)
channel.basic_publish(
  exchange='logs',
  routing_key=app_info["topic"],
  body=bytes_app_info,
  properties=basic_properties
)
channel.basic_publish(
  exchange='logs',
  routing_key=app_error["topic"],
  body=bytes_app_error,
  properties=basic_properties
)
channel.basic_publish(
  exchange='logs',
  routing_key=auth_info["topic"],
  body=bytes_auth_info,
  properties=basic_properties
)

connection.close()