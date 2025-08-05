import pika
import json

class PikaService:
    def __init__(self, config):
        self.config = config
        self.connection = None
        self.channel = None

    def _get_connection(self):
        if not self.connection or self.connection.is_closed:
            parameters = pika.URLParameters(self.config.celery_broker_url)
            self.connection = pika.BlockingConnection(parameters)
            self.channel = self.connection.channel()
        return self.connection

    def publish(self, message, queue='default', exchange=''):
        self._get_connection()
        self.channel.queue_declare(queue=queue, durable=True)
        
        body = json.dumps(message) if isinstance(message, dict) else str(message)
        self.channel.basic_publish(
            exchange=exchange,
            routing_key=queue,
            body=body
        )

    def subscribe(self, callback, queue='default'):
        self._get_connection()
        self.channel.queue_declare(queue=queue, durable=True)
        
        def wrapper(ch, method, properties, body):
            try:
                message = json.loads(body)
            except:
                message = body.decode()
            callback(message)
            ch.basic_ack(delivery_tag=method.delivery_tag)
        
        self.channel.basic_consume(queue=queue, on_message_callback=wrapper)
        self.channel.start_consuming()


if __name__ == "__main__":
    class Config:
        celery_broker_url = 'amqp://telexadmin:lovelybonds@127.0.0.1:5672/telexvhost'
    
    config = Config()
    service = PikaService(config)
    
    service.publish({'hello': 'world'}, queue='test')
    
    def handle_message(message):
        print(f"Got: {message}")
    
    service.subscribe(handle_message, queue='test')