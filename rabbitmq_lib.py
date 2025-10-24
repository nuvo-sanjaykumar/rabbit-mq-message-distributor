#!/usr/bin/env python3
"""
RabbitMQ Library
A reusable library for RabbitMQ publisher and consumer functionality
"""

import pika
import json
import signal
import sys
from datetime import datetime
from typing import Any, Dict, Optional, Callable


class RabbitMQConnection:
    """
    Base class for RabbitMQ connections
    """
    
    def __init__(self, host='localhost', port=5672, username='guest', password='guest'):
        """
        Initialize RabbitMQ connection parameters
        
        Args:
            host (str): RabbitMQ server host
            port (int): RabbitMQ server port
            username (str): Username for authentication
            password (str): Password for authentication
        """
        self.host = host
        self.port = port
        self.username = username
        self.password = password
        self.connection = None
        self.channel = None

    def connect(self) -> bool:
        """
        Establish connection to RabbitMQ server
        
        Returns:
            bool: True if connection successful, False otherwise
        """
        try:
            # Create connection parameters
            credentials = pika.PlainCredentials(self.username, self.password)
            parameters = pika.ConnectionParameters(
                host=self.host,
                port=self.port,
                credentials=credentials
            )
            
            # Create connection
            self.connection = pika.BlockingConnection(parameters)
            self.channel = self.connection.channel()
            
            print(f"Connected to RabbitMQ at {self.host}:{self.port}")
            return True
            
        except Exception as e:
            print(f"Failed to connect to RabbitMQ: {e}")
            return False

    def declare_queue(self, queue_name: str, durable: bool = True) -> bool:
        """
        Declare a queue (create if it doesn't exist)
        
        Args:
            queue_name (str): Name of the queue
            durable (bool): Whether the queue should be durable
            
        Returns:
            bool: True if queue declared successfully, False otherwise
        """
        try:
            self.channel.queue_declare(queue=queue_name, durable=durable)
            print(f"Queue '{queue_name}' declared")
            return True
        except Exception as e:
            print(f"Failed to declare queue: {e}")
            return False

    def close(self):
        """
        Close the connection
        """
        if self.connection and not self.connection.is_closed:
            self.connection.close()
            print("Connection closed")


class RabbitMQPublisher(RabbitMQConnection):
    """
    RabbitMQ Publisher class for sending messages
    """
    
    def __init__(self, host='localhost', port=5672, username='guest', password='guest'):
        """
        Initialize RabbitMQ Publisher
        
        Args:
            host (str): RabbitMQ server host
            port (int): RabbitMQ server port
            username (str): Username for authentication
            password (str): Password for authentication
        """
        super().__init__(host, port, username, password)

    def publish_message(self, queue_name: str, message: Any, routing_key: str = '') -> bool:
        """
        Publish a message to the specified queue
        
        Args:
            queue_name (str): Name of the queue to publish to
            message (Any): Message to publish (dict, str, or any serializable object)
            routing_key (str): Routing key for the message
            
        Returns:
            bool: True if message published successfully, False otherwise
        """
        try:
            # Convert message to JSON if it's a dictionary
            if isinstance(message, dict):
                message_body = json.dumps(message)
            else:
                message_body = str(message)
            
            # Publish message
            self.channel.basic_publish(
                exchange='',
                routing_key=queue_name,
                body=message_body,
                properties=pika.BasicProperties(
                    delivery_mode=2,  # Make message persistent
                )
            )
            
            print(f"Message sent to queue '{queue_name}': {message_body}")
            return True
            
        except Exception as e:
            print(f"Failed to publish message: {e}")
            return False

    def publish_batch(self, queue_name: str, messages: list, delay: float = 0) -> int:
        """
        Publish multiple messages to a queue
        
        Args:
            queue_name (str): Name of the queue to publish to
            messages (list): List of messages to publish
            delay (float): Delay in seconds between messages
            
        Returns:
            int: Number of messages successfully published
        """
        success_count = 0
        for message in messages:
            if self.publish_message(queue_name, message):
                success_count += 1
            if delay > 0:
                import time
                time.sleep(delay)
        return success_count


class RabbitMQConsumer(RabbitMQConnection):
    """
    RabbitMQ Consumer class for receiving messages
    """
    
    def __init__(self, host='localhost', port=5672, username='guest', password='guest'):
        """
        Initialize RabbitMQ Consumer
        
        Args:
            host (str): RabbitMQ server host
            port (int): RabbitMQ server port
            username (str): Username for authentication
            password (str): Password for authentication
        """
        super().__init__(host, port, username, password)
        self.running = True
        self.message_handler = None

    def set_message_handler(self, handler: Callable[[Dict[str, Any]], None]):
        """
        Set a custom message handler function
        
        Args:
            handler (Callable): Function to handle received messages
                               Should accept a dict parameter with message data
        """
        self.message_handler = handler

    def _default_message_handler(self, message_data: Dict[str, Any]):
        """
        Default message handler that prints message details
        
        Args:
            message_data (Dict): Parsed message data
        """
        timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        print(f"[{timestamp}] Received message:")
        
        if isinstance(message_data, dict):
            print(f"  Type: {message_data.get('type', 'unknown')}")
            print(f"  Content: {message_data.get('message', message_data)}")
            if 'timestamp' in message_data:
                print(f"  Original timestamp: {message_data['timestamp']}")
        else:
            print(f"  Content: {message_data}")
        print("  ✓ Message processed successfully\n")

    def _process_message(self, ch, method, properties, body):
        """
        Internal method to process received messages
        """
        try:
            # Decode message body
            message_body = body.decode('utf-8')
            
            # Try to parse as JSON
            try:
                message_data = json.loads(message_body)
            except json.JSONDecodeError:
                # Handle non-JSON messages
                message_data = message_body
            
            # Use custom handler if set, otherwise use default
            if self.message_handler:
                self.message_handler(message_data)
            else:
                self._default_message_handler(message_data)
            
            # Acknowledge message processing
            ch.basic_ack(delivery_tag=method.delivery_tag)
            
        except Exception as e:
            print(f"Error processing message: {e}")
            # Reject message and don't requeue it
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

    def start_consuming(self, queue_name: str, prefetch_count: int = 1) -> None:
        """
        Start consuming messages from the specified queue
        
        Args:
            queue_name (str): Name of the queue to consume from
            prefetch_count (int): Number of messages to prefetch
        """
        try:
            # Set QoS to process one message at a time
            self.channel.basic_qos(prefetch_count=prefetch_count)
            
            # Set up consumer
            self.channel.basic_consume(
                queue=queue_name,
                on_message_callback=self._process_message
            )
            
            print(f"Waiting for messages from queue '{queue_name}'. To exit press CTRL+C")
            print("-" * 60)
            
            # Start consuming
            self.channel.start_consuming()
            
        except KeyboardInterrupt:
            print("\nConsumer interrupted by user")
            self.stop_consuming()
        except Exception as e:
            print(f"Error in consumer: {e}")
            self.stop_consuming()

    def stop_consuming(self):
        """
        Stop consuming messages
        """
        self.running = False
        if self.channel:
            self.channel.stop_consuming()
        print("Stopped consuming messages")


def create_publisher(host='localhost', port=5672, username='guest', password='guest') -> RabbitMQPublisher:
    """
    Factory function to create a RabbitMQ Publisher
    
    Args:
        host (str): RabbitMQ server host
        port (int): RabbitMQ server port
        username (str): Username for authentication
        password (str): Password for authentication
        
    Returns:
        RabbitMQPublisher: Configured publisher instance
    """
    return RabbitMQPublisher(host, port, username, password)


def create_consumer(host='localhost', port=5672, username='guest', password='guest') -> RabbitMQConsumer:
    """
    Factory function to create a RabbitMQ Consumer
    
    Args:
        host (str): RabbitMQ server host
        port (int): RabbitMQ server port
        username (str): Username for authentication
        password (str): Password for authentication
        
    Returns:
        RabbitMQConsumer: Configured consumer instance
    """
    return RabbitMQConsumer(host, port, username, password)
