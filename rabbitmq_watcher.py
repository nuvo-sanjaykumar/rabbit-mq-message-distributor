#!/usr/bin/env python3
"""
RabbitMQ Watcher
Monitors messages from one queue and republishes them to another queue
"""

import signal
import sys
from datetime import datetime
from rabbitmq_lib import create_consumer, create_publisher


class RabbitMQWatcher:
    """
    RabbitMQ Watcher class that monitors messages from a source queue
    and republishes them to a destination queue
    """
    
    def __init__(self, host='localhost', port=5672, username='guest', password='guest'):
        """
        Initialize RabbitMQ Watcher
        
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
        self.consumer = None
        self.publisher = None
        self.running = False
        self.source_queue = None
        self.destination_queue = None
        self.message_count = 0

    def connect(self) -> bool:
        """
        Establish connections to RabbitMQ for both consumer and publisher
        
        Returns:
            bool: True if both connections successful, False otherwise
        """
        try:
            # Create consumer for source queue
            self.consumer = create_consumer(
                host=self.host,
                port=self.port,
                username=self.username,
                password=self.password
            )
            
            # Create publisher for destination queue
            self.publisher = create_publisher(
                host=self.host,
                port=self.port,
                username=self.username,
                password=self.password
            )
            
            # Connect both
            if not self.consumer.connect():
                print("Failed to connect consumer")
                return False
                
            if not self.publisher.connect():
                print("Failed to connect publisher")
                self.consumer.close()
                return False
            
            print(f"Watcher connected to RabbitMQ at {self.host}:{self.port}")
            return True
            
        except Exception as e:
            print(f"Failed to connect watcher: {e}")
            return False

    def setup_queues(self, source_queue: str, destination_queue: str) -> bool:
        """
        Declare both source and destination queues
        
        Args:
            source_queue (str): Name of the source queue to monitor
            destination_queue (str): Name of the destination queue to publish to
            
        Returns:
            bool: True if both queues declared successfully, False otherwise
        """
        try:
            self.source_queue = source_queue
            self.destination_queue = destination_queue
            
            # Declare source queue
            if not self.consumer.declare_queue(source_queue):
                print(f"Failed to declare source queue '{source_queue}'")
                return False
            
            # Declare destination queue
            if not self.publisher.declare_queue(destination_queue):
                print(f"Failed to declare destination queue '{destination_queue}'")
                return False
            
            print(f"Queues setup: '{source_queue}' -> '{destination_queue}'")
            return True
            
        except Exception as e:
            print(f"Failed to setup queues: {e}")
            return False

    def _process_and_forward_message(self, message_data):
        """
        Process received message and forward it to destination queue
        
        Args:
            message_data: The message data received from source queue
        """
        try:
            timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
            self.message_count += 1
            
            print(f"[{timestamp}] Watcher - Message #{message_data}")
            print(f"  Source: {self.source_queue}")
            print(f"  Destination: {self.destination_queue}")
            
            # Display message content
            if isinstance(message_data, dict):
                print(f"  Type: {message_data.get('type', 'unknown')}")
                print(f"  Content: {message_data.get('message', message_data)}")
                if 'timestamp' in message_data:
                    print(f"  Original timestamp: {message_data['timestamp']}")
            else:
                print(f"  Content: {message_data}")
            
            # Forward message to destination queue
            if self.publisher.publish_message(self.destination_queue, message_data):
                print(f"  ✓ Message forwarded successfully")
            else:
                print(f"  ✗ Failed to forward message")
            
            print()  # Empty line for readability
            
        except Exception as e:
            print(f"Error processing message: {e}")

    def start_watching(self) -> None:
        """
        Start watching the source queue and forwarding messages to destination queue
        """
        try:
            if not self.source_queue or not self.destination_queue:
                print("Error: Queues not setup. Call setup_queues() first.")
                return
            
            # Set up the message handler
            self.consumer.set_message_handler(self._process_and_forward_message)
            
            print(f"Starting watcher: '{self.source_queue}' -> '{self.destination_queue}'")
            print("Press CTRL+C to stop watching...")
            print("-" * 60)
            
            self.running = True
            
            # Start consuming from source queue
            self.consumer.start_consuming(self.source_queue)
            
        except KeyboardInterrupt:
            print("\nWatcher interrupted by user")
            self.stop_watching()
        except Exception as e:
            print(f"Error in watcher: {e}")
            self.stop_watching()

    def stop_watching(self):
        """
        Stop watching and close connections
        """
        self.running = False
        if self.consumer:
            self.consumer.stop_consuming()
        print(f"Watcher stopped. Processed {self.message_count} messages.")

    def close(self):
        """
        Close all connections
        """
        if self.consumer:
            self.consumer.close()
        if self.publisher:
            self.publisher.close()
        print("All connections closed")


def signal_handler(sig, frame):
    """
    Handle Ctrl+C gracefully
    """
    print('\nReceived interrupt signal. Shutting down gracefully...')
    sys.exit(0)


def main():
    """
    Main function to demonstrate watcher usage
    """
    # Set up signal handler for graceful shutdown
    signal.signal(signal.SIGINT, signal_handler)
    
    # Create watcher instance with custom connection parameters
    watcher = RabbitMQWatcher(
        host='4.213.170.225',
        port=5672,
        username='nuvo-mq-user',
        password='aGnaLehAldrE'
    )
    
    # Connect to RabbitMQ
    if not watcher.connect():
        return
    
    # Setup queues
    source_queue = 'common-data-queue'
    destination_queue = 'test_queue'
    
    if not watcher.setup_queues(source_queue, destination_queue):
        return
    
    try:
        # Start watching
        watcher.start_watching()
    except Exception as e:
        print(f"Error in main: {e}")
    finally:
        watcher.close()


if __name__ == "__main__":
    main()
