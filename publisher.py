#!/usr/bin/env python3
"""
RabbitMQ Publisher using the rabbitmq_lib library
Sends messages to a RabbitMQ queue
"""

import time
from datetime import datetime
from rabbitmq_lib import create_publisher


def main():
    """
    Main function to demonstrate publisher usage using the library
    """
    # Create publisher instance using the library with custom connection parameters
    publisher = create_publisher(
        host='4.213.170.225',
        port=5672,
        username='nuvo-mq-user',
        password='aGnaLehAldrE'
    )
    
    # Connect to RabbitMQ
    if not publisher.connect():
        return
    
    # Declare a queue
    queue_name = 'common-data-queue'
    if not publisher.declare_queue(queue_name):
        return
    
    try:
        # Send some sample messages
        messages = [
            {"type": "info", "message": "Hello from publisher using library!", "timestamp": datetime.now().isoformat()},
            {"type": "warning", "message": "This is a warning message from library", "timestamp": datetime.now().isoformat()},
            {"type": "error", "message": "This is an error message from library", "timestamp": datetime.now().isoformat()},
            "Simple string message from library",
            {"user_id": 123, "action": "login", "timestamp": datetime.now().isoformat()}
        ]
        
        print(f"Sending {len(messages)} messages to queue '{queue_name}'...")
        
        # Use the batch publish method from the library
        success_count = publisher.publish_batch(queue_name, messages, delay=1.0)
        
        print(f"Successfully sent {success_count} out of {len(messages)} messages!")
        
    except KeyboardInterrupt:
        print("\nPublisher interrupted by user")
    except Exception as e:
        print(f"Error in main: {e}")
    finally:
        publisher.close()


if __name__ == "__main__":
    main()
