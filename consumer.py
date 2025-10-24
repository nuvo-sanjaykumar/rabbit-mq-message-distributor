#!/usr/bin/env python3
"""
RabbitMQ Consumer using the rabbitmq_lib library
Receives and processes messages from a RabbitMQ queue
"""

import signal
import sys
from datetime import datetime
from rabbitmq_lib import create_consumer


def custom_message_handler(message_data):
    """
    Custom message handler function
    This function will be called for each received message
    """
    timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    print(f"[{timestamp}] Custom Handler - Received message:")
    
    if isinstance(message_data, dict):
        print(f"  Type: {message_data.get('type', 'unknown')}")
        print(f"  Content: {message_data.get('message', message_data)}")
        if 'timestamp' in message_data:
            print(f"  Original timestamp: {message_data['timestamp']}")
        
        # Custom processing based on message type
        if message_data.get('type') == 'info':
            print("  📢 INFO: Processing informational message")
        elif message_data.get('type') == 'warning':
            print("  ⚠️  WARNING: Processing warning message")
        elif message_data.get('type') == 'error':
            print("  ❌ ERROR: Processing error message")
        elif 'user_id' in message_data:
            print(f"  👤 USER ACTION: User {message_data.get('user_id')} performed {message_data.get('action', 'unknown action')}")
    else:
        print(f"  Content: {message_data}")
    
    print("  ✓ Message processed with custom handler\n")


def signal_handler(sig, frame):
    """
    Handle Ctrl+C gracefully
    """
    print('\nReceived interrupt signal. Shutting down gracefully...')
    sys.exit(0)


def main():
    """
    Main function to demonstrate consumer usage using the library
    """
    # Set up signal handler for graceful shutdown
    signal.signal(signal.SIGINT, signal_handler)
    
    # Create consumer instance using the library with custom connection parameters
    consumer = create_consumer(
        host='4.213.170.225',
        port=5672,
        username='nuvo-mq-user',
        password='aGnaLehAldrE'
    )
    
    # Connect to RabbitMQ
    if not consumer.connect():
        return
    
    # Declare a queue
    queue_name = 'test_queue'
    if not consumer.declare_queue(queue_name):
        return
    
    # Set custom message handler
    consumer.set_message_handler(custom_message_handler)
    
    try:
        # Start consuming messages
        consumer.start_consuming(queue_name)
    except Exception as e:
        print(f"Error in main: {e}")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
