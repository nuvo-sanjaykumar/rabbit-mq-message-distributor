# RabbitMQ Publisher and Consumer

This project demonstrates how to create a RabbitMQ publisher and consumer using Python with the `pika` library. The project includes both standalone implementations and a reusable library.

## Prerequisites

1. **RabbitMQ Server**: You need to have RabbitMQ installed and running on your system.
   - Download from: https://www.rabbitmq.com/download.html
   - Or use Docker: `docker run -d --name rabbitmq -p 5672:5672 -p 15672:15672 rabbitmq:3-management`

2. **Python 3.6+**: Make sure you have Python 3.6 or higher installed.

## Installation

1. Clone or download this project
2. Install the required dependencies:

```bash
pip install -r requirements.txt
```

## Project Structure

```
rabbitmq/
├── requirements.txt        # Python dependencies
├── rabbitmq_lib.py        # Reusable RabbitMQ library
├── publisher.py          # Original standalone publisher
├── consumer.py           # Original standalone consumer
├── rabbitmq_watcher.py   # RabbitMQ watcher for queue monitoring
└── README.md            # This file
```

## Usage

### Option 1: Using the Library (Recommended)

#### 1. Start RabbitMQ Server

Make sure RabbitMQ is running on your system. The configuration uses:
- Host: 4.213.170.225
- Port: 5672
- Username: nuvo-mq-user
- Password: aGnaLehAldrE

#### 2. Run the Consumer (Library Version)

First, start the consumer to listen for messages:

```bash
python consumer.py
```

The consumer will:
- Connect to RabbitMQ using the library
- Declare a queue named 'test_queue'
- Use a custom message handler with enhanced processing
- Wait for messages and display them with custom formatting
- Process messages one at a time
- Acknowledge successful message processing

#### 3. Run the Publisher (Library Version)

In a separate terminal, run the publisher to send messages:

```bash
python publisher.py
```

The publisher will:
- Connect to RabbitMQ using the library
- Declare the same queue ('test_queue')
- Send 5 sample messages using batch publishing with 1-second intervals
- Close the connection

#### 4. Run the RabbitMQ Watcher

The watcher monitors messages from one queue and forwards them to another:

```bash
python rabbitmq_watcher.py
```

The watcher will:
- Connect to RabbitMQ using the library
- Monitor messages from 'common-data-queue'
- Forward all received messages to 'test_queue'
- Display detailed information about each forwarded message
- Count and report total messages processed

### Option 2: Using Standalone Scripts

#### 1. Start RabbitMQ Server

Make sure RabbitMQ is running on your system. The default configuration uses:
- Host: localhost
- Port: 5672
- Username: guest
- Password: guest

#### 2. Run the Consumer

First, start the consumer to listen for messages:

```bash
python consumer.py
```

#### 3. Run the Publisher

In a separate terminal, run the publisher to send messages:

```bash
python publisher.py
```

## Features

### Library Features (`rabbitmq_lib.py`)
- **Reusable Classes**: `RabbitMQPublisher` and `RabbitMQConsumer` classes
- **Factory Functions**: `create_publisher()` and `create_consumer()` for easy instantiation
- **Custom Message Handlers**: Set custom functions to process messages
- **Batch Publishing**: Send multiple messages with configurable delays
- **Type Hints**: Full type annotation support for better IDE integration
- **Connection Management**: Handles RabbitMQ connection setup and teardown
- **Queue Declaration**: Creates queues if they don't exist
- **Message Types**: Supports both JSON objects and plain text messages
- **Message Persistence**: Messages are marked as persistent
- **Error Handling**: Comprehensive error handling for connection and publishing
- **Graceful Shutdown**: Responds to Ctrl+C for clean shutdown
- **Message Acknowledgment**: Properly acknowledges processed messages
- **QoS Control**: Processes one message at a time for reliability

### Watcher Features (`rabbitmq_watcher.py`)
- **Queue Monitoring**: Monitors messages from a source queue
- **Message Forwarding**: Automatically forwards messages to a destination queue
- **Dual Connection**: Maintains both consumer and publisher connections
- **Message Counting**: Tracks total number of messages processed
- **Detailed Logging**: Shows source, destination, and message content
- **Graceful Shutdown**: Responds to Ctrl+C for clean shutdown
- **Error Handling**: Comprehensive error handling for both connections
- **Queue Setup**: Automatically declares both source and destination queues

### Standalone Script Features
- **Connection Management**: Handles RabbitMQ connection setup and teardown
- **Queue Declaration**: Creates queues if they don't exist
- **Message Types**: Supports both JSON objects and plain text messages
- **Message Persistence**: Messages are marked as persistent
- **Error Handling**: Comprehensive error handling for connection and publishing
- **Message Processing**: Handles both JSON and plain text messages
- **Graceful Shutdown**: Responds to Ctrl+C for clean shutdown
- **Message Acknowledgment**: Properly acknowledges processed messages
- **Error Handling**: Rejects malformed messages without requeuing
- **QoS Control**: Processes one message at a time for reliability

## Sample Messages

The publisher sends these types of messages:

1. **JSON Info Message**:
   ```json
   {
     "type": "info",
     "message": "Hello from publisher!",
     "timestamp": "2024-01-01T12:00:00.000000"
   }
   ```

2. **JSON Warning Message**:
   ```json
   {
     "type": "warning",
     "message": "This is a warning message",
     "timestamp": "2024-01-01T12:00:01.000000"
   }
   ```

3. **Plain Text Message**: `"Simple string message"`

4. **User Action Message**:
   ```json
   {
     "user_id": 123,
     "action": "login",
     "timestamp": "2024-01-01T12:00:04.000000"
   }
   ```

## Configuration

You can modify the connection parameters in both scripts:

```python
publisher = RabbitMQPublisher(
    host='localhost',      # RabbitMQ host
    port=5672,            # RabbitMQ port
    username='guest',     # Username
    password='guest'      # Password
)
```

## Troubleshooting

### Common Issues

1. **Connection Refused**: Make sure RabbitMQ is running
   ```bash
   # Check if RabbitMQ is running
   rabbitmqctl status
   ```

2. **Authentication Failed**: Check username/password in the scripts

3. **Queue Not Found**: The consumer must be started before the publisher, or the queue must be declared

### Docker Alternative

If you don't want to install RabbitMQ locally, you can use Docker:

```bash
# Start RabbitMQ with management interface
docker run -d --name rabbitmq \
  -p 5672:5672 \
  -p 15672:15672 \
  rabbitmq:3-management

# Access management interface at http://localhost:15672
# Default credentials: guest/guest
```

## Using the Library in Your Own Code

### Basic Usage

```python
from rabbitmq_lib import create_publisher, create_consumer

# Create publisher
publisher = create_publisher(host='your-host', username='user', password='pass')
publisher.connect()
publisher.declare_queue('my_queue')
publisher.publish_message('my_queue', {'data': 'hello'})
publisher.close()

# Create consumer
consumer = create_consumer(host='your-host', username='user', password='pass')
consumer.connect()
consumer.declare_queue('my_queue')
consumer.start_consuming('my_queue')
```

### Custom Message Processing

Create a custom message handler function:

```python
def my_message_handler(message_data):
    if message_data.get('type') == 'user_action':
        handle_user_action(message_data)
    elif message_data.get('type') == 'system_alert':
        handle_system_alert(message_data)

# Set the custom handler
consumer.set_message_handler(my_message_handler)
```

### Batch Publishing

Send multiple messages efficiently:

```python
messages = [
    {'type': 'info', 'message': 'Message 1'},
    {'type': 'warning', 'message': 'Message 2'},
    {'type': 'error', 'message': 'Message 3'}
]

# Send all messages with 0.5 second delay between each
success_count = publisher.publish_batch('my_queue', messages, delay=0.5)
print(f"Sent {success_count} messages successfully")
```

### Multiple Queues

To use different queues, specify the queue name:

```python
# Publisher
publisher.publish_message('user_actions', message)
publisher.publish_message('system_logs', log_message)

# Consumer
consumer.start_consuming('user_actions')  # Listen to one queue
# Or create multiple consumers for different queues
```

### Using the RabbitMQ Watcher

The watcher is perfect for monitoring and forwarding messages between queues:

```python
from rabbitmq_watcher import RabbitMQWatcher

# Create watcher
watcher = RabbitMQWatcher(host='your-host', username='user', password='pass')
watcher.connect()

# Setup source and destination queues
watcher.setup_queues('common-data-queue', 'test_queue')

# Start watching and forwarding messages
watcher.start_watching()
```

### Custom Watcher Configuration

You can customize the watcher behavior by extending the class:

```python
class CustomWatcher(RabbitMQWatcher):
    def _process_and_forward_message(self, message_data):
        # Add custom processing logic
        if message_data.get('type') == 'important':
            # Add priority handling
            message_data['priority'] = 'high'
        
        # Call parent method to forward
        super()._process_and_forward_message(message_data)
```

## License

This project is open source and available under the MIT License.

