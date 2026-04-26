# TinyNestJS Kafka

A lightweight Kafka module for NestJS applications. This library provides a simple way to implement Kafka messaging in your NestJS application with support for producers, consumers, reply patterns, and transactions.

## Installation

```bash
npm install @tinynestjs/kafka kafkajs 
```

Or using Yarn:

```bash
yarn add @tinynestjs/kafka kafkajs
```

## Module Setup

### Basic Setup

```typescript
import { Module } from '@nestjs/common';
import { KafkaModule } from '@tinynestjs/kafka';
import { AppController } from './app.controller';
import { AppService } from './app.service';

@Module({
  imports: [
    KafkaModule.forRoot({
      brokers: ['localhost:9092'],
      clientId: 'my-app',
      consumer: {
        groupId: 'my-group'
      }
    }),
  ],
  controllers: [AppController],
  providers: [AppService],
})
export class AppModule {}
```

### Async Configuration

```typescript
import { Module } from '@nestjs/common';
import { KafkaModule } from '@tinynestjs/kafka';
import { ConfigModule, ConfigService } from '@nestjs/config';

@Module({
  imports: [
    ConfigModule.forRoot(),
    KafkaModule.forRootAsync({
      inject: [ConfigService],
      useFactory: (configService: ConfigService) => ({
        brokers: configService.get<string>('KAFKA_BROKERS').split(','),
        clientId: configService.get<string>('KAFKA_CLIENT_ID'),
        consumer: {
          groupId: configService.get<string>('KAFKA_CONSUMER_GROUP_ID'),
        },
        // Optional SSL configuration for secure connections
        ssl: configService.get<boolean>('KAFKA_SSL_ENABLED'),
        sasl: {
          mechanism: configService.get<'plain' | 'scram-sha-256' | 'scram-sha-512'>('KAFKA_SASL_MECHANISM'),
          username: configService.get<string>('KAFKA_SASL_USERNAME'),
          password: configService.get<string>('KAFKA_SASL_PASSWORD'),
        },
      }),
    }),
  ],
})
export class AppModule {}
```

## Using KafkaService (Producer)

The KafkaService provides a simple way to produce messages to Kafka topics.

```typescript
import { Injectable } from '@nestjs/common';
import { KafkaService } from '@tinynestjs/kafka';

@Injectable()
export class AppService {
  constructor(private readonly kafkaService: KafkaService) {}

  async sendMessage(value: any, key?: string) {
    try {
      // Convert object to string if needed
      const messageValue = typeof value === 'object' 
        ? JSON.stringify(value) 
        : value;

      await this.kafkaService.send('my-topic', [
        {
          value: messageValue,
          key: key,
        },
      ]);
      
      return { success: true, message: 'Message sent to Kafka' };
    } catch (error) {
      return { success: false, message: error.message };
    }
  }
}
```

## Using KafkaConsumerService

### Subscribing to Topics with Decorators

Use `SubscribeTo` for decorated handlers. The older misspelled `SubcribeTo`
export remains available as a compatibility alias, but new code should use
`SubscribeTo`.

```typescript
import { Injectable } from '@nestjs/common';
import { SubscribeTo } from '@tinynestjs/kafka';

@Injectable()
export class KafkaConsumer {
  @SubscribeTo({
    topic: 'my-topic',
    // Optional: override default group ID
    groupId: 'custom-group-id',
    // Optional: additional consumer options
    options: {
      maxBytesPerPartition: 1048576,
    }
  })
  async handleMessage(payload: any) {
    const { topic, partition, message } = payload;
    console.log(`Received message from ${topic}-${partition}`);
    
    // Message value is a Buffer, convert to string
    const value = message.value.toString();
    
    try {
      // If the message is JSON, parse it
      const data = JSON.parse(value);
      // Process your message
      console.log('Processed message:', data);
    } catch (error) {
      // Handle non-JSON messages
      console.log('Received non-JSON message:', value);
    }
  }
}
```

Make sure to register your consumer class as a provider in your module:

```typescript
@Module({
  imports: [KafkaModule.forRoot(/* ... */)],
  providers: [KafkaConsumer],
})
export class AppModule {}
```

### Working with Multiple Consumers

TinyNestJS Kafka allows one Nest application to host many decorated consumers.
Handlers with the same compatible `groupId` and consumer options share a KafkaJS
consumer instance and subscribe to each registered topic. Handlers with different
groups or incompatible options get separate KafkaJS consumers.

This means one app can safely register separate domain consumers such as users,
orders, billing, and notifications without manually creating or disconnecting
Kafka clients. If multiple handlers are registered for the same topic and group,
each handler is invoked for that message.

#### Multiple Handlers in a Single Class

You can define multiple handlers within a single consumer class:

```typescript
import { Injectable } from '@nestjs/common';
import { SubscribeTo } from '@tinynestjs/kafka';

@Injectable()
export class MultiTopicConsumer {
  @SubscribeTo({
    topic: 'user-events',
    groupId: 'user-service-group'
  })
  async handleUserEvents(payload: any) {
    const { message } = payload;
    const value = JSON.parse(message.value.toString());
    console.log('Processing user event:', value);
    // Handle user events
  }

  @SubscribeTo({
    topic: 'order-events',
    groupId: 'order-service-group'
  })
  async handleOrderEvents(payload: any) {
    const { message } = payload;
    const value = JSON.parse(message.value.toString());
    console.log('Processing order event:', value);
    // Handle order events
  }
}
```

#### Multiple Consumer Classes

You can also create separate consumer classes for different business domains:

```typescript
// user-consumer.service.ts
import { Injectable } from '@nestjs/common';
import { SubscribeTo } from '@tinynestjs/kafka';

@Injectable()
export class UserConsumerService {
  @SubscribeTo({
    topic: 'user-events',
    groupId: 'user-service-group'
  })
  async handleUserEvents(payload: any) {
    const { message } = payload;
    const value = JSON.parse(message.value.toString());
    // Handle user events
    console.log('User event processed:', value);
  }
}

// order-consumer.service.ts
import { Injectable } from '@nestjs/common';
import { SubscribeTo } from '@tinynestjs/kafka';

@Injectable()
export class OrderConsumerService {
  @SubscribeTo({
    topic: 'order-events',
    groupId: 'order-service-group'
  })
  async handleOrderEvents(payload: any) {
    const { message } = payload;
    const value = JSON.parse(message.value.toString());
    // Handle order events
    console.log('Order event processed:', value);
  }
}
```

Then register both consumers in your module:

```typescript
@Module({
  imports: [KafkaModule.forRoot(/* ... */)],
  providers: [UserConsumerService, OrderConsumerService],
})
export class AppModule {}
```

#### Consumer Groups and Load Balancing

When you have multiple instances of your application running (horizontal scaling), Kafka uses consumer groups to distribute message processing across those instances. Here's how to configure it:

```typescript
// In a horizontally scaled application, each instance will get a subset of partitions
@Injectable()
export class ScalableConsumer {
  @SubscribeTo({
    topic: 'high-volume-events',
    groupId: 'processing-service-group',
    // Additional options for tuning consumer behavior
    options: {
      sessionTimeout: 30000,
      heartbeatInterval: 3000,
      run: {
        partitionsConsumedConcurrently: 3,
      },
    }
  })
  async processEvent(payload: any) {
    const { topic, partition, message } = payload;
    console.log(`Instance processing message from partition ${partition}`);
    // Process the message
  }
}
```

#### Dedicated Consumer for Specific Partitions

If you need to listen to specific partitions:

```typescript
import { Injectable } from '@nestjs/common';
import { SubscribeTo } from '@tinynestjs/kafka';

@Injectable()
export class PartitionedConsumer {
  @SubscribeTo({
    topic: 'partitioned-events',
    groupId: 'partition-specific-group',
    options: {
      partitionsConsumedConcurrently: 3 // Process up to 3 partitions concurrently
    }
  })
  async handlePartitionedEvent(payload: any) {
    const { topic, partition, message } = payload;
    console.log(`Processing message from partition ${partition}`);
    
    // You can implement partition-specific logic here
    if (partition === 0) {
      // Handle partition 0 messages
    } else if (partition === 1) {
      // Handle partition 1 messages
    }
    
    // Process the message
  }
}
```

#### Handling Different Message Types from the Same Topic

You can also handle different message types from the same topic:

```typescript
import { Injectable } from '@nestjs/common';
import { SubscribeTo } from '@tinynestjs/kafka';

@Injectable()
export class EventTypeConsumer {
  @SubscribeTo({
    topic: 'all-events',
    groupId: 'event-processor-group'
  })
  async processEvents(payload: any) {
    const { message } = payload;
    const event = JSON.parse(message.value.toString());
    
    // Route event to specific handler based on type
    switch(event.type) {
      case 'USER_CREATED':
        await this.handleUserCreated(event);
        break;
      case 'ORDER_PLACED':
        await this.handleOrderPlaced(event);
        break;
      case 'PAYMENT_PROCESSED':
        await this.handlePaymentProcessed(event);
        break;
      default:
        console.log('Unknown event type:', event.type);
    }
  }
  
  private async handleUserCreated(event: any) {
    // Handle user created event
  }
  
  private async handleOrderPlaced(event: any) {
    // Handle order placed event
  }
  
  private async handlePaymentProcessed(event: any) {
    // Handle payment processed event
  }
}
```

## Using KafkaReplyService (Request-Reply Pattern)

The KafkaReplyService implements a request-reply pattern over Kafka:

```typescript
import { Injectable } from '@nestjs/common';
import { KafkaReplyService } from '@tinynestjs/kafka';

@Injectable()
export class RequestService {
  constructor(private readonly kafkaReplyService: KafkaReplyService) {}

  async makeRequest(data: any) {
    try {
      // Send a request and wait for a reply
      const response = await this.kafkaReplyService.request(
        'request-topic',   // Topic to send the request to
        data,              // Message data
        'reply-topic',     // Topic where the reply will be sent
        10000              // Timeout in milliseconds (default: 30000)
      );
      
      return response;
    } catch (error) {
      if (error.message === 'Request timed out') {
        // Handle timeout
        return { error: 'Request timed out' };
      }
      throw error;
    }
  }
}
```

On the responder side:

```typescript
import { Injectable } from '@nestjs/common';
import { SubscribeTo, KafkaService } from '@tinynestjs/kafka';

@Injectable()
export class ReplyService {
  constructor(private readonly kafkaService: KafkaService) {}

  @SubscribeTo({ topic: 'request-topic' })
  async handleRequest(payload: any) {
    const { message } = payload;
    const messageValue = JSON.parse(message.value.toString());
    
    // Extract headers information
    const { _headers, ...data } = messageValue;
    const { correlationId, replyTo } = _headers;
    
    // Process the request
    const result = await this.processRequest(data);
    
    // Send the reply back to the reply topic
    await this.kafkaService.send(replyTo, [
      {
        value: JSON.stringify({
          correlationId,
          data: result
        }),
      },
    ]);
  }

  private async processRequest(data: any) {
    // Implement your business logic here
    return { processed: true, result: `Processed: ${data}` };
  }
}
```

## Using KafkaTransactionService

The KafkaTransactionService allows you to send messages as part of a transaction, ensuring that either all messages are successfully sent or none are. It's particularly useful for coordinating operations between Kafka and other systems like databases.

### Basic Transaction Example

```typescript
import { Injectable } from '@nestjs/common';
import { KafkaTransactionService } from '@tinynestjs/kafka';

@Injectable()
export class TransactionService {
  constructor(
    private readonly kafkaTransactionService: KafkaTransactionService
  ) {}

  async performTransaction(data1: any, data2: any) {
    try {
      await this.kafkaTransactionService.runInTransaction(async (transaction) => {
        // Send multiple messages as part of a single transaction
        await transaction.send({
          topic: 'first-topic',
          messages: [{ value: JSON.stringify(data1) }],
        });

        await transaction.send({
          topic: 'second-topic',
          messages: [{ value: JSON.stringify(data2) }],
        });

        // If any error occurs, the transaction will be aborted
        // If everything succeeds, the transaction will be committed
      });

      return { success: true, message: 'Transaction completed successfully' };
    } catch (error) {
      return { success: false, message: error.message };
    }
  }
}
```

### Integrating with Database Transactions

You can coordinate Kafka transactions with database transactions to ensure data consistency across systems. Here's an example with TypeORM:

```typescript
import { Injectable } from '@nestjs/common';
import { KafkaTransactionService } from '@tinynestjs/kafka';
import { InjectRepository } from '@nestjs/typeorm';
import { Repository, DataSource } from 'typeorm';
import { User } from './entities/user.entity';
import { Order } from './entities/order.entity';

@Injectable()
export class OrderProcessingService {
  constructor(
    private readonly kafkaTransactionService: KafkaTransactionService,
    private readonly dataSource: DataSource,
    @InjectRepository(User)
    private readonly userRepository: Repository<User>,
    @InjectRepository(Order)
    private readonly orderRepository: Repository<Order>
  ) {}

  async processOrder(userId: number, orderData: any) {
    // Start a database transaction
    const queryRunner = this.dataSource.createQueryRunner();
    await queryRunner.connect();
    await queryRunner.startTransaction();
    
    try {
      // 1. Verify the user exists
      const user = await this.userRepository.findOne({
        where: { id: userId },
        lock: { mode: 'pessimistic_write' } // Lock the row
      });
      
      if (!user) {
        throw new Error('User not found');
      }
      
      // 2. Create the order in the database
      const order = new Order();
      order.userId = userId;
      order.items = orderData.items;
      order.totalAmount = orderData.totalAmount;
      order.status = 'pending';
      
      const savedOrder = await this.orderRepository.save(order);
      
      // 3. Update user's order count and balance
      user.orderCount += 1;
      user.balance -= orderData.totalAmount;
      
      if (user.balance < 0) {
        throw new Error('Insufficient balance');
      }
      
      await this.userRepository.save(user);
      
      // 4. Save all changes to the database first
      await queryRunner.commitTransaction();
      
      // 5. After the database transaction is committed, send Kafka messages
      // This follows the "Outbox Pattern" approach for better resilience
      try {
        await this.kafkaTransactionService.runInTransaction(async (transaction) => {
          // Send order created event
          await transaction.send({
            topic: 'order-events',
            messages: [{ 
              value: JSON.stringify({
                type: 'ORDER_CREATED',
                orderId: savedOrder.id,
                userId: userId,
                amount: orderData.totalAmount,
                timestamp: new Date().toISOString()
              }) 
            }],
          });
          
          // Send notification event
          await transaction.send({
            topic: 'notification-events',
            messages: [{ 
              value: JSON.stringify({
                type: 'SEND_ORDER_CONFIRMATION',
                userId: userId,
                orderId: savedOrder.id,
                email: user.email,
                timestamp: new Date().toISOString()
              }) 
            }],
          });
        });
      } catch (error) {
        // If Kafka transaction fails after DB is committed, log the error
        // In production, you should use an outbox pattern with retry mechanism
        this.logger.error(`Failed to send Kafka messages for order ${savedOrder.id}: ${error.message}`);
        // The order is already saved, but notifications failed
        // You could add the failed messages to an outbox table for later retry
      }
      
      return { 
        success: true, 
        orderId: savedOrder.id,
        message: 'Order processed successfully' 
      };
    } catch (error) {
      // If any error occurred, roll back the database transaction
      await queryRunner.rollbackTransaction();
      
      // The Kafka transaction is automatically aborted in the runInTransaction method
      // if an error is thrown inside the callback
      
      return { 
        success: false, 
        message: error.message 
      };
    } finally {
      // Release the query runner
      await queryRunner.release();
    }
  }
}
```

### Coordinating Microservice Operations

You can use the transaction service to ensure consistency across microservices:

```typescript
import { Injectable } from '@nestjs/common';
import { KafkaTransactionService } from '@tinynestjs/kafka';
import { HttpService } from '@nestjs/axios';
import { firstValueFrom } from 'rxjs';

@Injectable()
export class PaymentProcessingService {
  constructor(
    private readonly kafkaTransactionService: KafkaTransactionService,
    private readonly httpService: HttpService
  ) {}

  async processPayment(paymentData: {
    orderId: string;
    userId: string;
    amount: number;
    paymentMethod: string;
  }) {
    try {
      // 1. Call the payment gateway service
      const paymentResponse = await firstValueFrom(
        this.httpService.post('https://payment-gateway/process', paymentData)
      );
      
      const transactionId = paymentResponse.data.transactionId;
      
      // 2. If payment succeeded, publish events in a transaction
      await this.kafkaTransactionService.runInTransaction(async (transaction) => {
        // Send payment success event
        await transaction.send({
          topic: 'payment-events',
          messages: [{ 
            value: JSON.stringify({
              type: 'PAYMENT_PROCESSED',
              orderId: paymentData.orderId,
              userId: paymentData.userId,
              amount: paymentData.amount,
              transactionId: transactionId,
              timestamp: new Date().toISOString()
            }) 
          }],
        });
        
        // Send event to update order status
        await transaction.send({
          topic: 'order-events',
          messages: [{ 
            value: JSON.stringify({
              type: 'UPDATE_ORDER_STATUS',
              orderId: paymentData.orderId,
              status: 'paid',
              paymentId: transactionId,
              timestamp: new Date().toISOString()
            }) 
          }],
        });
        
        // Send notification event
        await transaction.send({
          topic: 'notification-events',
          messages: [{ 
            value: JSON.stringify({
              type: 'PAYMENT_CONFIRMATION',
              userId: paymentData.userId,
              orderId: paymentData.orderId,
              amount: paymentData.amount,
              timestamp: new Date().toISOString()
            }) 
          }],
        });
      });
      
      return { 
        success: true, 
        transactionId: transactionId,
        message: 'Payment processed successfully' 
      };
    } catch (error) {
      // The Kafka transaction is automatically aborted in case of an error
      
      return { 
        success: false, 
        message: error.message 
      };
    }
  }
}
```

### Transaction Recovery Pattern

For critical operations, you might want to implement a recovery pattern:

```typescript
import { Injectable, Logger } from '@nestjs/common';
import { KafkaTransactionService } from '@tinynestjs/kafka';
import { InjectRepository } from '@nestjs/typeorm';
import { Repository } from 'typeorm';
import { OutboxMessage } from './entities/outbox-message.entity';

@Injectable()
export class OutboxService {
  private readonly logger = new Logger(OutboxService.name);

  constructor(
    private readonly kafkaTransactionService: KafkaTransactionService,
    @InjectRepository(OutboxMessage)
    private readonly outboxRepository: Repository<OutboxMessage>
  ) {}

  // Method to save a message to the outbox table and attempt to send it
  async saveAndSend(topic: string, message: any, key?: string) {
    // 1. Save the message to the outbox table
    const outboxMessage = new OutboxMessage();
    outboxMessage.topic = topic;
    outboxMessage.key = key || null;
    outboxMessage.value = JSON.stringify(message);
    outboxMessage.status = 'pending';
    outboxMessage.createdAt = new Date();
    
    await this.outboxRepository.save(outboxMessage);
    
    // 2. Try to send the message via Kafka
    try {
      await this.kafkaTransactionService.runInTransaction(async (transaction) => {
        await transaction.send({
          topic,
          messages: [{ 
            key: key,
            value: JSON.stringify(message)
          }],
        });
      });
      
      // 3. If successful, mark the message as sent
      outboxMessage.status = 'sent';
      outboxMessage.sentAt = new Date();
      await this.outboxRepository.save(outboxMessage);
      
      this.logger.log(`Message ${outboxMessage.id} sent successfully`);
    } catch (error) {
      // 4. If sending fails, leave it as pending for retry
      this.logger.error(`Failed to send message ${outboxMessage.id}: ${error.message}`);
    }
    
    return outboxMessage;
  }

  // Recovery process to be called on a schedule
  async processOutboxMessages() {
    // Find all pending messages older than 5 minutes
    const pendingMessages = await this.outboxRepository.find({
      where: {
        status: 'pending',
        createdAt: { 
          $lt: new Date(Date.now() - 5 * 60 * 1000) 
        }
      },
      take: 100,  // Process in batches
    });
    
    if (pendingMessages.length === 0) {
      return { processed: 0 };
    }
    
    let successCount = 0;
    
    for (const message of pendingMessages) {
      try {
        await this.kafkaTransactionService.runInTransaction(async (transaction) => {
          await transaction.send({
            topic: message.topic,
            messages: [{ 
              key: message.key,
              value: message.value
            }],
          });
        });
        
        // Mark as sent
        message.status = 'sent';
        message.sentAt = new Date();
        await this.outboxRepository.save(message);
        
        successCount++;
        this.logger.log(`Recovery: Message ${message.id} sent successfully`);
      } catch (error) {
        // Increment retry count
        message.retryCount = (message.retryCount || 0) + 1;
        
        // Mark as failed after too many retries
        if (message.retryCount >= 5) {
          message.status = 'failed';
          message.error = error.message;
        }
        
        await this.outboxRepository.save(message);
        
        this.logger.error(`Recovery: Failed to send message ${message.id}: ${error.message}`);
      }
    }
    
    return {
      processed: pendingMessages.length,
      successful: successCount,
      failed: pendingMessages.length - successCount
    };
  }
}
```

### Best Practices for Transaction Service

1. **Keep Transactions Short**: Kafka transactions have a default timeout. Avoid long-running operations inside the transaction callback.

2. **Handle Transaction Failures**: Always implement proper error handling for cases when transactions fail.

3. **Idempotent Consumers**: Ensure your consumers are idempotent, as messages might be received multiple times in case of retries.

4. **Monitor Transaction Status**: Implement proper logging and monitoring for transaction status to quickly identify issues.

5. **Consider Message Ordering**: Remember that Kafka guarantees order within a single partition. If order is important, ensure messages go to the same partition.

### Coordinating Database and Kafka Transactions

When working with both database and Kafka transactions, there are several patterns you can use to ensure data consistency:

#### Pattern 1: Kafka Transaction after Database Commit (Recommended)

This pattern commits the database transaction first, then performs the Kafka transaction. It's recommended for most use cases because:

- Database changes are persisted regardless of Kafka availability
- It follows the "outbox pattern" approach, which is more resilient
- It avoids long database locks during Kafka operations

```typescript
// Start a database transaction
const queryRunner = this.dataSource.createQueryRunner();
await queryRunner.connect();
await queryRunner.startTransaction();

try {
  // Perform database operations
  // ...
  
  // Commit database changes first
  await queryRunner.commitTransaction();
  
  // Then perform Kafka transaction
  try {
    await this.kafkaTransactionService.runInTransaction(async (transaction) => {
      // Send events
      // ...
    });
  } catch (kafkaError) {
    // If Kafka transaction fails, the database changes are already committed
    // Log the error and use an outbox pattern for retry
    logger.error('Kafka transaction failed, events not sent:', kafkaError);
  }
  
  return { success: true };
} catch (dbError) {
  // Roll back database transaction on error
  await queryRunner.rollbackTransaction();
  return { success: false, error: dbError.message };
} finally {
  // Always release the queryRunner
  await queryRunner.release();
}
```

#### Pattern 2: Database Operations inside Kafka Transaction

This pattern is not recommended for most use cases because:
- Database operations are typically slower and could cause Kafka transaction timeouts
- It increases the risk of distributed deadlocks

```typescript
// NOT RECOMMENDED for most use cases
try {
  await this.kafkaTransactionService.runInTransaction(async (transaction) => {
    // Perform database operations
    await this.repository.save(entity);
    
    // Send Kafka messages
    await transaction.send({
      topic: 'topic',
      messages: [{ value: JSON.stringify(data) }],
    });
  });
} catch (error) {
  // Handle errors
}
```

#### Pattern 3: True Distributed Transactions with Two-Phase Commit

For critical systems requiring true atomicity across different systems, you might need a two-phase commit coordinator:

```typescript
// This is a simplified example - real 2PC would be more complex
async performDistributedTransaction(data) {
  const transactionId = generateUniqueId();
  
  // Phase 1: Prepare
  try {
    // Prepare database (acquire locks but don't commit)
    await this.prepareDatabase(transactionId, data);
    
    // Prepare Kafka transaction
    await this.prepareKafkaTransaction(transactionId, data);
    
    // Phase 2: Commit
    await this.commitDatabase(transactionId);
    await this.commitKafka(transactionId);
    
    return { success: true };
  } catch (error) {
    // Rollback both if any step fails
    await this.rollbackDatabase(transactionId);
    await this.rollbackKafka(transactionId);
    return { success: false, error: error.message };
  }
}
```

#### Pattern 4: Outbox Pattern (Most Robust)

The outbox pattern ensures eventual consistency by storing messages in a database table first, then having a separate process that reads from this table and publishes to Kafka:

```typescript
async processOrder(data) {
  // Start database transaction
  const queryRunner = this.dataSource.createQueryRunner();
  await queryRunner.connect();
  await queryRunner.startTransaction();
  
  try {
    // 1. Save order to database
    const order = await this.orderRepository.save(new Order(data));
    
    // 2. Store outgoing messages in an outbox table
    await this.outboxRepository.save([
      {
        topic: 'order-events',
        key: order.id.toString(),
        payload: JSON.stringify({
          type: 'ORDER_CREATED',
          orderId: order.id
        }),
        status: 'pending'
      },
      {
        topic: 'notification-events',
        key: order.id.toString(),
        payload: JSON.stringify({
          type: 'NOTIFY_CUSTOMER',
          orderId: order.id
        }),
        status: 'pending'
      }
    ]);
    
    // 3. Commit database transaction
    await queryRunner.commitTransaction();
    
    // 4. A separate process/service will read from the outbox table
    // and publish messages to Kafka, then mark them as 'published'
    
    return { success: true, orderId: order.id };
  } catch (error) {
    await queryRunner.rollbackTransaction();
    return { success: false, error: error.message };
  } finally {
    await queryRunner.release();
  }
}

// Separate process or scheduled job
@Cron('*/5 * * * * *') // Run every 5 seconds
async publishOutboxMessages() {
  const pendingMessages = await this.outboxRepository.find({ 
    where: { status: 'pending' },
    take: 100
  });
  
  for (const message of pendingMessages) {
    try {
      await this.kafkaService.send(message.topic, [{
        key: message.key,
        value: message.payload
      }]);
      
      // Mark as published
      message.status = 'published';
      message.publishedAt = new Date();
      await this.outboxRepository.save(message);
    } catch (error) {
      // Log error and retry next time
      this.logger.error(`Failed to publish message ${message.id}: ${error.message}`);
    }
  }
}
```

### Transaction Isolation Levels

For database transactions, it's important to understand isolation levels when coordinating with Kafka transactions:

- **Read Uncommitted**: Lowest level, allows dirty reads but fastest performance
- **Read Committed**: Prevents dirty reads, common default
- **Repeatable Read**: Prevents non-repeatable reads, higher isolation
- **Serializable**: Highest isolation, prevents all concurrency issues but lowest performance

Select the appropriate isolation level based on your consistency requirements.

## Error Handling

Consumer handlers can retry failed processing and publish exhausted failures to
a dead-letter topic. Retry and DLQ settings can be configured globally under
`consumer` or per handler through `@HandleKafkaError`.

```typescript
import { Injectable } from '@nestjs/common';
import { SubscribeTo, HandleKafkaError } from '@tinynestjs/kafka';

@Injectable()
export class RobustConsumer {
  @SubscribeTo({ topic: 'important-topic' })
  @HandleKafkaError({
    retry: true,
    retryCount: 3,
    retryDelay: 250,
    dlqTopic: 'important-topic.dlq',
  })
  async processMessage(payload: any) {
    const { message } = payload;
    const value = message.value.toString();
    
    // Your processing logic here
    // If an error is thrown, it will be caught by the HandleKafkaError decorator
  }
}
```

DLQ messages include the original topic, partition, offset, handler name,
serialized message value, and error message. Headers also include original topic,
partition, offset, and handler metadata so downstream processors can inspect or
replay failures.

## Configuration Options

The KafkaModule accepts the following configuration options:

| Option | Description |
|--------|-------------|
| `brokers` | Array of Kafka broker addresses |
| `clientId` | Client ID for the Kafka connection |
| `ssl` | Whether to use SSL for the Kafka connection |
| `sasl` | SASL authentication configuration |
| `sasl.mechanism` | SASL mechanism ('plain', 'scram-sha-256', 'scram-sha-512') |
| `sasl.username` | SASL username |
| `sasl.password` | SASL password |
| `connectionTimeout` | Connection timeout in milliseconds |
| `requestTimeout` | Request timeout in milliseconds |
| `retry` | Retry configuration |
| `retry.initialRetryTime` | Initial retry time in milliseconds |
| `retry.retries` | Number of retries |
| `consumer` | Consumer configuration |
| `consumer.groupId` | Consumer group ID |
| `consumer.sessionTimeout` | Consumer session timeout |
| `consumer.heartbeatInterval` | Consumer heartbeat interval |
| `consumer.maxBytesPerPartition` | Maximum bytes per partition |
| `consumer.run.partitionsConsumedConcurrently` | Number of partitions processed concurrently by each consumer |
| `consumer.retry` | Enable handler retry globally, or provide retry options |
| `consumer.retryCount` | Number of handler retries when `consumer.retry` is true |
| `consumer.retryDelay` | Delay between handler retries in milliseconds |
| `consumer.dlqTopic` | Global dead-letter topic for exhausted handler failures |
| `producer` | Producer configuration |
| `producer.idempotent` | Whether to use idempotent producer |
| `producer.transactionTimeout` | Transaction timeout |
| `producer.maxInFlightRequests` | Maximum in-flight requests |
| `producer.allowAutoTopicCreation` | Whether to allow auto topic creation |
| `producer.connectRetry` | Producer connection retry options |
| `transaction` | Transactional producer configuration |
| `transaction.transactionalId` | Transactional producer ID |

## Contributing

We welcome contributions to TinyNestJS Kafka! There are many ways to contribute, from writing tutorials or blog posts, improving the documentation, submitting bug reports and feature requests, or writing code that can be incorporated into the project.

### Getting Started

1. Fork the repository on GitHub
2. Clone your fork to your local machine
   ```bash
   git clone https://github.com/yourusername/tinynestjs-kafka.git
   cd tinynestjs-kafka
   ```
3. Install dependencies
   ```bash
   npm install
   ```
4. Create a new branch for your feature or bugfix
   ```bash
   git checkout -b feature/your-feature-name
   ```

### Development Workflow

1. Make your changes to the codebase
2. Add tests for your changes
3. Run the tests to ensure they pass
   ```bash
   npm test
   ```
4. Commit your changes with a clear commit message
   ```bash
   git commit -m "feat: add new feature"
   ```
5. Push your branch to your fork
   ```bash
   git push origin feature/your-feature-name
   ```
6. Submit a pull request from your fork to the main repository

### Commit Message Guidelines

We follow the [Conventional Commits](https://www.conventionalcommits.org/) specification for our commit messages:

- `feat:` A new feature
- `fix:` A bug fix
- `docs:` Documentation only changes
- `style:` Changes that do not affect the meaning of the code (formatting, etc)
- `refactor:` A code change that neither fixes a bug nor adds a feature
- `perf:` A code change that improves performance
- `test:` Adding missing tests or correcting existing tests
- `chore:` Changes to the build process or auxiliary tools

### Pull Request Process

1. Update the README.md or other documentation with details of changes if appropriate
2. Update the version number in package.json following [Semantic Versioning](https://semver.org/)
3. Your pull request will be reviewed by maintainers, who may request changes
4. Once approved, your pull request will be merged

### Code of Conduct

Please note that this project adheres to a [Code of Conduct](CODE_OF_CONDUCT.md). By participating in this project, you agree to abide by its terms.

### Development Environment Setup

To set up a local development environment with Kafka for testing:

1. Use Docker to start a Kafka instance:
   ```bash
   docker-compose up -d
   ```
   
   Example docker-compose.yml:
   ```yaml
   version: '3'
   services:
     zookeeper:
       image: confluentinc/cp-zookeeper:latest
       ports:
         - "2181:2181"
       environment:
         ZOOKEEPER_CLIENT_PORT: 2181
     
     kafka:
       image: confluentinc/cp-kafka:latest
       depends_on:
         - zookeeper
       ports:
         - "9092:9092"
       environment:
         KAFKA_BROKER_ID: 1
         KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
         KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
         KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
   ```

2. Create test topics:
   ```bash
   docker exec -it <kafka-container-id> kafka-topics --create --topic test-topic --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
   ```

3. Run the test suite:
   ```bash
   npm test
   ```

## License

TinyNestJS Kafka is licensed under the MIT License - see below for details.

### MIT License

Copyright (c) 2023 TinyNestJS

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.

### Third-Party Dependencies

TinyNestJS Kafka uses the following third-party dependencies, each with their own licenses:

- [KafkaJS](https://github.com/tulios/kafkajs) - MIT License
- [NestJS](https://nestjs.com/) - MIT License
- [uuid](https://github.com/uuidjs/uuid) - MIT License

## Support

If you find a bug or have a feature request, please open an issue on the [GitHub repository](https://github.com/tinynestjs/kafka/issues).

For questions or discussions about using TinyNestJS Kafka, please use:
- [GitHub Discussions](https://github.com/tinynestjs/kafka/discussions)
- [Stack Overflow](https://stackoverflow.com/questions/tagged/tinynestjs-kafka) with the tag `tinynestjs-kafka`

## Acknowledgements

Special thanks to all contributors who have helped make this project possible.
