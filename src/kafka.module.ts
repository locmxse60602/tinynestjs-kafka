import { DynamicModule, Module, Provider } from '@nestjs/common';
import { KafkaService } from './kafka.service';
import { KafkaConsumerService } from './kafka-consumer.service';
import { KafkaModuleOptions } from './interfaces/kafka-options.interface';
import { KafkaReplyService } from './kafka-reply.service';
import { KafkaTransactionService } from './kafka-transaction.service';
@Module({})
export class KafkaModule {
  static forRoot(options: KafkaModuleOptions): DynamicModule {
    const providers: Provider[] = [
      {
        provide: 'TINYNESTJS_KAFKA_MODULE_OPTIONS',
        useValue: options,
      },
      KafkaService,
      KafkaConsumerService,
    ];

    return {
      module: KafkaModule,
      providers,
      exports: [KafkaService, KafkaConsumerService],
    };
  }

  static forRootAsync(options: {
    useFactory: (...args: any[]) => Promise<KafkaModuleOptions> | KafkaModuleOptions;
    inject?: any[];
  }): DynamicModule {
    const providers: Provider[] = [
      {
        provide: 'TINYNESTJS_KAFKA_MODULE_OPTIONS',
        useFactory: options.useFactory,
        inject: options.inject || [],
      },
      KafkaService,
      KafkaConsumerService,
    ];

    return {
      module: KafkaModule,
      providers,
      exports: [KafkaService, KafkaConsumerService, KafkaReplyService, KafkaTransactionService],
    };
  }
}