import { DynamicModule, Module, Provider } from "@nestjs/common";
import { DiscoveryModule } from "@nestjs/core";
import { KafkaService } from "./kafka.service";
import { KafkaConsumerService } from "./kafka-consumer.service";
import { KafkaModuleOptions } from "./interfaces/kafka-options.interface";
import { KafkaReplyService } from "./kafka-reply.service";
import { KafkaTransactionService } from "./kafka-transaction.service";
import { KAFKA_MODULE_OPTIONS } from "./constants";

const KAFKA_PROVIDERS = [
  KafkaService,
  KafkaConsumerService,
  KafkaReplyService,
  KafkaTransactionService,
];

@Module({})
export class KafkaModule {
  static forRoot(options: KafkaModuleOptions): DynamicModule {
    const providers: Provider[] = [
      {
        provide: KAFKA_MODULE_OPTIONS,
        useValue: options,
      },
      ...KAFKA_PROVIDERS,
    ];

    return {
      module: KafkaModule,
      imports: [DiscoveryModule],
      providers,
      exports: KAFKA_PROVIDERS,
    };
  }

  static forRootAsync(options: {
    useFactory: (
      ...args: any[]
    ) => Promise<KafkaModuleOptions> | KafkaModuleOptions;
    inject?: any[];
  }): DynamicModule {
    const providers: Provider[] = [
      {
        provide: KAFKA_MODULE_OPTIONS,
        useFactory: options.useFactory,
        inject: options.inject || [],
      },
      ...KAFKA_PROVIDERS,
    ];

    return {
      module: KafkaModule,
      imports: [DiscoveryModule],
      providers,
      exports: KAFKA_PROVIDERS,
    };
  }
}
