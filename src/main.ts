import 'reflect-metadata';
import { NestFactory } from '@nestjs/core';
import type { NestExpressApplication } from '@nestjs/platform-express';
import { AppModule } from './app.module';
import { loadConfig } from './infrastructure/config/config';

async function bootstrap(): Promise<void> {
  const config = loadConfig();
  const app = await NestFactory.create<NestExpressApplication>(AppModule, { logger: ['error', 'warn'], bodyParser: true });
  app.useBodyParser('json', { limit: '100kb' });
  app.enableShutdownHooks(); // SIGTERM / SIGINT -> beforeApplicationShutdown (stop consumer, finish in-flight) -> close HTTP -> close pool
  await app.listen(config.port, '0.0.0.0');
  process.stdout.write(JSON.stringify({ ts: new Date().toISOString(), level: 'info', msg: 'http.listening', port: config.port }) + '\n');
}

bootstrap().catch((error) => {
  process.stderr.write(JSON.stringify({ level: 'fatal', msg: 'bootstrap.failed', error: (error as Error).message }) + '\n');
  process.exit(1);
});
