import type { Logger } from '../application/ports';

/** Runs `tick` repeatedly (never overlapping itself) until stopped; errors are logged, never fatal. */
export class PollingWorker {
  private running = false;
  private loop?: Promise<void>;
  private wake?: () => void;

  constructor(private readonly name: string, private readonly intervalMs: number, private readonly tick: () => Promise<unknown>, private readonly logger: Logger) {}

  start(): void {
    if (this.running) return;
    this.running = true;
    this.loop = (async () => {
      while (this.running) {
        try {
          await this.tick();
        } catch (error) {
          this.logger.warn('worker.tick_failed', { worker: this.name, error: (error as Error).message });
        }
        if (!this.running) break;
        await new Promise<void>((resolve) => {
          const t = setTimeout(resolve, this.intervalMs);
          this.wake = () => { clearTimeout(t); resolve(); };
        });
      }
    })();
  }

  async stop(): Promise<void> {
    this.running = false;
    this.wake?.();
    await this.loop;
  }
}
