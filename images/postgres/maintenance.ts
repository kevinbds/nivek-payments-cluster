// What the checkpointer and autovacuum processes do in a normal server. Here
// there is a single process, so somebody has to ask for it.

import { type Engine, EngineCrash } from './engine.ts';
import type { PgData } from './pgdata.ts';
import type { Pooler } from './pooler.ts';

export interface MaintenanceOptions {
  /** Log written since the last checkpoint that starts the next one. It bounds the disk and the recovery time. */
  walBytes: number;
  /** How often tables are examined. */
  vacuumMs: number;
}

export const DEFAULTS: MaintenanceOptions = { walBytes: 16 << 20, vacuumMs: 30_000 };

const CHECK_MS = 1000;

/** The conditions of autovacuum, with its default settings. */
const NEEDY = `
  select format('%I.%I', s.schemaname, s.relname),
         s.n_dead_tup > 50 + 0.2 * greatest(c.reltuples, 0) or s.n_ins_since_vacuum > 1000 + 0.2 * greatest(c.reltuples, 0),
         s.n_mod_since_analyze > 50 + 0.1 * greatest(c.reltuples, 0)
  from pg_stat_all_tables s join pg_class c on c.oid = s.relid
  where c.relkind in ('r', 'm', 't') and s.schemaname not like 'pg_temp%'`;

export class Maintenance {
  readonly stats = { checkpoints: 0, vacuums: 0, ms: 0 };
  readonly #engine: Engine;
  readonly #data: PgData;
  readonly #pooler: Pooler;
  readonly #options: MaintenanceOptions;
  #checkpointAt = 0;
  #vacuumAt = performance.now();
  #busy = false;
  #stopped = false;
  #timer: ReturnType<typeof setInterval> | undefined;

  constructor(engine: Engine, data: PgData, pooler: Pooler, options: Partial<MaintenanceOptions> = {}) {
    this.#engine = engine;
    this.#data = data;
    this.#pooler = pooler;
    this.#options = { ...DEFAULTS, ...options };
  }

  start(log: (line: string) => void): void {
    this.#timer = setInterval(() => {
      if (this.#busy) return;
      this.#busy = true;
      this.run()
        .catch((err: unknown) => {
          // The pooler refuses what is left when the pod stops.
          if (!this.#stopped) log(`maintenance: ${String(err)}`);
        })
        .finally(() => (this.#busy = false));
    }, CHECK_MS);
  }

  stop(): void {
    this.#stopped = true;
    clearInterval(this.#timer);
  }

  /** Does what is due. Each step waits in line with the clients. */
  async run(): Promise<void> {
    if (this.#data.stats.walBytes - this.#checkpointAt >= this.#options.walBytes) {
      await this.#step('checkpoint');
      this.#checkpointAt = this.#data.stats.walBytes;
      this.stats.checkpoints++;
    }
    if (performance.now() - this.#vacuumAt < this.#options.vacuumMs) return;
    this.#vacuumAt = performance.now();
    let tables: string[][] = [];
    await this.#pooler.exclusive(async () => {
      // Postgres writes its counters down once per second at most.
      await this.#engine.command('select pg_stat_force_next_flush()');
      tables = await this.#engine.command(NEEDY);
    });
    const failed: Error[] = [];
    for (const [name = '', vacuum, analyze] of tables) {
      try {
        if (vacuum === 't') await this.#step(`vacuum ${analyze === 't' ? '(analyze) ' : ''}${name}`);
        else if (analyze === 't') await this.#step(`analyze ${name}`);
        else continue;
        this.stats.vacuums++;
      } catch (err) {
        // One table with a broken index, or that was just dropped, is no reason to let the others grow.
        if (err instanceof EngineCrash) throw err;
        failed.push(err as Error);
      }
    }
    if (failed.length > 0) throw new AggregateError(failed, failed.map((err) => err.message).join('; '));
  }

  async #step(sql: string): Promise<void> {
    await this.#pooler.exclusive(async () => {
      const start = performance.now();
      await this.#engine.command(sql);
      this.stats.ms += performance.now() - start;
    });
  }
}
