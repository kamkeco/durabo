// The `network` fixture: fault proxies between processes and PostgreSQL, closed at teardown.

import type { FixtureDefinitions, TestFixtures } from 'e2e';

import { EVIDENCE, type EvidenceSource } from '../support/evidence.ts';
import { FaultProxy, type ProxyMode } from '../support/proxy.ts';
import type { DbFixture, TestDb } from './db.ts';

export type { FaultProxy, ProxyMode, ProxyStats } from '../support/proxy.ts';

export class Network implements EvidenceSource {
  readonly #db: TestDb;
  readonly #proxies: FaultProxy[] = [];

  constructor(db: TestDb) {
    this.#db = db;
  }

  /**
   * A proxy in front of the test database's server (or `url`'s). Hand `proxy.url` to the process
   * to partition; switch with `proxy.blackhole()`, `proxy.reset()` and `proxy.pass()`.
   */
  async proxy(options: { name?: string; mode?: ProxyMode; url?: string } = {}): Promise<FaultProxy> {
    const proxy = await FaultProxy.start({
      name: options.name ?? `proxy${this.#proxies.length + 1}`,
      url: options.url ?? this.#db.url,
      ...(options.mode === undefined ? {} : { mode: options.mode }),
    });
    this.#proxies.push(proxy);
    return proxy;
  }

  get all(): readonly FaultProxy[] {
    return this.#proxies;
  }

  async closeAll(): Promise<void> {
    await Promise.all(this.#proxies.map((proxy) => proxy.close()));
  }

  [EVIDENCE](): string {
    return this.#proxies.map((proxy) => proxy[EVIDENCE]()).join('\n');
  }
}

export interface NetworkFixture {
  /** TCP proxies with pass, blackhole and reset modes. */
  network: Network;
}

export const networkFixture: FixtureDefinitions<TestFixtures & DbFixture, NetworkFixture> = {
  network: async ({ db }, use) => {
    const network = new Network(db);
    try {
      await use(network);
    } finally {
      await network.closeAll();
    }
  },
};
