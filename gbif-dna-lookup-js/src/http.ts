import { LookupError } from './types.js';

export type FetchLike = typeof fetch;

export interface HttpOptions {
  /** Extra request headers, e.g. Authorization */
  headers?: Record<string, string>;
  /** Per request timeout; default 10000 ms */
  timeoutMs?: number;
  /** Defaults to the global fetch */
  fetch?: FetchLike;
}

export interface ChunkOptions {
  /** Ids per request; default depends on the store */
  chunkSize?: number;
  /** Requests in flight at once for a large batch; default 4 */
  concurrency?: number;
}

export class Http {
  private readonly headers: Record<string, string>;
  private readonly timeoutMs: number;
  private readonly fetchFn: FetchLike;

  constructor(options: HttpOptions = {}) {
    this.headers = options.headers ?? {};
    this.timeoutMs = options.timeoutMs ?? 10_000;
    this.fetchFn = options.fetch ?? globalThis.fetch;
    if (typeof this.fetchFn !== 'function') {
      throw new Error('No fetch available: use Node 20+ or pass options.fetch');
    }
  }

  /** @returns the parsed JSON body, or undefined for a 404 */
  async json<T>(url: string, init: { method?: string; body?: unknown } = {}): Promise<T | undefined> {
    let res: Response;
    try {
      res = await this.fetchFn(url, {
        method: init.method ?? 'GET',
        headers: {
          Accept: 'application/json',
          ...(init.body !== undefined ? { 'Content-Type': 'application/json' } : {}),
          ...this.headers,
        },
        body: init.body !== undefined ? JSON.stringify(init.body) : undefined,
        signal: AbortSignal.timeout(this.timeoutMs),
      });
    } catch (e) {
      throw new LookupError(`Request failed: ${redact(url)}`, { cause: e });
    }
    if (res.status === 404) {
      await res.body?.cancel();
      return undefined;
    }
    if (!res.ok) {
      const text = await res.text().catch(() => '');
      throw new LookupError(`HTTP ${res.status} from ${redact(url)}${text ? `: ${text.slice(0, 300)}` : ''}`, {
        status: res.status,
      });
    }
    try {
      return (await res.json()) as T;
    } catch (e) {
      throw new LookupError(`Invalid JSON from ${redact(url)}`, { cause: e });
    }
  }
}

/** Keeps errors short: drops the query string, which may hold hundreds of row keys. */
function redact(url: string): string {
  const q = url.indexOf('?');
  return q < 0 ? url : `${url.slice(0, q)}?...`;
}

export function trimSlash(url: string): string {
  return url.replace(/\/+$/, '');
}

export function chunk<T>(items: readonly T[], size: number): T[][] {
  const out: T[][] = [];
  for (let i = 0; i < items.length; i += size) out.push(items.slice(i, i + size));
  return out;
}

/** Runs fn over the items with at most `concurrency` in flight; results in input order. */
export async function mapLimit<T, R>(items: readonly T[], concurrency: number, fn: (item: T) => Promise<R>): Promise<R[]> {
  const results = new Array<R>(items.length);
  let next = 0;
  const worker = async () => {
    while (next < items.length) {
      const i = next++;
      results[i] = await fn(items[i]!);
    }
  };
  await Promise.all(Array.from({ length: Math.min(Math.max(1, concurrency), items.length) }, worker));
  return results;
}
