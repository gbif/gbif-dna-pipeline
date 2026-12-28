/**
 * The bundle entry point: one dependency-free file defining a global `run`.
 *
 * For a GraalJS host: one evaluated script with `occurrence`, `context` and `hits` as globals,
 * which then calls `run(occurrence, context, hits)`. `gbif/pragma-ws` demonstrated that shape as
 * a way of running identification logic inside pipelines; nothing here embeds GraalJS today, so
 * this keeps the option open rather than serving a current consumer.
 *
 * There is no module loader in such a host, so this is built with esbuild as an IIFE and `tsc` is
 * not enough — it cannot bundle to a single file. That is the second devDependency, and the
 * reason for it.
 *
 * `test/bundle.test.ts` loads the output the same way, in `node:vm`, and asserts it gives the
 * same answer as the module build. A bundle that drifts from the module is the failure mode this
 * guards.
 */
import { run } from './index.js';

(globalThis as Record<string, unknown>)['run'] = run;
