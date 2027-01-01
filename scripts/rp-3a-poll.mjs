// Bound both the predicate and the interval. A timeout must also stop the
// losing poll loop, even if its last asynchronous check resolves much later.
import { setTimeout as sleep } from "node:timers/promises";

export function pollUntil(predicate, ms) {
  const controller = new AbortController();
  const { signal } = controller;
  const check = async () => {
    while (!signal.aborted && !await predicate()) {
      await sleep(10, undefined, { signal });
    }
  };
  const timeout = sleep(ms, undefined, { signal }).then(() => { throw new Error("deadline"); });
  return Promise.race([check(), timeout]).finally(() => controller.abort());
}
