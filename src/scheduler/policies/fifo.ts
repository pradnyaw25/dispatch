import type { Job } from "../../db/store";
import type { PickContext, Policy } from "../types";

/**
 * First in, first out by creation time. The baseline every other policy is
 * measured against.
 *
 * A retried job keeps its original place in line because ordering is by
 * `createdAt`, not `queuedAt`. That is a deliberate starting point and the
 * first variation worth measuring in the simulator.
 */
export class FifoPolicy implements Policy {
  readonly name = "fifo";

  pick(ready: Job[], _ctx: PickContext): Job | null {
    let best: Job | null = null;
    for (const job of ready) {
      if (
        best === null ||
        job.createdAt < best.createdAt ||
        (job.createdAt === best.createdAt && job.id < best.id)
      ) {
        best = job;
      }
    }
    return best;
  }
}
