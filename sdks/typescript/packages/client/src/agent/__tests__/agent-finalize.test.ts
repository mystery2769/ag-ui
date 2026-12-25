import { Observable, Subject, of, throwError } from "rxjs";
import { AbstractAgent } from "@/agent";
import {
  BaseEvent,
  EventType,
  RunAgentInput,
  RunFinishedEvent,
  RunStartedEvent,
} from "@ag-ui/core";
import { setImmediate as waitImmediate } from "node:timers/promises";

class SnapshotAgent extends AbstractAgent {
  run(input: RunAgentInput): Observable<BaseEvent> {
    return of(
      {
        type: EventType.RUN_STARTED,
        threadId: input.threadId,
        runId: input.runId,
      } as RunStartedEvent,
      { type: EventType.STATE_SNAPSHOT, snapshot: { value: input.runId } } as BaseEvent,
      {
        type: EventType.RUN_FINISHED,
        threadId: input.threadId,
        runId: input.runId,
        outcome: { type: "success" },
      } as RunFinishedEvent,
    );
  }

  protected connect(input: RunAgentInput): Observable<BaseEvent> {
    return this.run(input);
  }
}

class HangingAgent extends AbstractAgent {
  public subject = new Subject<BaseEvent>();

  run(_input: RunAgentInput): Observable<BaseEvent> {
    return this.subject.asObservable();
  }

  protected connect(input: RunAgentInput): Observable<BaseEvent> {
    return this.run(input);
  }
}

class FailingAgent extends AbstractAgent {
  constructor(private readonly error: Error) {
    super();
    this.debug = false;
  }

  run(input: RunAgentInput): Observable<BaseEvent> {
    return new Observable<BaseEvent>((subscriber) => {
      subscriber.next({
        type: EventType.RUN_STARTED,
        threadId: input.threadId,
        runId: input.runId,
      } as RunStartedEvent);
      subscriber.error(this.error);
    });
  }

  protected connect(input: RunAgentInput): Observable<BaseEvent> {
    return this.run(input);
  }
}

async function settledWhilePending(promise: Promise<unknown>): Promise<boolean> {
  return Promise.race([promise.then(() => true, () => true), waitImmediate(false)]);
}

describe("async onRunFinalized ordering", () => {
  it.each(["runAgent", "connectAgent"] as const)(
    "%s waits for an async onRunFinalized mutation before a later sequential run",
    async (method) => {
      const agent = new SnapshotAgent({ threadId: "demo", debug: false });
      const entered = Promise.withResolvers<void>();
      const release = Promise.withResolvers<void>();
      const applied = Promise.withResolvers<void>();

      const first = agent[method](
        { runId: "first" },
        {
          async onRunFinalized() {
            entered.resolve();
            await release.promise;
            return { state: { value: "first-finalized" } };
          },
          onStateChanged({ state }) {
            if (state.value === "first-finalized") applied.resolve();
          },
        },
      );

      await entered.promise;
      expect(await settledWhilePending(first)).toBe(false);

      release.resolve();
      await first;
      await applied.promise;
      expect(agent.state).toEqual({ value: "first-finalized" });

      await agent[method]({ runId: "second" });
      expect(agent.state).toEqual({ value: "second" });
    },
  );

  it.each(["runAgent", "connectAgent"] as const)(
    "detachActiveRun waits for async onRunFinalized after %s",
    async (method) => {
      const agent = new HangingAgent({ threadId: "demo", debug: false });
      const entered = Promise.withResolvers<void>();
      const release = Promise.withResolvers<void>();
      const started = Promise.withResolvers<void>();

      const run = agent[method](
        { runId: "detach-async" },
        {
          onRunStartedEvent() {
            started.resolve();
          },
          async onRunFinalized() {
            entered.resolve();
            await release.promise;
            return { state: { value: "first-finalized" } };
          },
        },
      );

      await vi.waitFor(() => expect(agent.subject.observed).toBe(true));
      agent.subject.next({
        type: EventType.RUN_STARTED,
        threadId: "demo",
        runId: "detach-async",
      } as RunStartedEvent);
      await started.promise;

      const detached = agent.detachActiveRun();
      await entered.promise;
      expect(await settledWhilePending(detached)).toBe(false);
      expect(await settledWhilePending(run)).toBe(false);

      release.resolve();
      await detached;
      await run;
      expect(agent.state).toEqual({ value: "first-finalized" });
      expect(agent.isRunning).toBe(false);
    },
  );

  it("still applies a synchronous onRunFinalized mutation before runAgent resolves", async () => {
    const agent = new SnapshotAgent({ threadId: "demo", debug: false });
    const order: string[] = [];

    await agent.runAgent(
      { runId: "sync" },
      {
        onRunFinalized() {
          order.push("finalized");
          return { state: { value: "sync-finalized" } };
        },
      },
    );
    order.push("resolved");

    expect(order).toEqual(["finalized", "resolved"]);
    expect(agent.state).toEqual({ value: "sync-finalized" });
  });

  it("does not deadlock when detachActiveRun is called from onRunFinalized", async () => {
    const agent = new SnapshotAgent({ threadId: "demo", debug: false });

    await expect(
      agent.runAgent(
        { runId: "nested-detach" },
        {
          async onRunFinalized() {
            await agent.detachActiveRun();
            return { state: { value: "nested-detach" } };
          },
        },
      ),
    ).resolves.toEqual({ result: undefined, newMessages: [] });
    expect(agent.state).toEqual({ value: "nested-detach" });
  });

  it.each(["runAgent", "connectAgent"] as const)(
    "%s still finalizes after a stream error and waits for the async mutation",
    async (method) => {
      const error = new Error("stream failed");
      const agent = new FailingAgent(error);
      const entered = Promise.withResolvers<void>();
      const release = Promise.withResolvers<void>();
      const onRunFinalized = vi.fn(async () => {
        entered.resolve();
        await release.promise;
        return { state: { value: "failed-finalized" } };
      });

      const logged = vi.spyOn(console, "error").mockImplementation(() => undefined);
      try {
        const run = agent[method]({ runId: "failed" }, { onRunFinalized });
        await entered.promise;
        expect(await settledWhilePending(run)).toBe(false);

        release.resolve();
        await expect(run).rejects.toBe(error);
        expect(onRunFinalized).toHaveBeenCalledTimes(1);
        expect(agent.state).toEqual({ value: "failed-finalized" });
        expect(agent.isRunning).toBe(false);

        await agent[method]({ runId: "failed" }, { onRunFinalized: vi.fn() }).catch(() => undefined);
      } finally {
        logged.mockRestore();
      }
    },
  );

  it("waits for async onRunFinalized after an abort error", async () => {
    const abort = Object.assign(new Error("The operation was aborted."), { name: "AbortError" });
    class AbortAgent extends AbstractAgent {
      run(): Observable<BaseEvent> {
        return throwError(() => abort);
      }
    }

    const agent = new AbortAgent({ threadId: "demo", debug: false });
    const entered = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();

    const run = agent.runAgent(
      { runId: "aborted" },
      {
        async onRunFinalized() {
          entered.resolve();
          await release.promise;
          return { state: { value: "abort-finalized" } };
        },
      },
    );

    await entered.promise;
    expect(await settledWhilePending(run)).toBe(false);
    release.resolve();
    await expect(run).resolves.toEqual({ result: undefined, newMessages: [] });
    expect(agent.state).toEqual({ value: "abort-finalized" });
  });
});
