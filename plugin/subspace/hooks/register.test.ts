// Tests of the subspace hooks module: `claude plugin test plugin/subspace`.
// The hooks here stand for the engine and for the relay's socket.
import type { On } from "claude-code";
import { expect, mock, test } from "claude-code/testing";

type MockClock = ReturnType<typeof mock.clock>;
type Call = { method: string; path: string; body: unknown; socketPath?: string };
type Setup = {
  // The replies to /next, in order. After the last, a poll waits an hour.
  replies: object[];
  surfaces?: string[];
  env?: Record<string, string>;
  submit?: (text: string) => object;
  publicDir?: boolean;
};

const BATCH = {
  id: 7,
  count: 1,
  text: '<subspace kind="message" severity="high" count="1">\nhi\n</subspace>',
};
const RUN = {
  exitCode: 0,
  stdout: "",
  stderr: "",
  isStdoutTruncated: false,
  isStderrTruncated: false,
};
const START = { cwd: "/w", surface: "terminal", isInteractive: true } as const;

function world(on: On, setup: Setup) {
  const clock: MockClock = mock.clock(on);
  mock.env(on, setup.env ?? { XDG_RUNTIME_DIR: "/run/user/1000" });
  const calls: Call[] = [];
  const submitted: { text: string; wait: boolean | undefined }[] = [];
  const ran: string[][] = [];
  on("session.start", (_, e) => ({ cwd: e.cwd }));
  on("session.id", () => ({ value: "sess-1" }));
  on("session.surfaces", () => ({ value: (setup.surfaces ?? ["terminal"]) as never }));
  on("process.run", (_, e) => {
    ran.push([...e.argv]);
    if (e.argv.length > 3) {
      // The private-dir check prints "private" only if the dir is.
      return { value: { ...RUN, stdout: setup.publicDir ? "" : "private\n" } };
    }
    return { value: { ...RUN, stdout: "5151 1000\n" } };
  });
  on("prompt.submit", (_, e) => {
    submitted.push({ text: e.text, wait: (e as { wait?: boolean }).wait });
    return (setup.submit?.(e.text) ?? { text: e.text }) as never;
  });
  on("http.fetch", async (_, e) => {
    const url = new URL(e.url);
    const init = e.init ?? {};
    const body = typeof init.body === "string" ? JSON.parse(init.body) : undefined;
    calls.push({
      method: init.method ?? "GET",
      path: url.pathname + url.search,
      body,
      socketPath: init.socketPath,
    });
    let reply: object = { ok: true };
    if (url.pathname === "/next") {
      const next = setup.replies.shift();
      if (next === undefined) {
        await clock.sleep(3_600_000);
        reply = { mode: "mod", session_id: "sess-1", batch: null };
      } else {
        reply = next;
      }
    }
    return { value: { status: 200, ok: true, headers: {}, text: JSON.stringify(reply) } };
  });
  return { clock, calls, submitted, ran };
}

test("a batch is submitted into the running turn, then acked", async ($, on) => {
  const w = world(on, { replies: [{ mode: "mod", session_id: "sess-1", batch: BATCH }] });
  await $.session.start(START);
  await w.clock.settle();

  expect(w.submitted).toEqual([{ text: BATCH.text, wait: false }]);
  expect(w.calls[0]?.path).toBe("/next?wait=25&session=sess-1&replies=1");
  expect(w.calls[0]?.socketPath).toBe("/run/user/1000/claude-notifications/5151.mod.sock");
  expect(w.calls[1]).toMatchObject({ method: "POST", path: "/ack", body: { batch: 7 } });
});

test("a channel session submits nothing", async ($, on) => {
  const w = world(on, { replies: [{ mode: "push", session_id: "sess-1", batch: null }] });
  await $.session.start(START);
  await w.clock.settle();

  expect(w.submitted).toEqual([]);
  expect(w.calls.filter((c) => c.path.startsWith("/next"))).toHaveLength(1);
  await w.clock.advance(60_000);
  expect(w.calls.filter((c) => c.path.startsWith("/next"))).toHaveLength(2);
});

test("the host of the agents view does not poll", async ($, on) => {
  const w = world(on, {
    replies: [{ mode: "mod", session_id: "sess-1", batch: BATCH }],
    surfaces: [],
  });
  await $.session.start(START);
  await w.clock.settle();
  await w.clock.advance(20_000);

  expect(w.calls).toEqual([]);
  expect(w.submitted).toEqual([]);
});

test("a session with no person at the prompt delivers", async ($, on) => {
  const w = world(on, {
    replies: [{ mode: "mod", session_id: "sess-1", batch: BATCH }],
    surfaces: [],
  });
  await $.session.start({ cwd: "/w", surface: null, isInteractive: false });
  await w.clock.settle();

  expect(w.submitted).toHaveLength(1);
});

test("a prompt that a hook drops is released, not acked", async ($, on) => {
  const w = world(on, {
    replies: [{ mode: "mod", session_id: "sess-1", batch: BATCH }],
    submit: () => ({ drop: "not now" }),
  });
  await $.session.start(START);
  await w.clock.settle();

  expect(w.calls[1]).toMatchObject({ path: "/release", body: { batch: 7, detach: false } });
  expect(w.calls.some((c) => c.path === "/ack")).toBe(false);
});

test("with no XDG_RUNTIME_DIR the socket is under TMPDIR, by uid", async ($, on) => {
  const w = world(on, {
    replies: [{ mode: "mod", session_id: "sess-1", batch: null }],
    env: { TMPDIR: "/var/tmp/" },
  });
  await $.session.start(START);
  await w.clock.settle();

  const dir = "/var/tmp/claude-notifications-1000";
  expect(w.ran[0]).toEqual(["sh", "-c", 'echo "$PPID $(id -u)"']);
  expect(w.ran[1]?.slice(3)).toEqual(["sh", dir, "1000"]);
  expect(w.calls[0]?.socketPath).toBe(`${dir}/5151.mod.sock`);
});

test("a state dir that is not private: no poll", async ($, on) => {
  const w = world(on, {
    replies: [{ mode: "mod", session_id: "sess-1", batch: BATCH }],
    env: { TMPDIR: "/tmp" },
    publicDir: true,
  });
  await $.session.start(START);
  await w.clock.settle();
  await w.clock.advance(60_000);

  expect(w.calls).toEqual([]);
  expect(w.submitted).toEqual([]);
  // It looks again, less often each time.
  expect(w.ran.filter((argv) => argv.length > 3).length).toBeGreaterThan(2);
});

test("no relay: the module tries again, less often each time", async ($, on) => {
  const clock = mock.clock(on);
  mock.env(on, { XDG_RUNTIME_DIR: "/run/user/1000" });
  let polls = 0;
  let checks = 0;
  on("session.start", (_, e) => ({ cwd: e.cwd }));
  on("session.id", () => ({ value: "sess-1" }));
  on("session.surfaces", () => ({ value: ["terminal"] as never }));
  on("process.run", (_, e) => {
    if (e.argv.length > 3) checks++;
    return { value: { ...RUN, stdout: e.argv.length > 3 ? "private\n" : "4242 1000\n" } };
  });
  on("http.fetch", () => {
    polls++;
    throw new Error("ENOENT");
  });
  await $.session.start(START);
  await clock.settle();
  expect(polls).toBe(1);
  await clock.advance(2_000);
  expect(polls).toBe(2);
  await clock.advance(2_000);
  expect(polls).toBe(2);
  await clock.advance(2_000);
  expect(polls).toBe(3);
  // A failed call checks the dir again: the relay can restart, and the dir
  // with it.
  expect(checks).toBe(3);
});

const REPLY = { id: "local-offer", count: 1, text: "Hyperspace recorded this request reply." };

test("a channel session long polls for durable replies and reports acceptance", async ($, on) => {
  const w = world(on, {
    replies: [
      { mode: "push", replies: true, session_id: "sess-1", batch: null },
      { mode: "push", session_id: "sess-1", batch: REPLY },
    ],
  });
  await $.session.start(START);
  await w.clock.settle();
  await w.clock.advance(1_000);
  expect(w.submitted).toEqual([{ text: REPLY.text, wait: false }]);
  expect(w.calls[2]).toMatchObject({ path: "/ack", body: { batch: REPLY.id } });
});

test("a reply from a poll of the earlier session is released", async ($, on) => {
  const w = world(on, { replies: [{ mode: "mod", session_id: "other", batch: REPLY }] });
  await $.session.start(START);
  await w.clock.settle();
  expect(w.submitted).toHaveLength(0);
  expect(w.calls[1]).toMatchObject({ path: "/release", body: { batch: REPLY.id } });
});

test("a hook that rewrites a request reply cannot confirm it", async ($, on) => {
  const w = world(on, {
    replies: [{ mode: "mod", session_id: "sess-1", batch: REPLY }],
    submit: () => ({ text: "changed" }),
  });
  await $.session.start(START);
  await w.clock.settle();
  expect(w.calls[1]).toMatchObject({ path: "/release", body: { batch: REPLY.id } });
  expect(w.calls.some((c) => c.path === "/ack")).toBe(false);
});
