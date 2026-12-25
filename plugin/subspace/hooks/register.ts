// The subspace hooks module. When the session is not a channel, the relay
// (../mcp/subspace-relay.py) gives this module its items in batches, and the
// module submits each batch as a prompt. Durable request replies need a submit result
// even in a channel session. Ordinary channel events stay on the channel.
// The design is docs/specs/2026-12-15-mod-transport.md in the subspace repo.
import type { EngineInterface, Register } from "claude-code";

// A poll waits this long in the relay for a batch.
const POLL_WAIT_SECONDS = 25;
const POLL_TIMEOUT_MS = 40_000;
const CALL_TIMEOUT_MS = 10_000;
// A poll that comes back sooner than this with nothing is followed by a pause
// of the same length, so that a relay that answers at once gets no busy loop.
const POLL_MIN_MS = 1_000;
// In a channel session, look again this rarely.
const PUSH_RECHECK_MS = 60_000;
// While the session hosts the agents view, look again this often.
const HOST_RECHECK_MS = 5_000;
// No relay yet, or it went away: wait this long, two times longer after each
// failure, up to the maximum.
const RETRY_MIN_MS = 2_000;
const RETRY_MAX_MS = 30_000;
// While a submit waits, renew the lease of its batch this often. The relay
// ends a lease that is not renewed in 60 s.
const RENEW_MS = 20_000;

type BatchId = number | string;
type Batch = { id: BatchId; count: number; text: string };
type Next = { replies?: boolean; mode: string | null; session_id: string | null; batch: Batch | null };

type Relay = {
  next: (sessionId: string) => Promise<Next>;
  renew: (batch: BatchId) => Promise<unknown>;
  ack: (batch: BatchId) => Promise<unknown>;
  release: (batch: BatchId, detach: boolean) => Promise<unknown>;
};

export const register: Register = (on) => {
  on("session.start", async ($, e, next) => {
    const started = await next(e);
    // The loop runs for the life of the session; a failure only stops it.
    void run($, e.isInteractive).catch(() => undefined);
    return started;
  });
};

// In an interactive session with no surface, this process hosts the agents
// view: the conversation moved to another process, and a prompt submitted
// here is never answered.
async function isHost($: EngineInterface, isInteractive: boolean): Promise<boolean> {
  return isInteractive && (await $.session.surfaces()).length === 0;
}

async function run($: EngineInterface, isInteractive: boolean): Promise<void> {
  const where = await relayPaths($);
  const relay = connect($, where.socket);
  let trusted = false;
  let retry = RETRY_MIN_MS;
  for (;;) {
    if (await isHost($, isInteractive)) {
      await $.clock.sleep(HOST_RECHECK_MS);
      continue;
    }
    // The relay makes the state dir when it starts. Until it is there and
    // private, the socket in it can be another user's. Check again after
    // each failed call: the relay can restart, and the dir with it.
    trusted ||= await isPrivate($, where.dir, where.uid);
    if (!trusted) {
      await $.clock.sleep(retry);
      retry = Math.min(retry * 2, RETRY_MAX_MS);
      continue;
    }
    const asked = await $.clock.now();
    let reply: Next;
    try {
      reply = await relay.next(await $.session.id());
      retry = RETRY_MIN_MS;
    } catch {
      trusted = false;
      await $.clock.sleep(retry);
      retry = Math.min(retry * 2, RETRY_MAX_MS);
      continue;
    }
    if (reply.batch) {
      await deliver($, relay, reply.batch, isInteractive, reply.session_id);
    } else if (reply.mode === "push" && !reply.replies) {
      await $.clock.sleep(PUSH_RECHECK_MS);
    } else if ((await $.clock.now()) - asked < POLL_MIN_MS) {
      await $.clock.sleep(POLL_MIN_MS);
    }
  }
}

// Submit one batch, and tell the relay how it went: ack after the prompt
// went in, release if it did not, so that the items wait for catch_up.
async function deliver(
  $: EngineInterface,
  relay: Relay,
  batch: Batch,
  isInteractive: boolean,
  sessionId: string | null,
): Promise<void> {
  // The session can change while /next waits, including during the claim.
  const moved = async () =>
    (await isHost($, isInteractive)) ||
    (typeof batch.id === "string" && (!sessionId || sessionId !== (await $.session.id())));
  if (await moved()) {
    await relay.release(batch.id, true).catch(() => undefined);
    return;
  }
  // The submit waits while a turn runs: on builds with no `wait: false`
  // until the turn ends. The lease must outlive that wait.
  let released = false;
  const renew = $.clock.every(RENEW_MS, () => {
    void (async () => {
      if (released) return;
      if (await moved()) {
        released = true;
        await relay.release(batch.id, true);
      } else {
        await relay.renew(batch.id);
      }
    })().catch(() => undefined);
  });
  let entered: boolean;
  try {
    const result = await $.prompt.submit({ text: batch.text, wait: false });
    entered =
      result.drop === undefined &&
      (typeof batch.id !== "string" || (result.text === batch.text && !(await moved())));
  } catch {
    entered = false;
  } finally {
    renew.cancel();
  }
  if (released) return;
  try {
    if (entered) await relay.ack(batch.id);
    else await relay.release(batch.id, false);
  } catch {
    // The relay restarted or went away. Its items stay unacked on the
    // server, which sends them again.
  }
}

// The relay's socket: <state dir>/<Claude Code pid>.mod.sock, where the state
// dir is $XDG_RUNTIME_DIR/claude-notifications, else
// ${TMPDIR:-/tmp}/claude-notifications-<uid> (../lib/session_state.py).
async function relayPaths(
  $: EngineInterface,
): Promise<{ dir: string; socket: string; uid: string }> {
  // The parent of a command that this process runs is this process. Later
  // builds give CLAUDE_PID through $.process.hookEnv, but 2.1.301 refuses to
  // load a module that names it.
  const ids = await $.process.run(["sh", "-c", 'echo "$PPID $(id -u)"']);
  const [pid, uid] = ids.stdout.trim().split(" ");
  if (!pid || !/^\d+$/.test(pid) || !uid || !/^\d+$/.test(uid)) {
    throw new Error("no Claude Code pid");
  }
  const runtime = await $.env.get("XDG_RUNTIME_DIR");
  const temp = ((await $.env.get("TMPDIR")) || "/tmp").replace(/\/+$/, "") || "/tmp";
  const dir = runtime ? `${runtime}/claude-notifications` : `${temp}/claude-notifications-${uid}`;
  return { dir, socket: `${dir}/${pid}.mod.sock`, uid };
}

// True if `dir` is a directory (not a link) of this user with mode 0700, as
// the relay makes it, in a parent of this user or root that no other user
// can rename it out of (sticky, or not writable by others). Under the temp
// dir the path is predictable, so another local user can make it first, or
// replace it, and serve prompts from a socket in it.
const PRIVATE_CHECK = [
  'd=$1; u=$2; p=$(dirname "$d");',
  '[ -n "$(find "$d" -maxdepth 0 -type d -user "$u" -perm 700)" ] &&',
  '[ -n "$(find -H "$p" -maxdepth 0 -type d \\( -user "$u" -o -user 0 \\)',
  '\\( -perm -1000 -o \\( ! -perm -020 ! -perm -002 \\) \\))" ] &&',
  "echo private",
].join(" ");

async function isPrivate($: EngineInterface, dir: string, uid: string): Promise<boolean> {
  try {
    const found = await $.process.run(["sh", "-c", PRIVATE_CHECK, "sh", dir, uid]);
    return found.stdout.trim() === "private";
  } catch {
    return false;
  }
}

function connect($: EngineInterface, socketPath: string): Relay {
  const call = async (path: string, init: { body?: string; timeoutMs: number }) => {
    const res = await $.http.fetch(`http://subspace-relay${path}`, {
      method: init.body === undefined ? "GET" : "POST",
      body: init.body,
      timeoutMs: init.timeoutMs,
      socketPath,
    });
    if (!res.ok) throw new Error(`the relay answered ${res.status}`);
    return JSON.parse(res.text);
  };
  const post = (path: string, body: object) =>
    call(path, { body: JSON.stringify(body), timeoutMs: CALL_TIMEOUT_MS });
  return {
    next: (sessionId) =>
      call(`/next?wait=${POLL_WAIT_SECONDS}&session=${encodeURIComponent(sessionId)}&replies=1`, {
        timeoutMs: POLL_TIMEOUT_MS,
      }),
    renew: (batch) => post("/renew", { batch }),
    ack: (batch) => post("/ack", { batch }),
    release: (batch, detach) => post("/release", { batch, detach }),
  };
}
