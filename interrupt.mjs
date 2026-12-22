// T3's CLI can send a turn but cannot stop one run or archive a chat.
import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";

function session(...args) {
  return execFileSync(join(homedir(), ".local/bin/t3"), ["auth", "session", ...args], {
    encoding: "utf8", timeout: 5000, stdio: ["ignore", "pipe", "pipe"],
  });
}

async function request(tag, payload) {
  const { host, port } = JSON.parse(readFileSync(join(homedir(), ".t3/userdata/server-runtime.json")));
  // The request always goes to 127.0.0.1. T3 also answers there when it listens on every address.
  if (!["127.0.0.1", "0.0.0.0"].includes(host) || !Number.isInteger(port) || port <= 0 || port > 65535) throw Error();
  const auth = JSON.parse(session("issue", "--scope", "orchestration:read", "--scope", "orchestration:operate",
    "--ttl", "1m", "--label", "t3-recovery", "--json"));
  try {
    const res = await fetch(`http://127.0.0.1:${port}/api/auth/websocket-ticket/rpc`, {
      method: "POST", redirect: "error", headers: { Authorization: "Bearer " + auth.token },
      signal: AbortSignal.timeout(4000),
    });
    if (!res.ok) throw Error("ticket " + res.status);
    const { ticket } = await res.json();
    if (!ticket) throw Error();
    const url = new URL(`ws://127.0.0.1:${port}/ws?orchestrationProtocol=2`);
    url.searchParams.set("wsTicket", ticket);
    const socket = new WebSocket(url);
    try {
      return await new Promise((resolve, reject) => {
        const timer = setTimeout(() => reject(Error("timeout")), 5000);
        socket.onopen = () => socket.send(JSON.stringify({ _tag: "Request", id: "1", tag, payload, headers: [] }));
        socket.onmessage = ({ data }) => {
          try {
            const reply = JSON.parse(data);
            if (reply._tag !== "Exit" || reply.requestId !== "1") return;
            if (reply.exit?._tag === "Success") resolve(reply.exit.value);
            else reject(Error("rejected"));
          } catch { reject(Error("framing")); }
        };
        socket.onerror = () => reject(Error("socket"));
        socket.onclose = () => { clearTimeout(timer); reject(Error("closed")); };
      });
    } finally {
      socket.close();
    }
  } finally {
    session("revoke", auth.sessionId);
  }
}

try {
  if (process.argv[2] === "--check") {
    await request("orchestration.getThreadTitles", { threadIds: ["t3-recovery-health-check"] });
    console.log("T3 read succeeded");
  } else if (process.argv[2] === "--archive") {
    const threadId = readFileSync(0, "utf8").trim();
    if (!threadId) throw Error();
    await request("orchestration.dispatchCommand", {
      type: "thread.archive", threadId, commandId: "t3-recovery:archive:" + threadId,
    });
  } else {
    const { threadId, runId, marker } = JSON.parse(readFileSync(0, "utf8"));
    if (!threadId || !runId || !/^[a-f0-9]{32}$/.test(marker)) throw Error();
    const receipt = await request("orchestration.dispatchCommand", {
      type: "run.interrupt", threadId, runId, commandId: "t3-recovery:" + marker, reason: "T3 Recovery " + marker,
    });
    if (!Number.isSafeInteger(receipt?.sequence)) throw Error();
    console.log(JSON.stringify({ sequence: receipt.sequence }));
  }
} catch (err) {
  if (process.argv[2] === "--check") console.error(["rejected", "timeout", "closed", "socket", "framing"].includes(err.message) ? err.message : "unavailable");
  process.exitCode = 1;
}
