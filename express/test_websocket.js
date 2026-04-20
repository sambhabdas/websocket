/**
 * End-to-end two-node WebSocket test.
 * Expects websocket_server.js already running (default ws://127.0.0.1:8080).
 */

const WebSocket = require("ws");

const WS_URL = process.env.WS_TEST_URL || "ws://127.0.0.1:8080";

/**
 * @param {string} url
 */
function connectClient(url) {
  const ws = new WebSocket(url);
  /** @type {Buffer[]} */
  const queue = [];
  /** @type {((d: Buffer) => void) | null} */
  let waiter = null;

  ws.on("message", (data) => {
    if (waiter) {
      const w = waiter;
      waiter = null;
      w(data);
    } else {
      queue.push(data);
    }
  });

  return {
    ws,
    async waitOpen() {
      await new Promise((resolve, reject) => {
        const t = setTimeout(() => reject(new Error("connect timeout")), 5000);
        ws.once("open", () => {
          clearTimeout(t);
          resolve();
        });
        ws.once("error", (e) => {
          clearTimeout(t);
          reject(e);
        });
      });
    },
    async recvJson() {
      if (queue.length) {
        return JSON.parse(queue.shift().toString());
      }
      return new Promise((resolve, reject) => {
        const t = setTimeout(() => {
          cleanup();
          reject(new Error("recv timeout"));
        }, 5000);
        const onClose = () => {
          cleanup();
          reject(new Error("socket closed before message"));
        };
        function cleanup() {
          clearTimeout(t);
          ws.removeListener("close", onClose);
          waiter = null;
        }
        waiter = (d) => {
          cleanup();
          try {
            resolve(JSON.parse(d.toString()));
          } catch (e) {
            reject(e);
          }
        };
        ws.once("close", onClose);
      });
    },
  };
}

function sendJson(ws, obj) {
  ws.send(JSON.stringify(obj));
}

async function main() {
  console.log("=== WebSocket Two-Node Test (Express) ===\n");

  const ca = connectClient(WS_URL);
  const cb = connectClient(WS_URL);

  await ca.waitOpen();
  await cb.waitOpen();
  console.log("1) Two clients connected to server: PASS");

  await ca.recvJson();
  await cb.recvJson();

  sendJson(ca.ws, { type: "join", node: "node-a", peer: "node-b" });
  sendJson(cb.ws, { type: "join", node: "node-b", peer: "node-a" });

  const joinA = await ca.recvJson();
  const joinB = await cb.recvJson();
  if (joinA.type !== "joined" || joinB.type !== "joined") {
    throw new Error("Join step failed.");
  }
  console.log("2) Both nodes joined successfully: PASS");

  const payload = "hello-from-node-a";
  sendJson(ca.ws, { type: "message", to: "node-b", payload });

  const receivedB = await cb.recvJson();
  const deliveryAck = await ca.recvJson();

  const ok =
    receivedB.type === "message" &&
    receivedB.from === "node-a" &&
    receivedB.payload === payload &&
    deliveryAck.type === "delivered";

  if (!ok) {
    throw new Error("Message delivery verification failed.");
  }

  console.log("3) Message relayed node-a -> node-b: PASS");
  console.log("\nSUCCESS: WebSocket server works for two nodes.");

  ca.ws.close();
  cb.ws.close();
}

main().catch((e) => {
  console.error("FAILED:", e.message);
  process.exit(1);
});
