import { createConnection } from "node:net";

const port = Number(process.env.TCP_PORT) || 9000;
const host = process.env.TCP_HOST || "127.0.0.1";
const socket = createConnection({ host, port });

socket.on("connect", () => {
  const events = [
    { level: "info", service: "demo", message: "ByteFlow TCP connected" },
    { level: "warn", service: "demo", message: "Synthetic buffer warning" },
  ];
  socket.end(`${events.map((event) => JSON.stringify(event)).join("\n")}\n`);
});

socket.on("close", () => console.log(`Sent 2 events to tcp://${host}:${port}`));
socket.on("error", (error) => {
  console.error(error.message);
  process.exitCode = 1;
});
