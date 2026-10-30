// Run by tests/conformance/wire.e2e.ts in a child process with a deadline, because the defect it
// guards against spins the event loop and no in-process timeout could stop it: a CancelRequest sent
// through the recording proxy must pass without blocking the proxy (review F5). Prints the number
// of 10 ms timer ticks seen in 300 ms, and exits 0 when the event loop kept turning.

import net from 'node:net';

import { RecordingProxy } from './wire.ts';

const [host, port] = [process.argv[2] ?? '127.0.0.1', Number(process.argv[3] ?? 5432)];
const proxy = new RecordingProxy({ host, port });
await proxy.start();
const routed = new URL(proxy.route(`postgres://probe@${host}:${port}/postgres`));
let ticks = 0;
const timer = setInterval(() => (ticks += 1), 10);
const socket = net.connect(Number(routed.port), routed.hostname);
socket.on('error', () => {});
const packet = Buffer.alloc(16);
packet.writeInt32BE(16, 0);
packet.writeInt32BE(80877102, 4); // CancelRequest
packet.writeInt32BE(1234, 8); // a process id no backend has
packet.writeInt32BE(5678, 12);
socket.on('connect', () => socket.write(packet));
await new Promise((resolve) => setTimeout(resolve, 300));
clearInterval(timer);
socket.destroy();
await proxy.close();
process.stdout.write(`${JSON.stringify({ ticks })}\n`);
process.exit(ticks >= 5 ? 0 : 1);
