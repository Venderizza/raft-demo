import { RaftNode } from './raft-node.js'

async function main() {
  const id = process.env.NODE_ID;
  const port = process.env.PORT;
  const peersRaw = process.env.PEERS || '';

  if (!id || !port) {
    console.error('Set NODE_ID and PORT environment variables.');
    process.exit(1);
  }

  const peers = peersRaw
    .split(',')
    .map((s) => s.trim())
    .filter(Boolean);

  const node = new RaftNode({ id, port, peers });
  await node.start();
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});