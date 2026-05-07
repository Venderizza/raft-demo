import { spawn } from 'child_process';

const nodes = [
  { id: 'node1', port: 3001, peers: ['http://localhost:3002', 'http://localhost:3003'] },
  { id: 'node2', port: 3002, peers: ['http://localhost:3001', 'http://localhost:3003'] },
  { id: 'node3', port: 3003, peers: ['http://localhost:3001', 'http://localhost:3002'] },
];

nodes.forEach((node) => {
  const env = {
    ...process.env,
    NODE_ID: node.id,
    PORT: node.port.toString(),
    PEERS: node.peers.join(','),
  };
  
  const child = spawn('node', ['app.js'], {
    env,
    stdio: 'inherit',
    detached: false,
  });
  
  console.log(`Started ${node.id} on port ${node.port}`);
  
  child.on('error', (err) => {
    console.error(`Error starting ${node.id}:`, err);
  });
});

process.on('SIGINT', () => {
  console.log('\nStopping all nodes...');
  process.exit(0);
});