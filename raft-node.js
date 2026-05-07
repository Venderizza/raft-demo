import express from 'express';
import { randomInt, postJson } from './tools.js';

export class RaftNode {
  constructor({ id, port, peers }) {
    this.id = id;
    this.port = Number(port);
    this.peers = peers;

    this.currentTerm = 0;
    this.votedFor = null;
    this.state = 'follower';
    this.leaderId = null;
    this.voteCount = 0;

    this.lastContactAt = Date.now();
    this.electionTimeoutMs = this.nextElectionTimeout();
    this.heartbeatTimer = null;
    this.electionTimer = null;
    this.server = null;
    this.active = true;
    this.electionRound = 0;
  }

  nextElectionTimeout() {
    return randomInt(3500, 5500);
  }

  log(message) {
    const now = new Date().toISOString();
    console.log(`[${now}] Node ${this.id} (${this.state}, term=${this.currentTerm}) ${message}`);
  }

  resetElectionClock() {
    this.lastContactAt = Date.now();
    this.electionTimeoutMs = this.nextElectionTimeout();
  }

  majority() {
    return Math.floor((this.peers.length + 1) / 2) + 1;
  }

  async start() {
    const app = express();
    app.use(express.json());

    app.get('/', (req, res) => {
      res.json({
        node: this.id,
        state: this.state,
        term: this.currentTerm,
        leaderId: this.leaderId,
        votedFor: this.votedFor,
        active: this.active,
      });
    });

    app.get('/status', (req, res) => {
      res.json(this.getStatus());
    });

    app.post('/raft/request-vote', (req, res) => {
      res.json(this.handleRequestVote(req.body || {}));
    });

    app.post('/raft/heartbeat', (req, res) => {
      res.json(this.handleHeartbeat(req.body || {}));
    });

    app.post('/crash', (req, res) => {
      this.crash();
      res.json({ ok: true, message: `Node ${this.id} stopped` });
    });

    app.post('/recover', (req, res) => {
      this.recover();
      res.json({ ok: true, message: `Node ${this.id} recovered` });
    });

    this.server = app.listen(this.port, () => {
      this.log(`listening on port ${this.port}`);
      this.resetElectionClock();
      this.monitorLoop();
    });
  }

  getStatus() {
    return {
      id: this.id,
      port: this.port,
      state: this.state,
      term: this.currentTerm,
      leaderId: this.leaderId,
      votedFor: this.votedFor,
      active: this.active,
      peers: this.peers,
      majority: this.majority(),
      electionTimeoutMs: this.electionTimeoutMs,
      lastContactAgoMs: Date.now() - this.lastContactAt,
    };
  }

  crash() {
    if (!this.active) return;
    this.active = false;
    this.state = 'follower';
    this.leaderId = null;
    clearInterval(this.heartbeatTimer);
    clearInterval(this.electionTimer);
    this.heartbeatTimer = null;
    this.electionTimer = null;
    this.log('crashed / left the network');
  }

  recover() {
    if (this.active) return;
    this.active = true;
    this.state = 'follower';
    this.votedFor = null;
    this.leaderId = null;
    this.resetElectionClock();
    this.log('recovered and waiting for leader');
    this.monitorLoop();
  }

  handleRequestVote(body) {
    if (!this.active) {
      return { term: this.currentTerm, voteGranted: false, reason: 'node inactive' };
    }

    const { term, candidateId } = body;
    if (typeof term !== 'number' || !candidateId) {
      return { term: this.currentTerm, voteGranted: false, reason: 'bad request' };
    }

    if (term < this.currentTerm) {
      return { term: this.currentTerm, voteGranted: false, reason: 'stale term' };
    }

    if (term > this.currentTerm) {
      this.currentTerm = term;
      this.votedFor = null;
      this.state = 'follower';
      this.leaderId = null;
    }

    const canVote = this.votedFor === null || this.votedFor === candidateId;
    if (canVote) {
      this.votedFor = candidateId;
      this.resetElectionClock();
      this.log(`votes for ${candidateId}`);
      return { term: this.currentTerm, voteGranted: true };
    }

    return { term: this.currentTerm, voteGranted: false, reason: 'already voted' };
  }

  handleHeartbeat(body) {
    if (!this.active) {
      return { term: this.currentTerm, success: false, reason: 'node inactive' };
    }

    const { term, leaderId } = body;
    if (typeof term !== 'number' || !leaderId) {
      return { term: this.currentTerm, success: false, reason: 'bad request' };
    }

    if (term < this.currentTerm) {
      return { term: this.currentTerm, success: false, reason: 'stale leader' };
    }

    if (term > this.currentTerm) {
      this.currentTerm = term;
      this.votedFor = null;
    }

    const wasLeader = this.state === 'leader';
    this.state = 'follower';
    this.leaderId = leaderId;
    this.resetElectionClock();

    if (!wasLeader) {
      this.log(`heartbeat from leader ${leaderId}`);
    }

    return { term: this.currentTerm, success: true };
  }

  async monitorLoop() {
    if (this.electionTimer) return;

    this.electionTimer = setInterval(async () => {
      if (!this.active) return;

      const elapsed = Date.now() - this.lastContactAt;
      if (this.state !== 'leader' && elapsed >= this.electionTimeoutMs) {
        await this.startElection();
      }
    }, 200);
  }

  async startElection() {
    if (!this.active) return;

    this.electionRound += 1;
    const round = this.electionRound;

    this.state = 'candidate';
    this.currentTerm += 1;
    this.votedFor = this.id;
    this.voteCount = 1;
    this.leaderId = null;
    this.resetElectionClock();

    this.log(`starts election for term ${this.currentTerm}`);

    const requests = this.peers.map((peer) =>
      postJson(`${peer}/raft/request-vote`, {
        term: this.currentTerm,
        candidateId: this.id,
      })
    );

    const responses = await Promise.all(requests);
    if (!this.active || this.state !== 'candidate' || this.electionRound !== round) return;

    for (const response of responses) {
      if (response.ok && response.data && typeof response.data.term === 'number') {
        if (response.data.term > this.currentTerm) {
          this.stepDown(response.data.term);
          return;
        }
        if (response.data.voteGranted) {
          this.voteCount += 1;
        }
      }
    }

    if (this.voteCount >= this.majority() && this.state === 'candidate') {
      this.becomeLeader();
    } else {
      this.log(`fails to get majority (${this.voteCount}/${this.majority()})`);
    }
  }

  stepDown(newTerm) {
    if (newTerm > this.currentTerm) {
      this.currentTerm = newTerm;
    }
    this.state = 'follower';
    this.votedFor = null;
    this.leaderId = null;
    this.voteCount = 0;
    this.resetElectionClock();
    this.log(`steps down to follower for term ${this.currentTerm}`);
    clearInterval(this.heartbeatTimer);
    this.heartbeatTimer = null;
  }

  becomeLeader() {
    this.state = 'leader';
    this.leaderId = this.id;
    this.log(`becomes LEADER for term ${this.currentTerm}`);
    this.sendHeartbeats();
    clearInterval(this.heartbeatTimer);
    this.heartbeatTimer = setInterval(() => this.sendHeartbeats(), 1000);
  }

  async sendHeartbeats() {
    if (!this.active || this.state !== 'leader') return;

    const payload = {
      term: this.currentTerm,
      leaderId: this.id,
    };

    const results = await Promise.all(
      this.peers.map((peer) => postJson(`${peer}/raft/heartbeat`, payload))
    );

    for (const result of results) {
      if (result.ok && result.data && typeof result.data.term === 'number') {
        if (result.data.term > this.currentTerm) {
          this.stepDown(result.data.term);
          return;
        }
      }
    }
  }
}
