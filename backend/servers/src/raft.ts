// servers/src/raft.ts

import axios from 'axios';
import { LogEntry, RaftState, RequestVoteArgs, RequestVoteReply, AppendEntriesArgs, AppendEntriesReply } from './types';

const ELECTION_TIMEOUT_MIN = 2000; // 2s
const ELECTION_TIMEOUT_MAX = 4000; // 4s
const HEARTBEAT_INTERVAL = 500; // 0.5s

export class RaftNode {
  private state: RaftState;
  private serverId: string;
  private peers: string[]; // عناوين URL للخوادم الأخرى
  private electionTimeout: NodeJS.Timeout | null = null;
  private heartbeatInterval: NodeJS.Timeout | null = null;
  private onStateChange: (state: RaftState) => void;

  constructor(serverId: string, peers: string[], onStateChange: (state: RaftState) => void) {
    this.serverId = serverId;
    this.peers = peers;
    this.onStateChange = onStateChange;
    this.state = {
      currentTerm: 0,
      votedFor: null,
      log: [],
      commitIndex: 0,
      lastApplied: 0,
      state: 'follower',
      leaderId: null,
    };
    this.resetElectionTimer();
  }

  // ---- Getters ----
  getState() { return this.state; }

  // ---- Reset Election Timer ----
  private resetElectionTimer() {
    if (this.electionTimeout) clearTimeout(this.electionTimeout);
    const timeout = Math.floor(Math.random() * (ELECTION_TIMEOUT_MAX - ELECTION_TIMEOUT_MIN + 1)) + ELECTION_TIMEOUT_MIN;
    this.electionTimeout = setTimeout(() => this.startElection(), timeout);
  }

  // ---- Start Election (Candidate) ----
  private startElection() {
    if (this.state.state === 'leader') return; // Leader لا يبدأ انتخابات

    // التبديل إلى Candidate
    this.state.state = 'candidate';
    this.state.currentTerm++;
    this.state.votedFor = this.serverId;
    this.state.leaderId = null;
    this.onStateChange(this.state);
    console.log(`🗳️  ${this.serverId} بدأ الانتخابات للمصطلح ${this.state.currentTerm}`);

    const lastLogIndex = this.state.log.length;
    const lastLogTerm = lastLogIndex > 0 ? this.state.log[lastLogIndex - 1].term : 0;

    // طلب الأصوات من جميع الأقران
    const promises = this.peers.map(peerUrl => {
      const args: RequestVoteArgs = {
        term: this.state.currentTerm,
        candidateId: this.serverId,
        lastLogIndex: lastLogIndex,
        lastLogTerm: lastLogTerm,
      };
      return axios.post(`${peerUrl}/raft/request-vote`, args)
        .then(res => res.data as RequestVoteReply)
        .catch(() => ({ term: 0, voteGranted: false } as RequestVoteReply));
    });

    Promise.all(promises).then(replies => {
      // حساب الأصوات
      let votes = 1; // صوت لنفسه
      let maxTerm = this.state.currentTerm;

      for (const reply of replies) {
        if (reply.term > maxTerm) maxTerm = reply.term;
        if (reply.voteGranted) votes++;
      }

      // تحديث المصطلح إذا كان هناك مصطلح أعلى
      if (maxTerm > this.state.currentTerm) {
        this.state.currentTerm = maxTerm;
        this.state.state = 'follower';
        this.state.votedFor = null;
        this.onStateChange(this.state);
        this.resetElectionTimer();
        return;
      }

      // إذا حصل على أغلبية الأصوات -> يصبح Leader
      const majority = Math.floor((this.peers.length + 1) / 2) + 1;
      if (votes >= majority && this.state.state === 'candidate') {
        this.becomeLeader();
      } else {
        // فشل الانتخابات، عد إلى Follower
        this.state.state = 'follower';
        this.state.votedFor = null;
        this.onStateChange(this.state);
        this.resetElectionTimer();
      }
    });
  }

  // ---- Become Leader ----
  private becomeLeader() {
    this.state.state = 'leader';
    this.state.leaderId = this.serverId;
    this.onStateChange(this.state);
    console.log(`👑 ${this.serverId} أصبح قائداً للمصطلح ${this.state.currentTerm}`);

    // إلغاء المؤقت الانتخابي
    if (this.electionTimeout) clearTimeout(this.electionTimeout);

    // بدء نبضات القلب (Heartbeat)
    this.sendHeartbeat();
    if (this.heartbeatInterval) clearInterval(this.heartbeatInterval);
    this.heartbeatInterval = setInterval(() => this.sendHeartbeat(), HEARTBEAT_INTERVAL);
  }

  // ---- Send Heartbeat (AppendEntries) ----
  private sendHeartbeat() {
    if (this.state.state !== 'leader') return;

    const prevLogIndex = this.state.log.length;
    const prevLogTerm = prevLogIndex > 0 ? this.state.log[prevLogIndex - 1].term : 0;

    for (const peerUrl of this.peers) {
      const args: AppendEntriesArgs = {
        term: this.state.currentTerm,
        leaderId: this.serverId,
        prevLogIndex: prevLogIndex,
        prevLogTerm: prevLogTerm,
        entries: [], // نبضات قلب بدون إدخالات جديدة
        leaderCommit: this.state.commitIndex,
      };

      axios.post(`${peerUrl}/raft/append-entries`, args)
        .catch(() => {});
    }
  }

  // ---- Replicate Log Entries (تُستدعى من Leader) ----
  replicateLog(entry: LogEntry) {
    if (this.state.state !== 'leader') {
      throw new Error('Only leader can replicate log');
    }

    // إضافة الإدخال إلى السجل المحلي
    this.state.log.push(entry);

    // إرسال الإدخال إلى جميع الأقران
    for (const peerUrl of this.peers) {
      const args: AppendEntriesArgs = {
        term: this.state.currentTerm,
        leaderId: this.serverId,
        prevLogIndex: entry.index - 1,
        prevLogTerm: entry.index > 1 ? this.state.log[entry.index - 2].term : 0,
        entries: [entry],
        leaderCommit: this.state.commitIndex,
      };
      axios.post(`${peerUrl}/raft/append-entries`, args)
        .then(res => {
          const reply = res.data as AppendEntriesReply;
          if (reply.success) {
            // عند نجاح النسخ، يمكن زيادة commitIndex إذا توافرت أغلبية
            // (سنطبق هذا بشكل مبسط)
          }
        })
        .catch(() => {});
    }
  }

  // ---- RPC: RequestVote ----
  handleRequestVote(args: RequestVoteArgs): RequestVoteReply {
    let voteGranted = false;

    // 1. إذا كان مصطلح المرشح أقل من مصطلحي الحالي -> رفض
    if (args.term < this.state.currentTerm) {
      return { term: this.state.currentTerm, voteGranted: false };
    }

    // 2. إذا كان مصطلح المرشح أكبر -> تحديث مصطلحي وأصبح Follower
    if (args.term > this.state.currentTerm) {
      this.state.currentTerm = args.term;
      this.state.state = 'follower';
      this.state.votedFor = null;
      this.state.leaderId = null;
      this.onStateChange(this.state);
      this.resetElectionTimer();
    }

    // 3. التحقق من أهلية التصويت
    const lastLogIndex = this.state.log.length;
    const lastLogTerm = lastLogIndex > 0 ? this.state.log[lastLogIndex - 1].term : 0;

    const isLogUpToDate = args.lastLogTerm > lastLogTerm ||
      (args.lastLogTerm === lastLogTerm && args.lastLogIndex >= lastLogIndex);

    if (isLogUpToDate && (this.state.votedFor === null || this.state.votedFor === args.candidateId)) {
      voteGranted = true;
      this.state.votedFor = args.candidateId;
      this.onStateChange(this.state);
      this.resetElectionTimer();
    }

    return { term: this.state.currentTerm, voteGranted };
  }

  // ---- RPC: AppendEntries ----
  handleAppendEntries(args: AppendEntriesArgs): AppendEntriesReply {
    // 1. إذا كان مصطلح القائد أقل -> رفض
    if (args.term < this.state.currentTerm) {
      return { term: this.state.currentTerm, success: false };
    }

    // 2. إذا كان مصطلح القائد أكبر -> تحديث المصطلح وأصبح Follower
    if (args.term > this.state.currentTerm) {
      this.state.currentTerm = args.term;
      this.state.state = 'follower';
      this.state.votedFor = null;
      this.state.leaderId = null;
      this.onStateChange(this.state);
    }

    // 3. تحديث Leader ID
    this.state.leaderId = args.leaderId;
    this.resetElectionTimer();

    // 4. التحقق من تطابق السجل
    if (args.prevLogIndex > this.state.log.length) {
      return { term: this.state.currentTerm, success: false };
    }

    // 5. إضافة الإدخالات الجديدة
    for (const entry of args.entries) {
      if (entry.index > this.state.log.length) {
        this.state.log.push(entry);
      } else {
        // استبدال الإدخالات المتضاربة
        this.state.log[entry.index - 1] = entry;
      }
    }

    // 6. تحديث commitIndex
    if (args.leaderCommit > this.state.commitIndex) {
      this.state.commitIndex = Math.min(args.leaderCommit, this.state.log.length);
    }

    this.onStateChange(this.state);
    return { term: this.state.currentTerm, success: true };
  }
}