// Copyright (c) Solace Corporation
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

/// A model of the classic consumer group coordinator in
/// `nisshi-broker/src/coordinator/group/administrator.rs`.
///
/// Every broker that shares the storage can coordinate a group. A request reads the group,
/// from storage or from the broker's cache, makes each change that is due by its deadlines
/// (`Wrapper::settle`), runs the request on the group, and stores the result with a
/// conditional write. If another write landed first, the request reads the group again.
/// The model keeps those three steps apart, so that the simulator interleaves the requests
/// of different clients between them, and it moves time in steps of one.
///
/// The functions on `Group` follow the Rust methods of the same name, so a reader can check
/// one against the other. The README beside this file lists what the model leaves out.
module consumer_group {
  // The ids of the clients. Each client uses its id as its member id, and an id is a
  // positive number, because `NO_LEADER` is zero.
  const CLIENTS: Set[int]
  // The brokers that share the storage. Each has a cache of its own.
  const BROKERS: Set[str]
  // The partitions that the leader assigns.
  const PARTITIONS: Set[int]
  // The session timeout of every client.
  const SESSION_TIMEOUT: int
  // The rebalance timeout of every client.
  const REBALANCE_TIMEOUT: int
  // `GroupCoordinatorConfig::initial_rebalance_delay`.
  const INITIAL_REBALANCE_DELAY: int
  // The time at which the clock stops, which bounds each trace.
  const MAX_TIME: int
  // How many clients may crash in one trace.
  const MAX_CRASHES: int
  // Whether the storage engine refuses an offset commit when the stored group has moved to
  // another generation, as `Storage::offset_commit_in_generation` lets an engine do.
  const ENGINE_FENCES_GENERATION: bool

  pure val NO_LEADER = 0
  // The version of a group that storage does not hold.
  pure val NO_VERSION = 0

  /// The group as storage holds it: `GroupDetail`, with its `GroupRebalance`.
  type Group = {
    generation: int,
    // `Wrapper::Formed`, Kafka's Stable. Otherwise `Wrapper::Forming`.
    formed: bool,
    hasProtocol: bool,
    leader: int,
    // Each member, with the time of its last contact.
    members: int -> int,
    // Each pending member id, with the time at which it expires.
    pendingMembers: int -> int,
    // The join phase, Kafka's PreparingRebalance.
    joinActive: bool,
    joinDeadline: int,
    joined: Set[int],
    initialDelay: bool,
    newMemberAdded: bool,
    delay: int,
    remaining: int,
    // The members that have not yet sent `SyncGroup` in this generation.
    syncActive: bool,
    syncDeadline: int,
    pendingSync: Set[int],
    // The leader's assignment, when the group is formed.
    assignments: int -> Set[int],
  }

  type Reply = {
    code: str,
    generation: int,
    leader: int,
    members: Set[int],
    assignment: Set[int],
  }

  /// A request that a broker is serving.
  type Request = {
    kind: str,
    broker: str,
    // "read": the broker reads the group next. "write": the broker stores `updated` if
    // storage still holds `readVersion`. "offsets": the broker stores the offsets of a
    // commit that the group accepted. "done": the client receives `reply`.
    stage: str,
    memberKnown: bool,
    generation: int,
    proposed: int -> Set[int],
    partitions: Set[int],
    // Whether the next read may come from the broker's cache.
    cacheAllowed: bool,
    heldSince: int,
    readAt: int,
    readVersion: int,
    updated: Group,
    reply: Reply,
    checkedGeneration: int,
  }

  /// What a client knows of its membership.
  type Client = {
    // "idle": rejoins next. "joined": has a generation, syncs next. "stable": holds an
    // assignment. "crashed": sends nothing more.
    status: str,
    memberKnown: bool,
    generation: int,
    isLeader: bool,
    members: Set[int],
    assignment: Set[int],
  }

  type Cached = { group: Group, version: int }

  /// A partition's committed offset: the client that committed it, and the generation that
  /// the coordinator checked the commit against.
  type Commit = { client: int, generation: int }

  var now: int
  var stored: Group
  var storedVersion: int
  var cache: str -> Cached
  var clients: int -> Client
  var requests: int -> Request
  var committed: int -> Commit

  // History variables, which record an event that an invariant forbids.
  var generationDecreased: bool
  var staleCommitLanded: bool
  var committedGenerationDecreased: bool

  // ---------------------------------------------------------------------------------------
  // Helpers

  pure def larger(a: int, b: int): int = if (a > b) a else b
  pure def smaller(a: int, b: int): int = if (a < b) a else b

  /// Returns the smallest id in `ids`, as `BTreeMap::keys().next()` does, or `NO_LEADER`.
  pure def smallest(ids: Set[int]): int =
    ids.fold(NO_LEADER, (found, id) => if (found == NO_LEADER or id < found) id else found)

  pure def withoutKey(m: int -> int, k: int): int -> int =
    m.keys().exclude(Set(k)).mapBy(x => m.get(x))

  pure def restrictTo(m: int -> int, ks: Set[int]): int -> int =
    m.keys().intersect(ks).mapBy(x => m.get(x))

  // A lambda, not `larger` by name: Apalache, which `quint verify` and the TLA+ export use,
  // cannot take an operator passed by name to `fold`.
  pure val MAX_CLIENT = CLIENTS.fold(0, (found, id) => larger(found, id))

  pure def answer(code: str): Reply =
    { code: code, generation: -1, leader: NO_LEADER, members: Set(), assignment: Set() }

  pure val HELD = answer("Held")

  pure val emptyGroup: Group = {
    generation: 0,
    formed: false,
    hasProtocol: false,
    leader: NO_LEADER,
    members: Map(),
    pendingMembers: Map(),
    joinActive: false,
    joinDeadline: 0,
    joined: Set(),
    initialDelay: false,
    newMemberAdded: false,
    delay: 0,
    remaining: 0,
    syncActive: false,
    syncDeadline: 0,
    pendingSync: Set(),
    assignments: Map(),
  }

  // ---------------------------------------------------------------------------------------
  // The group, as `Inner<Forming>`, `Inner<Formed>` and `Wrapper` change it

  pure def memberIds(g: Group): Set[int] = g.members.keys()

  pure def isCompletingRebalance(g: Group): bool =
    not(g.formed) and not(g.joinActive) and g.memberIds().size() > 0

  /// `Inner<Forming>::is_waiting`.
  pure def isWaiting(g: Group, m: int): bool =
    if (g.joinActive) g.joined.contains(m)
    else not(g.syncActive and g.pendingSync.contains(m))

  pure def sessionExpired(g: Group, at: int, m: int): bool =
    at - g.members.get(m) > SESSION_TIMEOUT

  pure def forgetPendingMembers(g: Group, at: int): (Group, bool) = {
    val kept = g.pendingMembers.keys().filter(m => g.pendingMembers.get(m) > at)
    ({ ...g, pendingMembers: g.pendingMembers.restrictTo(kept) },
     kept.size() < g.pendingMembers.keys().size())
  }

  pure def forgetRemovedMembers(g: Group): Group = {
    val ids = g.memberIds()
    {
      ...g,
      leader: if (g.leader != NO_LEADER and not(ids.contains(g.leader))) smallest(ids) else g.leader,
      joined: g.joined.intersect(ids),
      pendingSync: g.pendingSync.intersect(ids),
    }
  }

  /// `Inner<Forming>::remove_expired`.
  pure def removeExpiredForming(g: Group, at: int): (Group, bool) = {
    val kept = g.memberIds().filter(m => g.isWaiting(m) or not(g.sessionExpired(at, m)))
    val removed = kept.size() < g.memberIds().size()
    val pruned = { ...g, members: g.members.restrictTo(kept) }
    (if (removed) forgetRemovedMembers(pruned) else pruned, removed)
  }

  /// `Inner<Formed>::remove_expired`.
  pure def removeExpiredFormed(g: Group, at: int): (Group, bool) = {
    val kept = g.memberIds().filter(m => not(g.sessionExpired(at, m)))
    ({ ...g, members: g.members.restrictTo(kept) }, kept.size() < g.memberIds().size())
  }

  pure def removeMembersPendingSync(g: Group, at: int): (Group, bool) =
    if (g.syncActive and g.syncDeadline <= at) {
      val kept = g.memberIds().exclude(g.pendingSync)
      ({ ...g, members: g.members.restrictTo(kept), syncActive: false, pendingSync: Set() },
       kept.size() < g.memberIds().size())
    } else (g, false)

  pure def forgetPendingSync(g: Group, m: int): Group =
    if (g.syncActive) {
      val left = g.pendingSync.exclude(Set(m))
      if (left.size() == 0) { ...g, syncActive: false, pendingSync: Set() }
      else { ...g, pendingSync: left }
    } else g

  pure def restartSessionsOfSyncedMembers(g: Group, at: int): Group = {
    ...g,
    members: g.memberIds().mapBy(m =>
      if (g.syncActive and g.pendingSync.contains(m)) g.members.get(m) else at),
  }

  pure def startJoinPhase(g: Group, at: int): Group = {
    ...g,
    syncActive: false,
    pendingSync: Set(),
    joinActive: true,
    joinDeadline: at + REBALANCE_TIMEOUT,
    joined: Set(),
    initialDelay: false,
    newMemberAdded: false,
    delay: 0,
    remaining: 0,
  }

  pure def prepareRebalance(g: Group, at: int): Group = {
    val restarted = if (isCompletingRebalance(g)) restartSessionsOfSyncedMembers(g, at) else g
    startJoinPhase(restarted, at)
  }

  pure def prepareInitialRebalance(g: Group, at: int): Group = {
    ...g,
    syncActive: false,
    pendingSync: Set(),
    joinActive: true,
    joinDeadline: at + INITIAL_REBALANCE_DELAY,
    joined: Set(),
    initialDelay: true,
    newMemberAdded: false,
    delay: INITIAL_REBALANCE_DELAY,
    remaining: larger(REBALANCE_TIMEOUT - INITIAL_REBALANCE_DELAY, 0),
  }

  pure def allMembersJoined(g: Group): bool =
    g.pendingMembers.keys().size() == 0 and g.joinActive and g.memberIds().subseteq(g.joined)

  /// `Inner<Forming>::complete_join`. Every member is dynamic, so a member that did not
  /// rejoin is removed, and a group with members has a member that joined.
  pure def completeJoin(g: Group, at: int): Group =
    if (not(g.joinActive)) g
    else {
      val kept = g.memberIds().intersect(g.joined)
      val leader =
        if (not(g.hasProtocol)) NO_LEADER
        else if (g.joined.contains(g.leader)) g.leader
        else smallest(kept)
      val ended = {
        ...g,
        generation: g.generation + 1,
        joinActive: false,
        joined: Set(),
        initialDelay: false,
        newMemberAdded: false,
        delay: 0,
        remaining: 0,
      }
      if (kept.size() == 0)
        { ...ended, members: Map(), hasProtocol: false, leader: NO_LEADER, syncActive: false, pendingSync: Set() }
      else
        {
          ...ended,
          leader: leader,
          members: kept.mapBy(_ => at),
          syncActive: true,
          syncDeadline: at + REBALANCE_TIMEOUT,
          pendingSync: kept,
        }
    }

  pure def completeJoinIfAllJoined(g: Group, at: int): Group =
    if (allMembersJoined(g)) completeJoin(g, at) else g

  pure def completeJoinIfAllJoinedAfterJoin(g: Group, at: int): Group =
    if (g.joinActive and not(g.initialDelay)) completeJoinIfAllJoined(g, at) else g

  /// One turn of the loop in `Inner<Forming>::end_join_phase_after_deadline`.
  pure def endJoinPhaseOnce(g: Group, at: int): Group =
    if (g.joinActive and g.joinDeadline <= at) {
      if (g.initialDelay and g.newMemberAdded and g.remaining > 0) {
        val extension = smaller(g.delay, g.remaining)
        {
          ...g,
          remaining: larger(g.remaining - g.delay, 0),
          delay: extension,
          newMemberAdded: false,
          joinDeadline: g.joinDeadline + extension,
        }
      } else completeJoin(g, at)
    } else g

  /// `Inner<Forming>::end_join_phase_after_deadline`. Each extension uses up some of
  /// `remaining`, so the loop ends within `REBALANCE_TIMEOUT + 2` turns.
  pure def endJoinPhaseAfterDeadline(g: Group, at: int): Group =
    1.to(REBALANCE_TIMEOUT + 2).fold(g, (current, _) => endJoinPhaseOnce(current, at))

  pure def intoPreparingRebalance(g: Group, at: int): Group = {
    val leader = if (g.memberIds().contains(g.leader)) g.leader else smallest(g.memberIds())
    startJoinPhase({ ...g, formed: false, hasProtocol: true, leader: leader, assignments: Map() }, at)
  }

  /// `Wrapper::settle`.
  pure def settle(g: Group, at: int): Group =
    if (not(g.formed)) {
      val wasCompletingRebalance = isCompletingRebalance(g)
      val forgot = forgetPendingMembers(g, at)
      val expired = removeExpiredForming(forgot._1, at)
      val current = expired._1
      if (current.joinActive) {
        val joinedAll =
          if (forgot._2 or expired._2) completeJoinIfAllJoined(current, at) else current
        endJoinPhaseAfterDeadline(joinedAll, at)
      } else if (wasCompletingRebalance) {
        // `removed_members || remove_members_pending_sync(now)` short-circuits, so the
        // sync deadline is not checked when a session expired.
        if (expired._2)
          completeJoinIfAllJoined(prepareRebalance(forgetRemovedMembers(current), at), at)
        else {
          val unsynced = removeMembersPendingSync(current, at)
          if (unsynced._2)
            completeJoinIfAllJoined(prepareRebalance(forgetRemovedMembers(unsynced._1), at), at)
          else unsynced._1
        }
      } else current
    } else {
      val forgot = forgetPendingMembers(g, at)
      val expired = removeExpiredFormed(forgot._1, at)
      val unsynced = removeMembersPendingSync(expired._1, at)
      if (expired._2 or unsynced._2)
        completeJoinIfAllJoined(intoPreparingRebalance(unsynced._1, at), at)
      else unsynced._1
    }

  /// Whether `Wrapper::from_group_detail` gives a forming group a join phase: a group that
  /// a broker stored without its rebalance state.
  pure def needsSynthesizedJoinPhase(g: Group): bool =
    not(g.formed) and not(g.joinActive) and not(g.syncActive) and g.memberIds().size() > 0

  /// `Wrapper::from_group_detail`, which runs on each group that a broker reads from storage.
  pure def fromStored(g: Group): Group = {
    val leaderKept =
      if (not(g.formed) and not(g.memberIds().contains(g.leader))) { ...g, leader: NO_LEADER }
      else g
    if (needsSynthesizedJoinPhase(leaderKept)) {
      val lastContact = leaderKept.memberIds().fold(0, (latest, m) => larger(latest, leaderKept.members.get(m)))
      {
        ...leaderKept,
        joinActive: true,
        joinDeadline: lastContact + REBALANCE_TIMEOUT,
        joined: Set(),
        initialDelay: false,
        newMemberAdded: false,
        delay: 0,
        remaining: 0,
      }
    } else leaderKept
  }

  pure def joinResponse(g: Group, m: int): Reply = {
    code: "None",
    generation: g.generation,
    leader: g.leader,
    members: if (g.leader == m) g.memberIds() else Set(),
    assignment: Set(),
  }

  pure def replyToJoined(g: Group, m: int): Reply =
    if (not(g.joinActive) and g.memberIds().contains(m)) joinResponse(g, m) else HELD

  pure def markJoined(g: Group, m: int): Group =
    if (g.joinActive) { ...g, joined: g.joined.union(Set(m)) } else g

  pure def upsertMember(g: Group, at: int, m: int): Group =
    { ...g, members: g.members.put(m, at) }

  /// `Inner<Forming>::add_member`.
  pure def addMember(g: Group, at: int, m: int): (Group, Reply) = {
    val isEmpty = g.memberIds().size() == 0 and not(g.joinActive)
    val withProtocol = if (not(g.hasProtocol)) { ...g, hasProtocol: true, leader: NO_LEADER } else g
    val added = upsertMember(withProtocol, at, m)
    val led = if (added.leader == NO_LEADER) { ...added, leader: m } else added
    val phased =
      if (led.joinActive) (if (led.initialDelay) { ...led, newMemberAdded: true } else led)
      else if (isEmpty) prepareInitialRebalance(led, at)
      else prepareRebalance(led, at)
    val result = completeJoinIfAllJoinedAfterJoin(markJoined(phased, m), at)
    (result, replyToJoined(result, m))
  }

  /// `Inner<Forming>::update_member`. Every client joins with the same metadata.
  pure def updateMember(g: Group, at: int, m: int): (Group, Reply) = {
    val isWaitingInJoin = g.joinActive and g.joined.contains(m)
    val result =
      if (isWaitingInJoin) g
      else {
        val upserted = upsertMember(g, at, m)
        val phased = if (upserted.joinActive) upserted else prepareRebalance(upserted, at)
        completeJoinIfAllJoinedAfterJoin(markJoined(phased, m), at)
      }
    (result, replyToJoined(result, m))
  }

  pure def addPendingMember(g: Group, at: int, m: int): Group =
    { ...g, pendingMembers: g.pendingMembers.put(m, at + SESSION_TIMEOUT) }

  /// `JoinGroup`, version 4 or later, from a dynamic member.
  pure def join(g: Group, at: int, m: int, memberKnown: bool): (Group, Reply) =
    if (not(memberKnown)) (addPendingMember(g, at, m), answer("MemberIdRequired"))
    else if (g.pendingMembers.keys().contains(m)) {
      val unpended = { ...g, pendingMembers: g.pendingMembers.withoutKey(m) }
      addMember(if (g.formed) intoPreparingRebalance(unpended, at) else unpended, at, m)
    }
    else if (not(g.memberIds().contains(m))) (g, answer("UnknownMemberId"))
    else if (g.formed) {
      if (g.leader != m) (g, joinResponse(g, m))
      else updateMember(intoPreparingRebalance(g, at), at, m)
    }
    else if (isCompletingRebalance(g)) (g, joinResponse(g, m))
    else updateMember(g, at, m)

  /// `SyncGroup`. The coordinator keeps the leader's assignment for each member, and gives
  /// each other member an empty one.
  pure def sync(g: Group, at: int, m: int, generation: int, proposed: int -> Set[int]): (Group, Reply) =
    if (not(g.memberIds().contains(m))) (g, answer("UnknownMemberId"))
    else if (generation != g.generation) (g, answer("IllegalGeneration"))
    else if (g.formed) {
      val synced =
        if (g.syncActive and g.pendingSync.contains(m)) upsertMember(forgetPendingSync(g, m), at, m)
        else g
      (synced, { ...answer("None"), assignment: synced.assignments.get(m) })
    }
    else if (g.joinActive) (g, answer("RebalanceInProgress"))
    else {
      val synced = forgetPendingSync(g, m)
      if (not(synced.hasProtocol) or synced.leader == NO_LEADER) (synced, answer("RebalanceInProgress"))
      else if (synced.leader != m) (synced, HELD)
      else {
        val assignments = synced.memberIds().mapBy(id =>
          if (proposed.keys().contains(id)) proposed.get(id) else Set())
        val formed = { ...restartSessionsOfSyncedMembers(synced, at), formed: true, assignments: assignments }
        (formed, { ...answer("None"), assignment: assignments.get(m) })
      }
    }

  pure def heartbeat(g: Group, at: int, m: int, generation: int): (Group, Reply) =
    if (not(g.memberIds().contains(m))) (g, answer("UnknownMemberId"))
    else if (generation != g.generation) (g, answer("IllegalGeneration"))
    else (upsertMember(g, at, m), answer(if (g.joinActive) "RebalanceInProgress" else "None"))

  /// `LeaveGroup` of one member, by member id.
  pure def leave(g: Group, at: int, m: int): (Group, Reply) = {
    val wasCompletingRebalance = isCompletingRebalance(g)
    val isPending = g.pendingMembers.keys().contains(m)
    val isMember = g.memberIds().contains(m)
    val removed =
      if (isPending) { ...g, pendingMembers: g.pendingMembers.withoutKey(m) }
      else if (isMember) forgetPendingSync({ ...g, members: g.members.withoutKey(m) }, m)
      else g
    val result =
      if (not(isPending or isMember)) g
      else if (g.formed) completeJoinIfAllJoined(intoPreparingRebalance(removed, at), at)
      else {
        val forgot = forgetRemovedMembers(removed)
        if (forgot.joinActive) completeJoinIfAllJoinedAfterJoin(forgot, at)
        else if (wasCompletingRebalance) completeJoinIfAllJoined(prepareRebalance(forgot, at), at)
        else forgot
      }
    (result, answer("None"))
  }

  /// `Inner::offset_commit_fence` for a commit from a member with a generation.
  pure def commitFence(g: Group, at: int, m: int, generation: int): (Group, Reply) =
    if (not(g.memberIds().contains(m))) (g, answer("UnknownMemberId"))
    else if (generation != g.generation) (g, answer("IllegalGeneration"))
    else if (isCompletingRebalance(g)) (g, answer("RebalanceInProgress"))
    else (upsertMember(g, at, m), answer("None"))

  pure def handle(g: Group, at: int, m: int, r: Request): (Group, Reply) =
    if (r.kind == "join") join(g, at, m, r.memberKnown)
    else if (r.kind == "sync") sync(g, at, m, r.generation, r.proposed)
    else if (r.kind == "heartbeat") heartbeat(g, at, m, r.generation)
    else if (r.kind == "leave") leave(g, at, m)
    else commitFence(g, at, m, r.generation)

  // ---------------------------------------------------------------------------------------
  // The broker's request loop, as `Controller` runs it

  /// The request after its answer: a held `JoinGroup` or `SyncGroup` reads the group again,
  /// until its hold limit, and an accepted commit stores its offsets next.
  pure def afterAnswer(r: Request, updated: Group, reply: Reply, at: int): Request =
    if (reply.code == "Held") {
      val since = if (r.heldSince < 0) at else r.heldSince
      if (at - since > 2 * REBALANCE_TIMEOUT)
        { ...r, stage: "done", reply: answer("RebalanceInProgress") }
      else
        { ...r, stage: "read", cacheAllowed: true, heldSince: since }
    }
    else if (r.kind == "commit" and reply.code == "None")
      { ...r, stage: "offsets", checkedGeneration: updated.generation }
    else
      { ...r, stage: "done", reply: reply }

  pure def isHeartbeatOrLeave(r: Request): bool = r.kind == "heartbeat" or r.kind == "leave"

  // ---------------------------------------------------------------------------------------
  // Actions

  action keepStorage = all {
    stored' = stored,
    storedVersion' = storedVersion,
    generationDecreased' = generationDecreased,
  }

  action keepOffsets = all {
    committed' = committed,
    staleCommitLanded' = staleCommitLanded,
    committedGenerationDecreased' = committedGenerationDecreased,
  }

  action init = all {
    now' = 0,
    stored' = emptyGroup,
    storedVersion' = NO_VERSION,
    cache' = Map(),
    clients' = CLIENTS.mapBy(_ => {
      status: "idle",
      memberKnown: false,
      generation: -1,
      isLeader: false,
      members: Set(),
      assignment: Set(),
    }),
    requests' = Map(),
    committed' = Map(),
    generationDecreased' = false,
    staleCommitLanded' = false,
    committedGenerationDecreased' = false,
  }

  pure def newRequest(kind: str, broker: str): Request = {
    kind: kind,
    broker: broker,
    stage: "read",
    memberKnown: false,
    generation: -1,
    proposed: Map(),
    partitions: Set(),
    cacheAllowed: false,
    heldSince: -1,
    readAt: 0,
    readVersion: NO_VERSION,
    updated: emptyGroup,
    reply: answer("None"),
    checkedGeneration: -1,
  }

  /// Gives the leader's assignment: the members in id order take the partitions in turn.
  pure def leaderAssignment(members: Set[int]): int -> Set[int] = {
    val ordered = range(0, MAX_CLIENT + 1).select(id => members.contains(id))
    val n = ordered.length()
    members.mapBy(m => PARTITIONS.filter(p => n > 0 and ordered[p % n] == m))
  }

  action send(c: int, r: Request): bool = all {
    not(requests.keys().contains(c)),
    requests' = requests.put(c, r),
    now' = now,
    cache' = cache,
    clients' = clients,
    keepStorage,
    keepOffsets,
  }

  action clientJoin(c: int, b: str): bool = all {
    clients.get(c).status == "idle",
    send(c, { ...newRequest("join", b), memberKnown: clients.get(c).memberKnown }),
  }

  action clientSync(c: int, b: str): bool = all {
    clients.get(c).status == "joined",
    send(c, {
      ...newRequest("sync", b),
      generation: clients.get(c).generation,
      proposed: if (clients.get(c).isLeader) leaderAssignment(clients.get(c).members) else Map(),
    }),
  }

  action clientHeartbeat(c: int, b: str): bool = all {
    clients.get(c).status == "stable",
    send(c, { ...newRequest("heartbeat", b), generation: clients.get(c).generation, cacheAllowed: true }),
  }

  action clientCommit(c: int, b: str): bool = all {
    clients.get(c).status == "stable",
    clients.get(c).assignment.size() > 0,
    send(c, {
      ...newRequest("commit", b),
      generation: clients.get(c).generation,
      partitions: clients.get(c).assignment,
    }),
  }

  action clientLeave(c: int, b: str): bool = all {
    Set("joined", "stable").contains(clients.get(c).status),
    clients.get(c).memberKnown,
    send(c, { ...newRequest("leave", b), cacheAllowed: true }),
  }

  /// The client stops for good. A request that it sent still runs on its broker.
  action clientCrash(c: int): bool = all {
    clients.get(c).status != "crashed",
    CLIENTS.filter(id => clients.get(id).status == "crashed").size() < MAX_CRASHES,
    clients' = clients.setBy(c, client => { ...client, status: "crashed" }),
    now' = now,
    cache' = cache,
    requests' = requests,
    keepStorage,
    keepOffsets,
  }

  /// The broker reads the group, settles it, and runs the request on it.
  action readGroup(c: int, fromCache: bool): bool = all {
    requests.keys().contains(c),
    requests.get(c).stage == "read",
    not(fromCache) or (requests.get(c).cacheAllowed and cache.keys().contains(requests.get(c).broker)),
    {
      val r = requests.get(c)
      val fromStorage: Cached = {
        group: if (storedVersion == NO_VERSION) emptyGroup else fromStored(stored),
        version: storedVersion,
      }
      val read: Cached =
        if (fromCache and cache.keys().contains(r.broker)) cache.get(r.broker) else fromStorage
      val handled = handle(settle(read.group, now), now, c, r)
      val updated = handled._1
      val reply = handled._2
      val unchanged = updated == read.group
      val afterRead: Request =
        if (unchanged and fromCache and isHeartbeatOrLeave(r))
          { ...r, cacheAllowed: false }
        else if (unchanged and not(r.kind == "commit" and read.version == NO_VERSION))
          afterAnswer(r, updated, reply, now)
        else
          { ...r, stage: "write", readAt: now, readVersion: read.version, updated: updated, reply: reply }
      all {
        requests' = requests.set(c, afterRead),
        cache' =
          if (not(fromCache) and storedVersion != NO_VERSION) cache.put(r.broker, fromStorage)
          else cache,
        now' = now,
        clients' = clients,
        keepStorage,
        keepOffsets,
      }
    },
  }

  /// The broker stores the group if storage still holds the version that it read.
  action writeGroup(c: int): bool = all {
    requests.keys().contains(c),
    requests.get(c).stage == "write",
    {
      val r = requests.get(c)
      if (storedVersion == r.readVersion) all {
        stored' = r.updated,
        storedVersion' = storedVersion + 1,
        generationDecreased' = (generationDecreased or r.updated.generation < stored.generation),
        cache' = cache.put(r.broker, { group: r.updated, version: storedVersion + 1 }),
        requests' = requests.set(c, afterAnswer(r, r.updated, r.reply, r.readAt)),
        now' = now,
        clients' = clients,
        keepOffsets,
      } else all {
        cache' = cache.put(r.broker, { group: fromStored(stored), version: storedVersion }),
        requests' = requests.set(c, {
          ...r,
          stage: "read",
          cacheAllowed: if (r.kind == "join" or r.kind == "sync") true else r.cacheAllowed,
        }),
        now' = now,
        clients' = clients,
        keepStorage,
        keepOffsets,
      }
    },
  }

  /// The broker stores the offsets of an accepted commit, after the group's write landed.
  action storeOffsets(c: int): bool = all {
    requests.keys().contains(c),
    requests.get(c).stage == "offsets",
    {
      val r = requests.get(c)
      val generationAtWrite = stored.generation
      if (ENGINE_FENCES_GENERATION and generationAtWrite != r.checkedGeneration) all {
        requests' = requests.set(c, { ...r, stage: "done", reply: answer("IllegalGeneration") }),
        keepOffsets,
        now' = now,
        cache' = cache,
        clients' = clients,
        keepStorage,
      } else all {
        requests' = requests.set(c, { ...r, stage: "done", reply: answer("None") }),
        committed' = r.partitions.fold(committed, (offsets, p) =>
          offsets.put(p, { client: c, generation: r.checkedGeneration })),
        staleCommitLanded' = (staleCommitLanded or generationAtWrite != r.checkedGeneration),
        committedGenerationDecreased' = (committedGenerationDecreased or r.partitions.exists(p =>
          committed.keys().contains(p) and committed.get(p).generation > r.checkedGeneration)),
        now' = now,
        cache' = cache,
        clients' = clients,
        keepStorage,
      }
    },
  }

  /// What a client of the classic eager protocol does with an answer. A client that rejoins
  /// gives up its assignment first.
  pure def received(client: Client, c: int, r: Request): Client =
    if (client.status == "crashed") client
    else {
      val code = r.reply.code
      val rejoining = { ...client, status: "idle", generation: -1, isLeader: false, members: Set(), assignment: Set() }
      val forgotten = { ...rejoining, memberKnown: false }
      if (r.kind == "join") {
        if (code == "None")
          {
            ...client,
            status: "joined",
            memberKnown: true,
            generation: r.reply.generation,
            isLeader: r.reply.leader == c,
            members: r.reply.members,
            assignment: Set(),
          }
        else if (code == "MemberIdRequired") { ...rejoining, memberKnown: true }
        else if (code == "UnknownMemberId") forgotten
        else rejoining
      }
      else if (r.kind == "leave") forgotten
      else if (code == "None")
        (if (r.kind == "sync") { ...client, status: "stable", assignment: r.reply.assignment } else client)
      else if (code == "UnknownMemberId") forgotten
      else rejoining
    }

  action receive(c: int): bool = all {
    requests.keys().contains(c),
    requests.get(c).stage == "done",
    clients' = clients.set(c, received(clients.get(c), c, requests.get(c))),
    requests' = requests.keys().exclude(Set(c)).mapBy(id => requests.get(id)),
    now' = now,
    cache' = cache,
    keepStorage,
    keepOffsets,
  }

  action tick: bool = all {
    now < MAX_TIME,
    now' = now + 1,
    cache' = cache,
    clients' = clients,
    requests' = requests,
    keepStorage,
    keepOffsets,
  }

  /// One step: a crash in about 1 step in 100, a tick in about 1 in 8, and otherwise one of
  /// the client's requests moves on. The simulator picks among the enabled branches of `any`
  /// with equal odds, and a crash and a tick are almost always enabled. With both in the same
  /// `any`, every trace crashed a client before generation 1 and ran the clock out, and so few
  /// traces formed a group that the invariants were barely tested on formed groups.
  action step = {
    nondet c = CLIENTS.oneOf()
    nondet b = BROKERS.oneOf()
    nondet fromCache = Set(true, false).oneOf()
    nondet roll = 0.to(99).oneOf()
    if (roll == 0) clientCrash(c)
    else if (roll < 13) tick
    else any {
      clientJoin(c, b),
      clientSync(c, b),
      clientHeartbeat(c, b),
      clientCommit(c, b),
      clientLeave(c, b),
      readGroup(c, fromCache),
      writeGroup(c),
      storeOffsets(c),
      receive(c),
    }
  }

  // ---------------------------------------------------------------------------------------
  // Invariants of the stored group

  /// A group's leader is one of its members.
  invariant LeaderIsMember =
    stored.leader != NO_LEADER implies stored.memberIds().contains(stored.leader)

  /// A group without a protocol has no leader, as `Forming` cannot represent one.
  invariant NoLeaderWithoutProtocol =
    not(stored.hasProtocol) implies stored.leader == NO_LEADER

  /// A formed group has a leader, and holds an assignment for each of its members.
  invariant FormedGroupIsComplete =
    stored.formed implies all {
      stored.leader != NO_LEADER,
      stored.assignments.keys() == stored.memberIds(),
      not(stored.joinActive),
    }

  /// A forming group either waits in a join phase or for `SyncGroup`, never both.
  invariant OnePhaseAtATime = not(stored.joinActive and stored.syncActive)

  /// The join phase and the pending syncs name only members.
  invariant PhasesNameOnlyMembers = all {
    stored.joined.subseteq(stored.memberIds()),
    stored.pendingSync.subseteq(stored.memberIds()),
  }

  /// An empty group that waits for no join phase has no protocol, so that the next member
  /// chooses one.
  invariant EmptyGroupHasNoProtocol =
    (not(stored.formed) and stored.memberIds().size() == 0 and not(stored.joinActive))
      implies not(stored.hasProtocol)

  /// The coordinator never stores a forming group with members that waits for neither a
  /// join phase nor `SyncGroup`. `Wrapper::from_group_detail` gives such a group a join
  /// phase, for a group that a broker stored without its rebalance state.
  invariant StoredGroupHasRebalanceState = not(needsSynthesizedJoinPhase(stored))

  /// No write moves the stored group to an earlier generation.
  invariant GenerationNeverDecreases = not(generationDecreased)

  // Invariants of what clients believe

  /// Two clients that hold an assignment from the same generation hold different partitions.
  invariant SameGenerationAssignmentsAreDisjoint =
    tuples(CLIENTS, CLIENTS).forall(((c1, c2)) =>
      (c1 != c2
        and clients.get(c1).status == "stable"
        and clients.get(c2).status == "stable"
        and clients.get(c1).generation == clients.get(c2).generation)
      implies clients.get(c1).assignment.intersect(clients.get(c2).assignment).size() == 0)

  // Invariants of committed offsets

  /// Storage refuses a commit if the group moved to another generation after the
  /// coordinator checked it, as Kafka's coordinator does by checking and storing at once.
  invariant StaleCommitIsRefused = not(staleCommitLanded)

  /// A commit from an earlier generation never replaces one from a later generation, so a
  /// member that paused through a rebalance does not overwrite the offset of the
  /// partition's new owner.
  invariant CommittedGenerationNeverDecreases = not(committedGenerationDecreased)

  // Observations, which show that the simulator reaches the states that the invariants are
  // about, so that an invariant does not hold only because nothing happens.

  observation GroupFormsWithTwoMembers = stored.formed and stored.memberIds().size() == 2
  observation GroupReachesGeneration3 = stored.generation >= 3
  observation TwoClientsStable = CLIENTS.filter(c => clients.get(c).status == "stable").size() >= 2
  observation OffsetCommitted = committed.keys().size() > 0
}

/// Engines that ignore the generation of a commit: every built-in engine at the time of
/// writing, through the default `Storage::offset_commit_in_generation`. The timeouts are
/// long against the simulator's clock, so that clients finish rebalances before their
/// sessions expire.
module unfenced {
  import consumer_group(
    CLIENTS = Set(1, 2, 3),
    BROKERS = Set("b1", "b2"),
    PARTITIONS = Set(0, 1),
    SESSION_TIMEOUT = 8,
    REBALANCE_TIMEOUT = 10,
    INITIAL_REBALANCE_DELAY = 2,
    MAX_TIME = 40,
    MAX_CRASHES = 1,
    ENGINE_FENCES_GENERATION = false
  ).*
}

/// An engine that refuses a commit when the stored group has moved to another generation.
module fenced {
  import consumer_group(
    CLIENTS = Set(1, 2, 3),
    BROKERS = Set("b1", "b2"),
    PARTITIONS = Set(0, 1),
    SESSION_TIMEOUT = 8,
    REBALANCE_TIMEOUT = 10,
    INITIAL_REBALANCE_DELAY = 2,
    MAX_TIME = 40,
    MAX_CRASHES = 1,
    ENGINE_FENCES_GENERATION = true
  ).*
}

/// A scripted trace on an engine that ignores the generation of a commit.
module paused_commit {
  import consumer_group(
    CLIENTS = Set(1, 2),
    BROKERS = Set("b1", "b2"),
    PARTITIONS = Set(0, 1),
    SESSION_TIMEOUT = 3,
    REBALANCE_TIMEOUT = 4,
    INITIAL_REBALANCE_DELAY = 1,
    MAX_TIME = 14,
    MAX_CRASHES = 1,
    ENGINE_FENCES_GENERATION = false
  ).*

  /// A member's commit passes the coordinator's check at generation 1, then pauses before it
  /// stores its offsets. The join phase ends without the member, the other member becomes
  /// the partitions' owner at generation 2 and commits, and then the paused commit lands and
  /// replaces the new owner's offsets with offsets from generation 1.
  run pausedCommitOverwritesNewOwnerTest =
    init
      // Client 1 gets a member id, joins, waits out the initial delay and leads generation 1.
      .then(clientJoin(1, "b1")).then(readGroup(1, false)).then(writeGroup(1)).then(receive(1))
      .then(clientJoin(1, "b1")).then(readGroup(1, false)).then(writeGroup(1))
      .then(tick)
      .then(readGroup(1, false)).then(writeGroup(1)).then(receive(1))
      .then(clientSync(1, "b1")).then(readGroup(1, false)).then(writeGroup(1)).then(receive(1))
      .expect(clients.get(1).status == "stable" and clients.get(1).generation == 1)
      // Client 2 joins on another broker, which starts a join phase.
      .then(clientJoin(2, "b2")).then(readGroup(2, false)).then(writeGroup(2)).then(receive(2))
      .then(clientJoin(2, "b2")).then(readGroup(2, false)).then(writeGroup(2))
      .expect(stored.joinActive and stored.generation == 1)
      // Client 1 commits at generation 1, which the join phase allows. The commit refreshes
      // the member's contact, so the clock moves first, to make the commit write the group as
      // it does in Rust. The group's write lands, and the request pauses before it stores
      // the offsets.
      .then(tick)
      .then(clientCommit(1, "b1")).then(readGroup(1, false)).then(writeGroup(1))
      .expect(requests.get(1).stage == "offsets" and requests.get(1).checkedGeneration == 1)
      // The join phase ends at its deadline without client 1, and client 2 leads
      // generation 2 alone.
      .then(4.reps(_ => tick))
      .then(readGroup(2, false)).then(writeGroup(2)).then(receive(2))
      .then(clientSync(2, "b2")).then(readGroup(2, false)).then(writeGroup(2)).then(receive(2))
      .expect(clients.get(2).status == "stable" and clients.get(2).generation == 2)
      .expect(clients.get(2).assignment == Set(0, 1))
      // Client 2 commits at generation 2.
      .then(tick)
      .then(clientCommit(2, "b2")).then(readGroup(2, false)).then(writeGroup(2)).then(storeOffsets(2))
      .expect(committed.get(0).generation == 2)
      // Client 1's paused commit lands, and replaces it.
      .then(storeOffsets(1))
      .expect(committed.get(0) == { client: 1, generation: 1 })
      .expect(not(CommittedGenerationNeverDecreases) and not(StaleCommitIsRefused))
}
