# Quint specifications

These files specify parts of Nisshi in [Quint](https://quint-lang.org). The Quint simulator
runs each specification and checks its invariants in every state that it reaches.

Install Quint with `brew install quint` or `npm install -g @informalsystems/quint`.

## Classic consumer groups: `consumer_group.qnt`

`consumer_group.qnt` models the classic group coordinator in
`nisshi-broker/src/coordinator/group/administrator.rs`. Clients of the eager protocol send
`JoinGroup`, `SyncGroup`, `Heartbeat`, `LeaveGroup` and `OffsetCommit` to brokers that share
one storage.

A broker serves a request in three steps:

1. It reads the group from storage or from its cache.
2. It makes each change whose deadline has passed, and runs the request on the group.
3. It stores the group with a conditional write, and reads again if another write landed first.

The model keeps these steps apart, so the simulator runs other clients' requests between them.

### Modules

The module `consumer_group` holds the model. Each other module sets its constants:

| Module | Storage engine | Use |
| --- | --- | --- |
| `fenced` | refuses a commit if the stored group has moved to another generation | simulation |
| `unfenced` | ignores the generation of a commit, as every built-in engine does | simulation |
| `paused_commit` | ignores the generation of a commit | the scripted trace `pausedCommitOverwritesNewOwnerTest` |

### Running it

Run the scripted trace:

```shell
quint test consumer_group.qnt --main paused_commit
```

Simulate, and check every invariant:

```shell
quint run consumer_group.qnt --main fenced --max-samples 100000 --max-steps 250 \
  --invariants LeaderIsMember NoLeaderWithoutProtocol FormedGroupIsComplete OnePhaseAtATime \
    PhasesNameOnlyMembers EmptyGroupHasNoProtocol StoredGroupHasRebalanceState \
    GenerationNeverDecreases \
    SameGenerationAssignmentsAreDisjoint StaleCommitIsRefused CommittedGenerationNeverDecreases
```

The run reports how many traces reach each `observation`, such as a group that forms with two
members. If no trace reaches an observation, the run did not test the invariants in that
state. Raise `--max-samples` or `--max-steps` until every observation is reached.

`step` crashes a client in about 1 step in 100 and moves the clock in about 1 in 8. The
simulator gives each enabled branch of an `any` the same odds, and a crash and a tick are almost
always enabled. With both in the same `any`, every trace crashed a client before the group
formed and ran the clock out, and fewer than 2% of traces formed a group with two members. If
you change `step`, check that the observations still show traces that form groups and commit
offsets.

### Invariants

- **The stored group is consistent.** A leader is a member, a formed group holds an
  assignment for each member, and a forming group is in one phase at a time.
- **The stored group keeps its rebalance state.** The coordinator never stores a forming
  group with members that waits for neither a join phase nor `SyncGroup`. Only a group from a
  broker that stored no rebalance state needs the join phase that `from_group_detail` adds.
- **Generations only grow.** No write moves the group to an earlier generation.
- **One generation assigns each partition once.** Two clients that hold assignments from the
  same generation hold different partitions.
- **A stale commit does not land.** `StaleCommitIsRefused` and
  `CommittedGenerationNeverDecreases` hold only if the engine fences commits by generation.
  `unfenced` violates them: the coordinator checks a commit, and stores its offsets in a later
  step. If the group moves to the next generation between the two steps, the old member's
  offsets replace the new owner's. `pausedCommitOverwritesNewOwnerTest` shows the steps.

### What the model leaves out

- Static members (`group.instance.id`), and `JoinGroup` before version 4, which joins without
  `MEMBER_ID_REQUIRED`.
- Subscription changes. Every client joins with the same metadata.
- Different timeouts for different clients.
- New member ids. A client joins with its own id every time. A crashed client never restarts,
  because a restarted client with the same id would take the old member's place.
- The age limit of a broker's cache. A request that may read the cache reads whatever the
  broker last learned, and a read from storage updates the cache in the same step.
- `DeleteGroups`, `OffsetFetch`, `TxnOffsetCommit`, and commits without a generation.
