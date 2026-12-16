#!/usr/bin/env bash
# Model-check the TLA+ specifications in specs/ with TLC.
#
# Three kinds of check, and the script exits 0 only when every one behaves
# as expected:
#   pass       a correct configuration: TLC must finish with no violation and
#              no deadlock. Deadlock detection is on: each model says which
#              final or parked states may stutter, so a state with no
#              successor is a real stall.
#   <Inv>      a deliberately broken variant: TLC must report exactly that
#              invariant violated (exit 12), or for "temporal" a violated
#              temporal property (exit 13).
#   reach:<W>  a reachability witness: the correct configuration's constants
#              are checked against the invariant W alone ("NeverX"), and TLC
#              must report it violated, which proves the model reaches X.
# So a model that has gone vacuous (reaches nothing, or checks nothing)
# fails this script too.
#
# Where TLC runs, safe by default:
#   - with a local Java when one works ($JAVA_HOME/bin/java, or `java` on
#     PATH, whose `-version` succeeds);
#   - otherwise in Docker, on a JRE image pinned by digest, in a container
#     capped at --memory 1536m --cpus 2;
#   - with the Java heap capped at DURABO_TLC_HEAP (default 1g) and
#     DURABO_TLC_WORKERS workers (default 2) either way;
#   - one check at a time: never two models at once.
#
# Usage:
#   scripts/check-tla.sh                  # every check
#   scripts/check-tla.sh LeaseFencing ... # only the named configs; a correct
#                                         # config brings its witnesses; an
#                                         # unknown name is an error (exit 2)
#   scripts/check-tla.sh --module WakeArming
#                                         # every check of one model (repeatable,
#                                         # and combinable with config names)
#   scripts/check-tla.sh --list-modules   # the models, one per line: CI runs one
#                                         # job per model, in parallel
#
# Environment:
#   DURABO_TLC_LOCAL    1: local Java only; 0: Docker only; unset: local if one works
#   DURABO_TLC_HEAP     Java heap cap, as for -Xmx (default 1g)
#   DURABO_TLC_WORKERS  TLC worker threads (default 2, always 1 for expected temporal violations)
#   DURABO_TLC_IMAGE    JRE image for Docker; must be pinned by digest (@sha256:)
#   TLA2TOOLS_URL        where to fetch tla2tools.jar when specs/.tools has none
#                        (default: the pinned release's immutable URL; whatever
#                        is downloaded must match the pinned SHA-256, and a
#                        failed or mismatched download leaves nothing behind)
set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)
specs="$root/specs"
outdir="$specs/.out"
jar="$specs/.tools/tla2tools.jar"
# TLA+ Tools release v1.7.4 (manifest "2.0 2024-08-08", revision 5a47802; TLC 2.19),
# fetched from that release's own URL, which never changes; the hash pins the file.
jar_sha256=936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88
url=${TLA2TOOLS_URL:-https://github.com/tlaplus/tlaplus/releases/download/v1.7.4/tla2tools.jar}
# eclipse-temurin:21-jre, pinned to the multi-platform index digest.
image=${DURABO_TLC_IMAGE:-eclipse-temurin:21-jre@sha256:f37956012e0cb88400e5b3689aeae2d2d735364c1922ae2225536163b5a99f56}
heap=${DURABO_TLC_HEAP:-1g}
workers=${DURABO_TLC_WORKERS:-2}

# config, module, expected outcome (see the header). Witness entries name the
# correct config whose constants they use.
checks=(
  "LeaseFencing            LeaseFencing pass"
  "LeaseFencing            LeaseFencing reach:NeverRenewed"
  "LeaseFencing            LeaseFencing reach:NeverLostThenSucceeded"
  "LeaseFencing            LeaseFencing reach:NeverForcedCancel"
  "LeaseFencing            LeaseFencing reach:NeverRecoveryExhausted"
  "LeaseFencing            LeaseFencing reach:NeverStaleCallRaces"
  "LeaseFencing            LeaseFencing reach:NeverLateCallLocked"
  "LeaseFencing            LeaseFencing reach:NeverRetryCheckpoint"
  "LeaseFencing            LeaseFencing reach:NeverExpiredAtLock"
  "LeaseFencingRetries     LeaseFencing pass"
  "LeaseFencingRetries     LeaseFencing reach:NeverRetryCheckpoint"
  "LeaseFencingRetries     LeaseFencing reach:NeverRepeatAfterTakeover"
  "LeaseFencingSuspend     LeaseFencing pass"
  "LeaseFencingSuspend     LeaseFencing reach:NeverSuspendedThenSucceeded"
  "LeaseFencingSuspend     LeaseFencing reach:NeverStaleCallRaces"
  "LeaseFencingClockJumps  LeaseFencing pass"
  "LeaseFencingClockJumps  LeaseFencing reach:NoRevival"
  "LeaseFencingNoLock      LeaseFencing CheckpointsFenced"
  "LeaseFencingNoFence     LeaseFencing CheckpointsFenced"
  "LeaseFencingNoExpiry    LeaseFencing ExpiredCallsFail"
  "LeaseFencingStaleClock  LeaseFencing NoRevival"
  "LeaseFencingNoForce     LeaseFencing temporal"
  "LeaseFencingStaleCall   LeaseFencing ExpiredCallsFail"
  "LeaseFencingReplayLoose LeaseFencing ExpiredCallsFail"
  "LeaseFencingReplayWrites LeaseFencing OnlyCurrentEpochWrites"
  "LeaseFencingSnapshots   LeaseFencing pass"
  "LeaseFencingSnapshots   LeaseFencing reach:NeverStaleSnapshotLocked"
  "LeaseFencingSnapshotRead LeaseFencing ExpiredCallsFail"
  "LeaseFencingChargeLoss  LeaseFencing FailuresCountOnlyFailures"
  "WaitMailbox             WaitMailbox  pass"
  "WaitMailbox             WaitMailbox  reach:NeverWokenByMessage"
  "WaitMailbox             WaitMailbox  reach:NeverReceivedAtOnce"
  "WaitMailbox             WaitMailbox  reach:NeverTimedOut"
  "WaitMailbox             WaitMailbox  reach:NeverCancelledWaiting"
  "WaitMailbox             WaitMailbox  reach:NeverOpenWithoutDeadline"
  "WaitMailbox             WaitMailbox  reach:NeverSucceededAfterDrop"
  "WaitMailboxWaiterNoLock WaitMailbox  NoLostWakeup"
  "WaitMailboxSenderNoLock WaitMailbox  NoLostWakeup"
  "ChildCancel             ChildCancel  pass"
  "ChildCancel             ChildCancel  reach:NeverWokenByLastChild"
  "ChildCancel             ChildCancel  reach:NeverGrandchildCancelled"
  "ChildCancel             ChildCancel  reach:NeverOrphanCancelled"
  "ChildCancel             ChildCancel  reach:NeverRootSucceeded"
  "ChildCancelRR           ChildCancel  pass"
  "ChildCancelRR           ChildCancel  reach:NeverWokenByLastChild"
  "ChildCancelRR           ChildCancel  reach:NeverRootSucceeded"
  "ChildCancelChildNoLock  ChildCancel  NoLostChildWakeup"
  "ChildCancelNoCascade    ChildCancel  temporal"
  "ChildCancelRRNoWrite    ChildCancel  NoLostChildWakeup"
  "FlowSlots               FlowSlots    pass"
  "FlowSlots               FlowSlots    reach:NeverHeld"
  "FlowSlots               FlowSlots    reach:NeverReaped"
  "FlowSlots               FlowSlots    reach:NeverLockedHolderSkipped"
  "FlowSlots               FlowSlots    reach:NeverAllDone"
  "FlowSlots               FlowSlots    reach:NeverStranded"
  "FlowSlotsRetain         FlowSlots    pass"
  "FlowSlotsRetain         FlowSlots    reach:NeverSleptHoldingSlot"
  "FlowSlotsRetain         FlowSlots    reach:NeverAborted"
  "FlowSlotsNoKeyLock      FlowSlots    SlotsNeverOverAllocated"
  "FlowSlotsReapLeaks      FlowSlots    EligibleSlotFreedInPass"
  "FlowSlotsChanges        FlowSlots    pass"
  "FlowSlotsChanges        FlowSlots    reach:NeverPaidAtClaim"
  "FlowSlotsChanges        FlowSlots    reach:NeverOrphanToken"
  "FlowSlotsChanges        FlowSlots    reach:NeverParkedOnHeldDebt"
  "FlowSlotsChanges        FlowSlots    reach:NeverPaidByJob"
  "FlowSlotsChangesRetain  FlowSlots    pass"
  "FlowSlotsChangesRetain  FlowSlots    reach:NeverKeptPastRemoval"
  "FlowSlotsChangesRetain  FlowSlots    reach:NeverWaitedPastRemoval"
  "FlowSlotsRemoveHolders  FlowSlots    NoWorkerWaitsOnPutQueue"
  "FlowSlotsIgnoreOwed     FlowSlots    NoGrantAtLimit"
  "FlowSlotsFreeAborts     FlowSlots    pass"
  "FlowSlotsFreeAborts     FlowSlots    reach:NeverPayAborted"
  "FlowSlotsFreeAborts     FlowSlots    reach:NeverParkedOnHeldDebt"
  "FlowSlotsIgnoreLocked   FlowSlots    NoGrantAtLimit"
  "FlowSlotsSnapshots      FlowSlots    pass"
  "FlowSlotsSnapshots      FlowSlots    reach:NeverSnapshotStale"
  "FlowSlotsSnapshotFree   FlowSlots    NoGrantAtLimit"
  "FlowRates               FlowRates    pass"
  "FlowRates               FlowRates    reach:NeverHeld"
  "FlowRates               FlowRates    reach:NeverClaimAdmits"
  "FlowRates               FlowRates    reach:NeverBurst"
  "FlowRates               FlowRates    reach:NeverRetryStarted"
  "FlowRates               FlowRates    reach:NeverRateBound"
  "FlowRatesB1             FlowRates    pass"
  "FlowRatesB1             FlowRates    reach:NeverStrandedHeld"
  "FlowRatesRR             FlowRates    pass"
  "FlowRatesRR             FlowRates    reach:NeverStaleAtLock"
  "FlowRatesRR             FlowRates    reach:NeverRateBound"
  "FlowRatesLive           FlowRates    pass"
  "FlowRatesUnlockedRefill FlowRates    StartsWithinRate"
  "FlowRatesNoSpend        FlowRates    StartsWithinRate"
  "FlowRatesStaleSnapshot  FlowRates    StartsWithinRate"
  "FlowRatesNoVisit        FlowRates    temporal"
  "FlowRatesJoint          FlowRatesJoint pass"
  "FlowRatesJoint          FlowRatesJoint reach:NeverBothHold"
  "FlowRatesJoint          FlowRatesJoint reach:NeverAdmittedUnderBoth"
  "FlowRatesJoint          FlowRatesJoint reach:NeverHeldByKey"
  "FlowRatesJoint          FlowRatesJoint reach:NeverKeylessPasses"
  "FlowRatesJoint          FlowRatesJoint reach:NeverMoveDue"
  "FlowRatesJoint          FlowRatesJoint reach:NeverRateBoundQ"
  "FlowRatesJoint          FlowRatesJoint reach:NeverRateBoundK"
  "FlowRatesJoint          FlowRatesJoint reach:NeverLeftAdmitted"
  "FlowRatesJointLive      FlowRatesJoint pass"
  "FlowRatesJointLive      FlowRatesJoint reach:NeverMoveDue"
  "FlowRatesJointExit      FlowRatesJoint pass"
  "FlowRatesJointExit      FlowRatesJoint reach:NeverLeftAdmitted"
  "FlowRatesJointOneBucket FlowRatesJoint temporal"
  "FlowRatesJointTrust     FlowRatesJoint StartsWithinRateK"
  "FlowRatesJointKeepMarker FlowRatesJoint temporal"
  "MigrationLoop           MigrationLoop pass"
  "MigrationLoop           MigrationLoop reach:NeverApplied"
  "MigrationLoop           MigrationLoop reach:NeverCleanupCut"
  "MigrationLoop           MigrationLoop reach:NeverUndoneThenDone"
  "MigrationLoop           MigrationLoop reach:NeverCompletedByCleanup"
  "MigrationLoop           MigrationLoop reach:NeverCleanupSkipped"
  "MigrationLoop           MigrationLoop reach:NeverRaced"
  "MigrationLoop           MigrationLoop reach:NeverStray"
  "MigrationLoopClearOnHandout MigrationLoop CleanStart"
  "MigrationLoopNoRecheck  MigrationLoop CleanStart"
  "MigrationLoopRetryInPlace MigrationLoop CleanStart"
  "MigrationLoopNoLock     MigrationLoop MutualExclusion"
  "MigrationLoopNoCleanupIf MigrationLoop temporal"
  "MigrationLoopNoMarker   MigrationLoop DoneInPlace"
  "MigrationLoopNoConverge MigrationLoop NoOpenFunction"
  "MigrationLoopResetAtStep MigrationLoop RetryStop"
  "MigrationLoop           MigrationLoop reach:NeverAgainThenRetried"
  "MigrationLoop           MigrationLoop reach:NeverGaveAway"
  "MigrationLoopNoOwnerCheck MigrationLoop RoleMapExact"
  "MigrationLoopNoMemberCheck MigrationLoop RoleMapExact"
  "VersionDrain            VersionDrain pass"
  "VersionDrain            VersionDrain reach:NeverEmpty"
  "VersionDrain            VersionDrain reach:NeverRefused"
  "VersionDrain            VersionDrain reach:NeverMissedThenEmpty"
  "VersionDrain            VersionDrain reach:NeverMissedRR"
  "VersionDrain            VersionDrain reach:NeverMissedPrepared"
  "VersionDrain            VersionDrain reach:NeverXmaxCase"
  "VersionDrainPair        VersionDrain pass"
  "VersionDrainNoSettle    VersionDrain EmptyIsFinal"
  "VersionDrainXminOnly    VersionDrain EmptyIsFinal"
  "VersionDrainXidAtMark   VersionDrain EmptyIsFinal"
  "VersionDrainXidAtMarkRR VersionDrain EmptyIsFinal"
  "VersionDrainXidAtMarkRRNoPrepare VersionDrain pass"
  "VersionDrainSnapshotXmax VersionDrain EmptyIsFinal"
  "VersionDrainPreparedFirst VersionDrain EmptyIsFinal"
  "VersionDrainOwnXid      VersionDrain EmptyIsFinal"
  "VersionDrainImport      VersionDrain pass"
  "VersionDrainImport      VersionDrain reach:NeverImported"
  "VersionDrainImport      VersionDrain reach:NeverImportedRefused"
  "VersionDrainNoSignal    VersionDrain EmptyIsFinal"
  "VersionDrainRCScan      VersionDrain pass"
  "VersionDrainSignalBeforeXid VersionDrain EmptyIsFinal"
  "VersionDrainRedrain     VersionDrain pass"
  "VersionDrainRedrain     VersionDrain reach:NeverFenced"
  "VersionDrainRedrain     VersionDrain reach:NeverRedrainedEmpty"
  "VersionDrainNoFence     VersionDrain EmptyIsFinal"
  "PatchGuard              PatchGuard pass"
  "PatchGuard              PatchGuard reach:NeverStored"
  "PatchGuard              PatchGuard reach:NeverConflict"
  "PatchGuard              PatchGuard reach:NeverWaitedConflict"
  "PatchGuardRR            PatchGuard pass"
  "PatchGuardNoRefusal     PatchGuard GuardHolds"
  "PatchGuardSameStatement PatchGuard GuardHolds"
  "PatchGuardWriterNoLock  PatchGuard GuardHolds"

  "BucketRetire            BucketRetire pass"
  "BucketRetire            BucketRetire reach:NeverSealWaited"
  "BucketRetire            BucketRetire reach:NeverRoutedPast"
  "BucketRetire            BucketRetire reach:NeverWriterRefused"
  "BucketRetire            BucketRetire reach:NeverReaderRefused"
  "BucketRetire            BucketRetire reach:NeverPreparedWait"
  "BucketRetire            BucketRetire reach:NeverOldSnapshotRead"
  "BucketRetire            BucketRetire reach:NeverFenced"
  "BucketRetire            BucketRetire reach:NeverKeptThenDetached"
  "BucketRetireLive        BucketRetire pass"
  "BucketRetireClockSeal   BucketRetire FreshReadOnce"
  "BucketRetireXidAtMark   BucketRetire FreshReadOnce"
  "BucketRetireNoWriterSignal BucketRetire FreshReadOnce"
  "BucketRetireNoReaderSignal BucketRetire ReadOnce"
  "BucketRetireNoWait      BucketRetire ReadOnce"
  "BucketRetireNoFence     BucketRetire ReadOnce"
  "BucketRetireSealedBarrier BucketRetire ReadOnce"
  "BucketRetireLeaveKey    BucketRetire KeyHeld"
  "BucketRetireGuardSkips  BucketRetire FreshReadOnce"
  "TaskMove                TaskMove pass"
  "TaskMove                TaskMove reach:NeverResumeWaited"
  "TaskMove                TaskMove reach:NeverBatchMoved"
  "TaskMove                TaskMove reach:NeverRefinished"
  "TaskMove                TaskMove reach:NeverRetired"
  "TaskMove                TaskMove reach:NeverKeptMoved"
  "TaskMoveTwoReads        TaskMove ReadOnce"
  "TaskMoveGuardSkips      TaskMove OnePlace"
  "TaskMoveCascade         TaskMove HistoryOnce"
  "TaskMoveResumeOneStatement TaskMove NoSplit"
  "TaskMoveNoLock72        TaskMove NoSplit"
  "TaskMoveRetirePending   TaskMove NoOrphan"
  "KeepMove                KeepMove pass"
  "KeepMove                KeepMove reach:NeverMovedInBatches"
  "KeepMove                KeepMove reach:NeverReadMidMove"
  "KeepMove                KeepMove reach:NeverResumedMidMove"
  "KeepMove                KeepMove reach:NeverResumeWaited"
  "KeepMove                KeepMove reach:NeverDestRetiredWithT"
  "KeepMoveTaskBucketOnly  KeepMove ReadAll"
  "KeepMoveResumeOneSide   KeepMove NoSplit"
  "KeepMoveRetireSource    KeepMove HistoryOnce"
  "KeepMove                KeepMove reach:NeverRefusedMarked"
  "KeepMove                KeepMove reach:NeverDeletedInBatches"
  "KeepMove                KeepMove reach:NeverReadMarked"
  "KeepMove                KeepMove reach:NeverRekeptThenDeleted"
  "KeepMoveRetireDest      KeepMove NoOrphan"
  "KeepMoveNoMark          KeepMove NoSplit"
  "RetireCursor            RetireCursor pass"
  "RetireCursor            RetireCursor reach:NeverMarkedWithLive"
  "RetireCursor            RetireCursor reach:NeverDrainedThenRetired"
  "RetireCursor            RetireCursor reach:NeverOwnerPinAlone"
  "RetireCursor            RetireCursor reach:NeverOwnerDeletedInBatches"
  "RetireCursor            RetireCursor reach:NeverOwnerKeepMoved"
  "RetireCursor            RetireCursor reach:NeverTreeRootDeleted"
  "RetireCursor            RetireCursor reach:NeverResumedOwnerRefinished"
  "RetireCursor            RetireCursor reach:NeverWentWithBucket"
  "RetireCursor            RetireCursor reach:NeverLockedWithPin"
  "RetireCursorLive        RetireCursor pass"
  "RetireCursorR4Exclusion RetireCursor NoOrphanHistory"
  "RetireCursorNoPin       RetireCursor NoOrphanBudget"
  "RetireCursorKeepLeavesPin RetireCursor NoOrphanBudget"
  "RetireCursorOneStatement RetireCursor NoOrphanBudget"
  "RetireCursorLateLocked  RetireCursor pass"
  "RetireCursorLateLocked  RetireCursor reach:NeverLateRefused"
  "RetireCursorStaleNoLate RetireCursor pass"
  "RetentionFence          RetentionFence pass"
  "RetentionFence          RetentionFence reach:NeverDeletedFromDeferral"
  "RetentionFence          RetentionFence reach:NeverWaitedForXid"
  "RetentionFence          RetentionFence reach:NeverWaitedForXmin"
  "RetentionFence          RetentionFence reach:NeverStaleRegistered"
  "RetentionFence          RetentionFence reach:NeverBothDeleted"
  "RetentionFenceXactStart RetentionFence NoLeftBehind"
  "RetentionFenceXidOnly   RetentionFence NoLeftBehind"
  "RetentionFenceNoBarrier RetentionFence NoLeftBehind"
  "RetentionFenceNoSignal  RetentionFence NoLeftBehind"
  "MetricRounds            MetricRounds pass"
  "MetricRounds            MetricRounds reach:NeverAllPublished"
  "MetricRounds            MetricRounds reach:NeverDeclined"
  "MetricRounds            MetricRounds reach:NeverLateFold"
  "MetricRounds            MetricRounds reach:NeverFolderPassedOver"
  "MetricRounds            MetricRounds reach:NeverHotSpans"
  "MetricRounds            MetricRounds reach:NeverPartialApply"
  "MetricRounds            MetricRounds reach:NeverBoundReached"
  "MetricRounds            MetricRounds reach:NeverHeldAfterRun"
  "MetricRounds            MetricRounds reach:NeverStoppedMidFold"
  "MetricRoundsSub         MetricRounds pass"
  "MetricRoundsSub         MetricRounds reach:NeverSubAborted"
  "MetricRoundsPartialPublish MetricRounds CutIsSnapshot"
  "MetricRoundsLowFromFolded MetricRounds ExactNowCorrect"
  "MetricRoundsSealOwnOut  MetricRounds ExactNowCorrect"
  "MetricRoundsOwnVisible  MetricRounds CutIsSnapshot"
  "MetricRoundsPendingPerBatch MetricRounds BatchBudget"
  "MetricRoundsRepair      MetricRounds pass"
  "MetricRoundsRepair      MetricRounds reach:NeverRepaired"
  "MetricRoundsRepair      MetricRounds reach:NeverBothRepaired"
  "MetricRoundsNoWitness   MetricRounds NoOvercount"
  "MetricRoundsSameStatement MetricRounds NoOvercount"
  "MetricRoundsRetry       MetricRounds pass"
  "MetricRoundsRetry       MetricRounds reach:NeverRetried"
  "MetricRoundsRetry       MetricRounds reach:NeverAbortedPublish"
  "MetricRoundsManyRuns    MetricRounds ReaderSkipsBounded"
  "MetricRoundsFlushPerBatch MetricRounds ReaderSkipsBounded"

  "WakeArming              WakeArming   pass"
  "WakeArming              WakeArming   reach:NeverArmedSleep"
  "WakeArming              WakeArming   reach:NeverWoken"
  "WakeArming              WakeArming   reach:NeverBusySilent"
  "WakeArming              WakeArming   reach:NeverArmRefused"
  "WakeArming              WakeArming   reach:NeverSleepAfterLockCommit"
  "WakeArming              WakeArming   reach:NeverClaimAfterRollback"
  "WakeArmingRR            WakeArming   pass"
  "WakeArmingRR            WakeArming   reach:NeverNotifiedPastSnapshot"
  "WakeArmingRR            WakeArming   reach:NeverCovered"
  "WakeArmingRR            WakeArming   reach:NeverHandedOver"
  "WakeArmingSER           WakeArming   pass"
  "WakeArmingSER           WakeArming   reach:NeverNotifiedPastSnapshot"
  "WakeArmingPair          WakeArming   pass"
  "WakeArmingTrio          WakeArming   pass"
  "WakeArmingTrio          WakeArming   reach:NeverHandOverToArmed"
  "WakeArmingSplit         WakeArming   pass"
  "WakeArmingSplit         WakeArming   reach:NeverCoveredRecheckFound"
  "WakeArmingSplit         WakeArming   reach:NeverCoveredBackoff"
  "WakeArmingClaimFirst    WakeArming   pass"
  "WakeArmingClaimFirst    WakeArming   reach:NeverClaimedArmed"
  "WakeArmingParallel      WakeArming   pass"
  "WakeArmingParallel      WakeArming   reach:NeverClaimedArmed"
  "WakeArmingParallel      WakeArming   reach:NeverReleasedFirst"
  "WakeArmingParallelPair  WakeArming   pass"
  "WakeArmingParallelTrio  WakeArming   pass"
  "WakeArmingSnapshotRead  WakeArming   NoLostWakeup"
  "WakeArmingNoRecheck     WakeArming   NoLostWakeup"
  "WakeArmingEarlyArm      WakeArming   NoLostWakeup"
  "WakeArmingNoLock        WakeArming   NoLostWakeup"
  "WakeArmingRecheckHandover WakeArming NoLostWakeup"
  "WakeArmingCoverLate     WakeArming   NoLostWakeup"
  "WakeArmingProducerExclusive WakeArming BusyMeansSilent"
  "WakeArmingProducerWaits WakeArming   NoCrossWait"
  "WakeArmingWorkerWaits   WakeArming   NoCrossWait"
  "WakeArmingKeepArmed     WakeArming   ArmedMeansIdle"
  "WakeArmingSkipLocked    WakeArming   NoLostWakeup"
  "WakeArmingNoCoverRecheck WakeArming  NoLostWakeup"
  "WakeArmingOwnHandover   WakeArming   temporal"
  "WakeArmingPidOnly       WakeArming   temporal"
  "WakeArmingLateRelease   WakeArming   ArmedMeansIdle"
  "WakeArmingShards        WakeArmingShards pass"
  "WakeArmingShards        WakeArmingShards reach:NeverCrossKeys"
  "WakeArmingShards        WakeArmingShards reach:NeverReleaseHandover"
  "WakeArmingShards        WakeArmingShards reach:NeverHandoverWhileArmedElsewhere"
  "WakeArmingShardsReleaseAll WakeArmingShards temporal"
  "WakeArmingShardsAnyArmFilter WakeArmingShards NoLostWakeup"
  "WakeArmingShardsKeepOnTask WakeArmingShards ArmedMeansIdle"
  "AgentBudget             AgentBudget  pass"
  "AgentBudget             AgentBudget  reach:NeverRefused"
  "AgentBudget             AgentBudget  reach:NeverCharged"
  "AgentBudget             AgentBudget  reach:NeverStaleSettle"
  "AgentBudget             AgentBudget  reach:NeverMultiCharge"
  "AgentBudget             AgentBudget  reach:NeverUnbounded"
  "AgentBudget             AgentBudget  reach:NeverOverLimit"
  "AgentBudgetRR           AgentBudget  pass"
  "AgentBudgetRR           AgentBudget  reach:NeverRetried"
  "AgentBudgetNoLock       AgentBudget  NoOverspend"
  "AgentBudgetRRStale      AgentBudget  NoOverspend"
  "AgentBudgetReleaseOnEnd AgentBudget  NoUndercount"
  "AgentBudgetSettleUnfenced AgentBudget SpentAccounted"
  "AgentBudgetEstimate     AgentBudget  NoOverspend"
  "AgentBudgetChargeOnce   AgentBudget  ReservedMatchesHolds"
  "AgentBudgetLimitResets  AgentBudget  ReservedMatchesHolds"
  "StreamCursor            StreamCursor pass"
  "StreamCursor            StreamCursor reach:NeverGap"
  "StreamCursor            StreamCursor reach:NeverReadBehindLock"
  "StreamCursorRR          StreamCursor pass"
  "StreamCursorRR          StreamCursor reach:NeverRetried"
  "StreamCursorRR          StreamCursor reach:NeverRetriedAfterWrap"
  "StreamCursorRetained    StreamCursor NoSkip"
  "StreamCursorSequence    StreamCursor NoSkip"
  "StreamCursorSameStatement StreamCursor NoLoss"
)

die() { echo "check-tla: $*" >&2; exit 2; }

sha256() {
  if command -v sha256sum >/dev/null 2>&1; then sha256sum "$1" | cut -d' ' -f1
  else shasum -a 256 "$1" | cut -d' ' -f1; fi
}

ensure_jar() {
  local got
  if [[ ! -f "$jar" ]]; then
    command -v curl >/dev/null 2>&1 \
      || die "no $jar, and no curl to fetch it: put the pinned TLA+ Tools jar (SHA-256 $jar_sha256) there"
    echo "check-tla: fetching tla2tools.jar from $url" >&2
    mkdir -p "$(dirname "$jar")"
    rm -f "$jar.tmp"
    if ! curl -fsSL --connect-timeout 20 --max-time 300 -o "$jar.tmp" "$url"; then
      rm -f "$jar.tmp"
      die "could not download $url (offline, or the URL is unreachable). On a connected machine, fetch that file, check its SHA-256 is $jar_sha256 and put it at $jar; or set TLA2TOOLS_URL to a mirror of the same file"
    fi
    got=$(sha256 "$jar.tmp")
    if [[ "$got" != "$jar_sha256" ]]; then
      rm -f "$jar.tmp"
      die "the file downloaded from $url has SHA-256 $got, expected $jar_sha256: refused, nothing kept"
    fi
    mv "$jar.tmp" "$jar"
  fi
  got=$(sha256 "$jar")
  if [[ "$got" != "$jar_sha256" ]]; then
    echo "check-tla: $jar has SHA-256 $got, expected $jar_sha256" >&2
    die "remove it, or put the pinned TLA+ Tools jar there"
  fi
}

# Prints a Java that runs, or fails.
find_java() {
  if [[ -n "${JAVA_HOME:-}" && -x "$JAVA_HOME/bin/java" ]] \
      && "$JAVA_HOME/bin/java" -version >/dev/null 2>&1; then
    echo "$JAVA_HOME/bin/java"; return 0
  fi
  if command -v java >/dev/null 2>&1 && java -version >/dev/null 2>&1; then
    command -v java; return 0
  fi
  return 1
}

choose_runner() {
  case "${DURABO_TLC_LOCAL:-}" in
    1) java=$(find_java) || die "DURABO_TLC_LOCAL=1, but no working java (set JAVA_HOME or PATH)"
       runner=local ;;
    0) runner=docker ;;
    "") if java=$(find_java); then runner=local; else runner=docker; fi ;;
    *) die "DURABO_TLC_LOCAL must be 0, 1 or unset" ;;
  esac
  if [[ $runner == docker ]]; then
    command -v docker >/dev/null 2>&1 || die "no working java and no docker (install a JDK 11+, or Docker)"
    [[ $image == *@sha256:* ]] || die "DURABO_TLC_IMAGE must be pinned by digest (image@sha256:...)"
  fi
  [[ $heap =~ ^[0-9]+[mMgG]$ ]] || die "DURABO_TLC_HEAP must look like 1g or 1536m"
  [[ $workers =~ ^[1-9][0-9]*$ ]] || die "DURABO_TLC_WORKERS must be a positive integer"
}

# Deadlock detection stays on (no -deadlock flag): see the header.
run_tlc() { # module config-file (relative to specs/) expected
  local module=$1 cfg=$2 expected=$3 threads=$workers meta code
  # TLC 2.19 can crash reconstructing a liveness counter-example with multiple workers.
  if [[ $expected == temporal ]]; then threads=1; fi
  if [[ $runner == local ]]; then
    meta=$(mktemp -d)
    set +e
    (cd "$specs" && "$java" -XX:+UseParallelGC "-Xmx$heap" -cp "$jar" tlc2.TLC \
      -workers "$threads" -metadir "$meta" -config "$cfg" "$module.tla")
    code=$?
    set -e
    rm -rf "$meta"
    return $code
  else
    docker run --rm --memory 1536m --cpus 2 -v "$specs":/specs:ro -w /specs "$image" \
      java -XX:+UseParallelGC "-Xmx$heap" -cp /specs/.tools/tla2tools.jar tlc2.TLC \
      -workers "$threads" -metadir /tmp/tlc -config "$cfg" "$module.tla"
  fi
}

# A config with the correct config's specification and constants, and the
# witness invariant alone. Prints its path relative to specs/.
witness_cfg() { # config invariant
  local config=$1 inv=$2 dir="$outdir/witness"
  mkdir -p "$dir"
  {
    printf '\\* Generated by scripts/check-tla.sh: %s with the witness %s alone.\n' "$config" "$inv"
    sed -E -n '/^(INVARIANT|PROPERT)/q;p' "$specs/$config.cfg"
    printf 'INVARIANT\n    %s\n' "$inv"
  } >"$dir/$config-$inv.cfg"
  echo ".out/witness/$config-$inv.cfg"
}

# Whether the first argument is one of the others.
member() { # word list...
  local w=$1 x
  shift
  for x in "$@"; do [[ "$x" == "$w" ]] && return 0; done
  return 1
}

main() {
  local known=() models=() names=() wanted=() unknown=() entry config module expected s
  for entry in "${checks[@]}"; do
    read -r config module expected <<<"$entry"
    known+=("$config")
    models+=("$module")
  done
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --list-modules)
        printf '%s\n' "${models[@]}" | awk '!seen[$0]++'
        return 0 ;;
      --module)
        [[ $# -ge 2 ]] || die "--module needs a model's name"
        wanted+=("$2")
        shift 2 ;;
      --module=*)
        wanted+=("${1#--module=}")
        shift ;;
      -*) die "unknown option: $1" ;;
      *)
        names+=("$1")
        shift ;;
    esac
  done
  for s in ${names[@]+"${names[@]}"}; do
    member "$s" "${known[@]}" || unknown+=("$s")
  done
  if [[ ${#unknown[@]} -gt 0 ]]; then
    die "unknown config: ${unknown[*]} (known: $(printf '%s\n' "${known[@]}" | sort -u | tr '\n' ' '))"
  fi
  for s in ${wanted[@]+"${wanted[@]}"}; do
    member "$s" "${models[@]}" || die "unknown model: $s (known: $(printf '%s\n' "${models[@]}" | awk '!seen[$0]++' | tr '\n' ' '))"
  done

  choose_runner
  ensure_jar
  mkdir -p "$outdir"
  echo "check-tla: TLC on $([[ $runner == local ]] && echo "$java" || echo "docker $image"), heap $heap, $workers workers"

  local bad=0 ran=0 out code secs states result start cfg name inv
  printf '%-24s %-36s %-7s %10s %6s\n' config expected result states secs
  for entry in "${checks[@]}"; do
    read -r config module expected <<<"$entry"
    if [[ ${#names[@]} -gt 0 || ${#wanted[@]} -gt 0 ]]; then
      member "$config" ${names[@]+"${names[@]}"} || member "$module" ${wanted[@]+"${wanted[@]}"} || continue
    fi
    ran=$((ran + 1))
    if [[ $expected == reach:* ]]; then
      inv=${expected#reach:}
      cfg=$(witness_cfg "$config" "$inv")
      name="$config-$inv"
    else
      cfg="$config.cfg"
      name=$config
    fi
    start=$(date +%s)
    set +e
    out=$(run_tlc "$module" "$cfg" "$expected" 2>&1)
    code=$?
    set -e
    secs=$(( $(date +%s) - start ))
    printf '%s\n' "$out" >"$outdir/$name.out"
    states=$(printf '%s\n' "$out" | sed -n 's/.* \([0-9][0-9]*\) distinct states found.*/\1/p' | tail -1)
    case "$expected" in
      pass)
        if [[ $code -eq 0 ]] && grep -q "No error has been found" <<<"$out"; then
          result=ok; else result=FAILED; fi ;;
      temporal)
        if [[ $code -eq 13 ]] && grep -q "Temporal properties were violated" <<<"$out"; then
          result=caught; else result=MISSED; fi ;;
      reach:*)
        if [[ $code -eq 12 ]] && grep -q "Invariant $inv is violated" <<<"$out"; then
          result=reached; else result=MISSED; fi ;;
      *)
        if [[ $code -eq 12 ]] && grep -q "Invariant $expected is violated" <<<"$out"; then
          result=caught; else result=MISSED; fi ;;
    esac
    printf '%-24s %-36s %-7s %10s %6s\n' "$config" "$expected" "$result" "${states:-?}" "$secs"
    if [[ "$result" == FAILED || "$result" == MISSED ]]; then
      bad=$((bad + 1))
      echo "  TLC exit $code; output in specs/.out/$name.out:" >&2
      grep -E "Error|violated|Exception|Deadlock" "$outdir/$name.out" | head -5 | sed 's/^/    /' >&2 || true
    fi
  done

  if [[ $bad -gt 0 ]]; then
    echo "check-tla: $bad of $ran checks failed" >&2
    exit 1
  fi
  echo "check-tla: all $ran checks behaved as expected"
}

main "$@"
