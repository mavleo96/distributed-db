package paxos

import (
	"bytes"

	"github.com/mavleo96/2pc-mavleo96/internal/executor"
	paxospb "github.com/mavleo96/2pc-mavleo96/pb/paxos"
	log "github.com/sirupsen/logrus"
)

// BackupCheckpointMessageHandler adds the checkpoint message to the checkpoint message log and tries to purge the logs, checkpoints, and checkpoint messages if the digest is the same
func (c *CheckpointManager) BackupCheckpointMessageHandler(checkpointMessage *paxospb.CheckpointMessage) {
	sequenceNum := checkpointMessage.SequenceNum

	// Add check point message to check point log if higher or equal to last checkpointed sequence number
	if sequenceNum <= c.stateLog.GetLastCheckpointedSequenceNum() {
		log.Warnf("[CheckpointMessageHandler] Check point message for sequence number %d is not higher than last checkpointed sequence number (%d)", sequenceNum, c.stateLog.GetLastCheckpointedSequenceNum())
		return
	}

	// Add checkpoint message to checkpoint message log
	c.AddCheckpointMessage(sequenceNum, checkpointMessage)
	log.Infof("[CheckpointMessageHandler] Checkpoint message for sequence number %d is logged", sequenceNum)

	c.BackupTryCheckpointHandler(sequenceNum)
}

// BackupTryCheckpointHandler tries to purge the logs, checkpoints, and checkpoint messages if the digest is the same
func (c *CheckpointManager) BackupTryCheckpointHandler(sequenceNum int64) {
	// Check if message and checkpoint are available
	if c.GetCheckpointMessage(sequenceNum) == nil || c.executor.GetCheckpoint(sequenceNum) == nil {
		log.Warnf("[CheckpointManager] Checkpoint message or checkpoint for sequence number %d is not available", sequenceNum)
		return
	}

	// Compare the digest and add the checkpoint if the digest is the same
	if !bytes.Equal(c.GetCheckpointMessage(sequenceNum).Digest, c.executor.GetCheckpoint(sequenceNum).Digest) {
		log.Warnf("[CheckpointManager] Digest mismatch for sequence number %d", sequenceNum)
		return
	}

	// Purge the logs and checkpoints for the sequence number
	c.Purge(sequenceNum)
}

// InstallCheckpointHandler installs the checkpoint for a given sequence number
func (c *CheckpointManager) InstallCheckpointHandler(checkpointSequenceNum int64) (bool, error) {
	if checkpointSequenceNum > c.stateLog.GetLastCheckpointedSequenceNum() {
		// Check if checkpoint is available
		checkpoint := c.executor.GetCheckpoint(checkpointSequenceNum)
		if checkpoint == nil {
			log.Warnf("[InstallCheckpointHandler] Checkpoint for sequence number %d is not available", checkpointSequenceNum)
			checkpoint, err := c.sendGetCheckpointRequest(checkpointSequenceNum)
			if err != nil {
				log.Warnf("[InitiatePrepareHandler] Failed to get checkpoint for sequence number %d: %v", checkpointSequenceNum, err)
				return false, err
			}
			c.executor.AddCheckpoint(checkpointSequenceNum, checkpoint.Snapshot)
		}
		signalCh := make(chan struct{}, 1)
		checkpointInstallRequest := executor.CheckpointInstallRequest{
			SequenceNum: checkpointSequenceNum,
			SignalCh:    signalCh,
		}
		c.executor.GetInstallCheckpointChannel() <- checkpointInstallRequest
		<-signalCh
		c.Purge(checkpointSequenceNum)
	}
	return true, nil
}

// Purge purges the logs, checkpoints, and checkpoint messages for a given sequence number
func (c *CheckpointManager) Purge(sequenceNum int64) {
	// Update last checkpointed sequence number
	c.stateLog.UpdateLastCheckpointedSequenceNum(sequenceNum)
	log.Infof("[CheckpointManager] Updated last checkpointed sequence number to %d", sequenceNum)

	// Delete logs and checkpoints older than last checkpointed sequence number
	c.stateLog.PurgeBelowOrEqual(sequenceNum)
	c.executor.PurgeCheckpointBelow(sequenceNum)
	c.PurgeCheckpointMessageBelow(sequenceNum)

	log.Infof("[CheckpointManager] Purged logs, checkpoints, and checkpoint messages for sequence number %d", sequenceNum)
}
