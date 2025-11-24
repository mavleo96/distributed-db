package paxos

// // PrintLog prints the accept log, last reply timestamp, and accepted messages
// func (s *PaxosServer) PrintLog(ctx context.Context, req *wrapperspb.Int64Value) (*emptypb.Empty, error) {
// 	log.Infof("Printing log command received")

// 	// TODO: Replace with actual test set number
// 	fmt.Println("LOGS FOR TEST SET:", req.Value)

// 	fmt.Println("Sent Prepare Messages:")
// 	for _, message := range s.logger.GetSentPrepareMessages() {
// 		fmt.Println(utils.FormattedLoggingString(message))
// 	}
// 	fmt.Println("")

// 	fmt.Println("Received Prepare Messages:")
// 	for _, message := range s.logger.GetReceivedPrepareMessages() {
// 		fmt.Println(utils.FormattedLoggingString(message))
// 	}
// 	fmt.Println("")

// 	fmt.Println("Sent Ack Messages:")
// 	for _, message := range s.logger.GetSentAckMessages() {
// 		fmt.Println(utils.FormattedLoggingString(message))
// 	}
// 	fmt.Println("")

// 	fmt.Println("Received Ack Messages:")
// 	for _, message := range s.logger.GetReceivedAckMessages() {
// 		fmt.Println(utils.FormattedLoggingString(message))
// 	}
// 	fmt.Println("")

// 	fmt.Println("Sent Accept Messages:")
// 	for _, message := range s.logger.GetSentAcceptMessages() {
// 		fmt.Println(utils.FormattedLoggingString(message))
// 	}
// 	fmt.Println("")

// 	fmt.Println("Received Accept Messages:")
// 	for _, message := range s.logger.GetReceivedAcceptMessages() {
// 		fmt.Println(utils.FormattedLoggingString(message))
// 	}
// 	fmt.Println("")

// 	fmt.Println("Sent Accepted Messages:")
// 	for _, message := range s.logger.GetSentAcceptedMessages() {
// 		fmt.Println(utils.FormattedLoggingString(message))
// 	}
// 	fmt.Println("")

// 	fmt.Println("Received Accepted Messages:")
// 	for _, message := range s.logger.GetReceivedAcceptedMessages() {
// 		fmt.Println(utils.FormattedLoggingString(message))
// 	}
// 	fmt.Println("")

// 	fmt.Println("Sent Commit Messages:")
// 	for _, message := range s.logger.GetSentCommitMessages() {
// 		fmt.Println(utils.FormattedLoggingString(message))
// 	}
// 	fmt.Println("")

// 	fmt.Println("Received Commit Messages:")
// 	for _, message := range s.logger.GetReceivedCommitMessages() {
// 		fmt.Println(utils.FormattedLoggingString(message))
// 	}
// 	fmt.Println("")

// 	fmt.Println("Sent Checkpoint Messages:")
// 	for _, message := range s.logger.GetSentCheckpointMessages() {
// 		fmt.Println(utils.FormattedLoggingString(message))
// 	}
// 	fmt.Println("")

// 	fmt.Println("Received Checkpoint Messages:")
// 	for _, message := range s.logger.GetReceivedCheckpointMessages() {
// 		fmt.Println(utils.FormattedLoggingString(message))
// 	}
// 	fmt.Println("")

// 	fmt.Println("Sent Catchup Request Messages:")
// 	for _, message := range s.logger.GetSentCatchupRequestMessages() {
// 		fmt.Println(utils.FormattedLoggingString(message))
// 	}
// 	fmt.Println("")

// 	fmt.Println("Received Catchup Request Messages:")
// 	for _, message := range s.logger.GetReceivedCatchupRequestMessages() {
// 		fmt.Println(utils.FormattedLoggingString(message))
// 	}
// 	fmt.Println("")

// 	fmt.Println("Sent Catchup Messages:")
// 	for _, message := range s.logger.GetSentCatchupMessages() {
// 		fmt.Println(utils.FormattedLoggingString(message))
// 	}
// 	fmt.Println("")

// 	fmt.Println("Received Catchup Messages:")
// 	for _, message := range s.logger.GetReceivedCatchupMessages() {
// 		fmt.Println(utils.FormattedLoggingString(message))
// 	}
// 	fmt.Println("")

// 	fmt.Println("Sent Get Checkpoint Messages:")
// 	for _, message := range s.logger.GetSentGetCheckpointMessages() {
// 		fmt.Println(utils.FormattedLoggingString(message))
// 	}
// 	fmt.Println("")

// 	fmt.Println("Received Get Checkpoint Messages:")
// 	for _, message := range s.logger.GetReceivedGetCheckpointMessages() {
// 		fmt.Println(utils.FormattedLoggingString(message))
// 	}
// 	fmt.Println("")

// 	fmt.Println("Sent Checkpoint:")
// 	for _, message := range s.logger.GetSentCheckpoint() {
// 		fmt.Println(utils.FormattedLoggingString(message))
// 	}
// 	fmt.Println("")

// 	fmt.Println("Received Checkpoint:")
// 	for _, message := range s.logger.GetReceivedCheckpoint() {
// 		fmt.Println(utils.FormattedLoggingString(message))
// 	}
// 	fmt.Println("")

// 	// fmt.Println("Received Transaction Requests:")
// 	// for _, message := range s.logger.GetReceivedTransactionRequests() {
// 	// 	fmt.Println(utils.FormattedLoggingString(message))
// 	// }
// 	// fmt.Println("")

// 	// fmt.Println("Forwarded Transaction Requests:")
// 	// for _, message := range s.logger.GetForwardedTransactionRequests() {
// 	// 	fmt.Println(utils.FormattedLoggingString(message))
// 	// }
// 	// fmt.Println("")

// 	// fmt.Println("Sent Transaction Responses:")
// 	// for _, message := range s.logger.GetSentTransactionResponses() {
// 	// 	fmt.Println(utils.FormattedLoggingString(message))
// 	// }
// 	// fmt.Println("")

// 	return &emptypb.Empty{}, nil
// }

// // PrintDB prints the database
// func (s *PaxosServer) PrintDB(ctx context.Context, req *wrapperspb.Int64Value) (*emptypb.Empty, error) {
// 	log.Infof("Print database command received")

// 	fmt.Println("DATABASE FOR TEST SET:", req.Value)
// 	dbState, err := s.executor.db.GetDBState()
// 	if err != nil {
// 		log.Fatal(err)
// 	}

// 	// Sort client ids
// 	clientIDs := utils.Keys(dbState)
// 	sort.Strings(clientIDs)

// 	// Print by client id
// 	for _, clientID := range clientIDs {
// 		fmt.Printf("Balance: %s: %d\n", clientID, dbState[clientID])
// 	}
// 	fmt.Println("")
// 	return &emptypb.Empty{}, nil
// }

// // PrintStatus prints the status of the server
// func (s *PaxosServer) PrintStatus(ctx context.Context, req *paxospb.StatusRequest) (*emptypb.Empty, error) {
// 	log.Infof("Print status command received")
// 	fmt.Println("STATUS FOR TEST SET:", req.TestSet)

// 	printRange := []int64{req.SequenceNum}
// 	if req.SequenceNum == 0 {
// 		log.Infof("[PrintStatus] Printing all sequence numbers in range (%d, %d)", s.state.GetLastCheckpointedSequenceNum()+1, s.state.MaxSequenceNum()+1)
// 		printRange = utils.Range(s.state.GetLastCheckpointedSequenceNum()+1, s.state.MaxSequenceNum()+1)
// 	}

// 	for _, i := range printRange {
// 		if !s.state.StateLog.Exists(i) {
// 			fmt.Println(s.state.StateLog.GetLogString(i), "nil")
// 			continue
// 		}
// 		fmt.Println(s.state.StateLog.GetLogString(i))
// 	}
// 	fmt.Println("")

// 	return &emptypb.Empty{}, nil
// }

// // PrintView prints the view of the server
// func (s *PaxosServer) PrintView(ctx context.Context, req *wrapperspb.Int64Value) (*emptypb.Empty, error) {
// 	log.Infof("Print view command received")

// 	fmt.Println("NEW VIEW MESSAGES FOR TEST SET:", req.Value)

// 	fmt.Println("Sent new view messages:")
// 	for _, message := range s.logger.GetSentNewViewMessages() {
// 		fmt.Println(utils.FormattedLoggingString(message))
// 	}
// 	fmt.Println("")

// 	fmt.Println("Received new view messages:")
// 	for _, message := range s.logger.GetReceivedNewViewMessages() {
// 		fmt.Println(utils.FormattedLoggingString(message))
// 	}
// 	fmt.Println("")

// 	return &emptypb.Empty{}, nil
// }
