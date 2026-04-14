package main

import (
	"net"
	"sync"
)

func handleOptimisticLockingCommands(command string, parts []string, conn net.Conn, store *sync.Map, state *TransactionState) {
	switch command{
	case "WATCH":
		if state.inTransaction {
			conn.Write([]byte("-ERR WATCH inside MULTI is not allowed\r\n"))
			return
		}

		conn.Write([]byte("+OK\r\n"))

	case "UNWATCH":
		
	}
}